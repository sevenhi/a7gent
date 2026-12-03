# a7gent v0.3 开发方案

本文档是 v0.2（M0–M4 已完成）之后的完整实施计划。**按阶段顺序执行，每阶段以测试通过为完成标准。**

> **状态：A–F 六个阶段全部完成。** 见文末「执行结果」。

---

## 0. 当前状态与缺口

已完成（v0.2）：

| 能力 | 位置 |
|---|---|
| Run/Task 状态机与白名单迁移 | `src/domain.rs` |
| DAG 校验（环、缺失依赖、自依赖） | `src/plan.rs` |
| 依赖门控、只读并行、写入串行（计算层） | `src/scheduler.rs` |
| 5 类门禁求值 | `src/gate.rs` |
| SQLite 持久化、事务内事件、崩溃回收 | `src/store.rs` |
| 计划批准、派发、重试、验收 | `src/engine.rs` |
| Codex `exec --json` 真实执行 | `src/runtime/codex_exec.rs` |
| 过程事件（人读摘要 + 机器细节） | `src/runtime/` |

v0.2 遗留的 6 个缺口，构成本轮范围：

| # | 缺口 | 后果 | 本方案阶段 |
|---|---|---|---|
| G1 | `from_json` 用 `expect` | 数据库损坏 → panic，进程不可恢复 | A |
| G2 | 无 cancel / pause API | 白名单有迁移，但没有入口；用户无法中止 | B |
| G3 | `step` 同步串行 | `max_parallel` 只是计算，实际一次跑一个 | C |
| G4 | 上游产物全量注入 prompt | 深链条上下文爆炸，实测已接近 67k input tokens | D |
| G5 | 只有 Codex 一种方言 | 抽象未验证；Claude Code 用户无法使用 | E |
| G6 | 无事件流出口 | 事件只能 CLI 打印或直接读库，UI 无法订阅 | F |

---

## A. 存储健壮性：消除 panic 路径

### A1 目标

数据损坏、schema 不匹配、序列化失败时返回可恢复错误，而不是 panic 让整个进程退出。

### A2 设计

新增独立错误类型，不吞掉错误原因：

```rust
#[derive(Debug)]
pub enum StoreError {
    /// 数据库操作失败（锁、约束、IO）。
    Db(rusqlite::Error),
    /// 存储内容损坏：哪个字段、原始值片段。
    Corrupt { field: &'static str, raw: String },
    /// schema 版本高于本程序支持。
    SchemaTooNew { found: i64, supported: i64 },
}
```

要点：

- `from_json` 改为返回 `Result<T, StoreError>`，**不再 `expect`**。
- 每个 `expect("... stored by us")` 换成带字段名的 `Corrupt`。
- 新增 `schema_meta` 表记录 `schema_version`；打开时校验，未来版本明确拒绝而不是读出乱码。
- `Store::open` 失败信息包含路径（便于排障）。

### A3 验收

1. 手工写入非法 JSON 到 `tasks.state`，`task_state` 返回 `Corrupt` 而非 panic。
2. 写入更高 `schema_version`，`open` 返回 `SchemaTooNew`。
3. 现有 85 个测试仍全绿。

---

## B. 取消与暂停

### B1 目标

用户可以中途停止一次运行，或暂停后继续，且状态与事件保持一致。

### B2 设计

```rust
impl Engine<'_> {
    /// 取消整次运行：所有非终态任务 → Cancelled，Run → Cancelled。
    pub fn cancel(&mut self, reason: &str) -> Result<(), EngineError>;

    /// 暂停：只在 Running 且没有任务处于 Running 时允许。
    pub fn pause(&mut self) -> Result<(), EngineError>;

    /// 继续：Paused → Running。
    pub fn resume(&mut self) -> Result<(), EngineError>;
}
```

约束（由引擎强制，不靠调用方自觉）：

- `pause` 时若有任务 `Running`，返回错误并指出是哪个任务——不允许"暂停了但任务还在跑"这种半状态。
- `cancel` 幂等：已终态再取消返回 Ok，不重复写事件。
- `cancel` 必须把 `AwaitingInput` 的任务也置为 `Cancelled`（否则 Run 无法收敛）。
- 每个取消/暂停都写事件，payload 含 `reason`。

### B3 需要补的迁移

检查 `domain.rs` 白名单，确保以下存在：

- `TaskState`: `(Running, Cancelled)`、`(AwaitingInput, Cancelled)`、`(Ready, Cancelled)`、`(Pending, Cancelled)` —— 已有。
- `RunState`: `(Running, Cancelled)`、`(Paused, Cancelled)`、`(Blocked, Cancelled)` —— 已有。

不需要新增迁移，只补入口。

### B4 验收

1. 运行中 `cancel` 后：Run=Cancelled，所有任务终态，无 `Running` 残留。
2. 任务 `Running` 时 `pause` 返回错误，状态不变。
3. 空闲时 `pause` → `resume` 后能继续执行到完成。
4. 重复 `cancel` 不产生重复事件。

---

## C. 真正的并行执行

### C1 目标

`max_parallel` 从"计算层"变成"执行层"：多个只读任务真的同时跑。

### C2 关键约束

`Store` 基于 `rusqlite::Connection`，**不是 `Sync`**。因此采用：

> **并行计算，串行落盘。**

```text
1. 计算就绪集合（沿用 scheduler）
2. 标记所有就绪任务为 Ready（串行写库）
3. 起 N 个线程，每个线程跑一个任务，收集 (task, outcome, events)
4. join 全部线程
5. 按计划顺序串行写库：证据、事件、门禁、状态
```

这样既拿到并行收益，又不引入数据库并发写。

### C3 接口

```rust
/// 每个任务需要一个独立执行器（&mut 不能共享）。
pub trait ExecutorFactory {
    fn create(&self) -> Box<dyn Executor + Send>;
}

impl Engine<'_> {
    pub fn step_parallel(
        &mut self,
        factory: &(dyn ExecutorFactory + Sync),
        sink: &mut dyn ProcessSink,
        max_threads: usize,
    ) -> Result<StepReport, EngineError>;
}
```

`ProcessSink` 保持 `&mut`（不要求 `Sync`）：线程内各自缓冲事件，join 后按任务顺序回放给 sink。这保证了**事件顺序确定性**——测试可以断言。

### C4 写入串行仍是硬约束

即使并行，仍要保证：同一时刻最多一个 Write 任务在执行。调度计算已经保证，`step_parallel` 只需信任就绪集合。

### C5 验收

1. 三个只读任务、`max_parallel=3`：总耗时显著小于串行（用 sleep 执行器断言 wall clock）。
2. 两个写任务：即使 `max_parallel=4`，也只有一个被派发。
3. 并行下事件顺序稳定（同样输入两次运行，事件 summary 序列一致）。
4. 一个任务 panic 不会拖垮其他任务（catch_unwind），失败信息进报告。

---

## D. 上下文预算

### D1 目标

上游产物注入下游 prompt 时受预算约束，超出部分显式截断并标注，可追溯到完整产物。

### D2 设计

```rust
pub struct ContextBudget {
    /// 单次执行注入上游内容的总字符上限。
    pub total_chars: usize,
    /// 单个产物的字符上限。
    pub per_artifact_chars: usize,
}
```

默认值：`total_chars = 12_000`，`per_artifact_chars = 4_000`。

截断规则（必须显式，不允许静默丢）：

```text
### artifact_kind
<前 N 字符>
…[已截断，原文 12345 字符，见 artifact art-xxxx]
```

- 预算按上游任务顺序分配，先到先得；被挤掉的部分同样标注。
- 完整内容仍在 `TaskEvidence.artifacts[].reference` 里，可查。

### D3 验收

1. 超长产物被截断且带明确标记与原始长度。
2. 多个上游任务时总注入量不超过 `total_chars`。
3. 短产物不被截断、不加标记。
4. 测试直接断言 prompt 字符串长度与标记文本。

---

## E. Claude Code 运行时

### E1 目标

接入第二种 Agent，验证 `ProcessEvent` 抽象确实通用，而非 Codex 专用。

### E2 必须先录制

```bash
claude -p --output-format stream-json --verbose "读 a.txt 告诉我内容"
```

把真实输出存为 `tests/fixtures/claude-stream-json.jsonl`。**没有录制就不写解析器**——上一次 `--cd` 位置错误就是靠实跑才发现的。

### E3 结构

```text
src/runtime/claude.rs       解析器（纯函数，输入行 → ProcessEvent）
src/runtime/claude_exec.rs  子进程执行器
```

解析器复用 `Activity` 分类，但事件形态不同（Claude 是 `system`/`assistant`/`user`/`result`），差异收敛在 parser 内，**不改动 `ProcessEvent`**。

### E4 验收

1. 录制回放测试：fixture 每一行都能产出事件，序号连续。
2. 工具调用 `tool_use`（Bash/Read/Edit）能映射到对应 `Activity`。
3. 真实 E2E：只读任务跑通并产生过程事件（本机无 `claude` 登录则跳过并打印原因）。

---

## F. 事件流出口

### F1 目标

让 UI 能订阅：先给 snapshot，再按 `sequence` 增量拉/推。

### F2 设计（不引入新依赖）

用 `std::net::TcpListener` 实现最小 HTTP，不引入 axum/tokio：

```text
GET /health
GET /runs                          → 运行列表（id, workflow, state）
GET /runs/{id}/snapshot            → 计划 + 任务状态 + 证据计数 + 最近事件
GET /runs/{id}/events?after=<seq>  → SSE，先补历史再持续推送
```

要点：

- 默认只监听 `127.0.0.1`，需要 `--bind` 显式放开。
- SSE 实现：每 500ms 轮询数据库新增事件，`sequence` 前进才推送；空闲发心跳注释行。
- 连接断开不影响运行。
- 所有响应 `Content-Type: application/json` 或 `text/event-stream`。

### F3 验收

1. `GET /health` 返回 200 + 版本。
2. snapshot 包含任务状态与证据计数。
3. SSE 从 `after=0` 能补齐全部历史事件，之后新事件在 1 秒内推送（测试用真实 HTTP 请求）。
4. 运行结束后 SSE 发送终止事件并关闭。

---

## 执行顺序与检查点

| 阶段 | 内容 | 完成标准 |
|---|---|---|
| A | 存储错误类型 | 3 条验收 + 全部旧测试绿 |
| B | cancel/pause/resume | 4 条验收 |
| C | 并行执行 | 4 条验收，含耗时断言 |
| D | 上下文预算 | 4 条验收 |
| E | Claude runtime | 3 条验收（含真实录制） |
| F | HTTP + SSE | 4 条验收 |

每阶段结束都执行：

```bash
cargo fmt
cargo clippy --all-targets   # 必须零 warning
cargo test                   # 必须全绿
codegraph sync .
```

**任一阶段失败就停下修，不进入下一阶段。**

## 风险与不做什么

- 不做 UI 前端（本轮只提供可订阅接口）。
- 不做多设备 Fleet（需要网络层与配对，独立一轮）。
- 不做 Workflow 自动规划（需要 LLM 规划器，独立一轮）。
- 不引入 tokio/axum/serde_json 之外的依赖；HTTP 手写以控制依赖面。
- 并行只到"任务级"，不做任务内并行。

## 完成后的状态

a7gent 将具备：可恢复的编排内核、可取消/暂停的运行、真实并行、受控上下文、两种 Agent 方言、可订阅的事件流。

这已足以开始做 UI：前端只需要接 `snapshot` + `events`。

---

## 执行结果

| 阶段 | 完成情况 | 证据 |
|---|---|---|
| A 存储健壮性 | ✅ | `store::robustness_tests` 5 条；`expect` 全部消除 |
| B 取消与暂停 | ✅ | 4 条验收；`cancel/pause/resume` + `awaiting_tasks` |
| C 并行执行 | ✅ | 4 条验收；3×400ms 任务并行完成于 <800ms |
| D 上下文预算 | ✅ | 4 条验收；超限显式标注原始长度 |
| E Claude 运行时 | ✅ | 9 条解析测试 + 真实 E2E 通过 |
| F HTTP + SSE | ✅ | 5 条验收，真实 TCP 连接 |

执行中发现并修复的真实缺陷（只有实跑才暴露）：

1. **并行未生效**：初版让任务持锁执行，等于串行（实测 1.2s = 3×400ms）。改为信号量槽位后 <800ms。
2. **SSE end 事件永不发送**：补历史那一轮 `wrote=true` 导致终止条件永远不满足。改为按运行终态判断。
3. **思考 token 刷屏**：真实 Claude 一次运行产生上百条 `thinking_tokens`，把真正动作淹没。改为 500 token 分桶。
4. **内部机制事件污染视图**：`hook_started`、`permission_check_status`、`task_progress` 对用户无意义。改为静默，原始行仍落盘。
5. **分桶 off-by-one**：初始值 0 与第一个桶相同，导致首条被吞。初值改 `-1`。
6. **E2E 断言过强**：断言 Codex 必然用 `cat`，实际会用 `find`/`git`。改为断言"动作被语义化"，不绑定具体命令。

另有 2 处测试自身的错误（比较随机 UUID 判顺序、SSE 测试用未验收的 Run）也已修正。
