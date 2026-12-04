# a7gent 整体方案（v1 草案，待评审）

> 状态：**v3**。经三轮评审（两轮完整 + 一轮部分）修订，评审记录见 `docs/PLAN-v1-REVIEW.md`。
>
> 修订摘要：
> - v1 → v2：修 9 处阻塞 + 7 处非阻塞（评审第一轮）
> - v2 → v3：修 3 处阻塞（里程碑倒置、rework 旁支下游、测试迁移）+ 新增 P0-4/P0-5 两项架构级设计
> 本文取代此前分散的 `PLAN.md` / `ROADMAP-v0.3.md` / `ROADMAP-v0.4.md`，作为唯一总纲；
> 那三份降级为历史记录（第八节说明如何标注）。

---

## 一、产品定位与取舍

### 1.1 一句话

**a7gent 是流程驱动的多 Agent 工作台：用户描述目标，系统选择工作流、组最小团队、编译成任务图，
在可预览、可干预、可验收的前提下调度多个 Agent 执行，并把执行过程渲染成用户看得懂的工作过程。**

### 1.2 关键取舍（这是本方案最重要的一节）

社区里已经有两类成熟产品，各自做大一边：

| 类型 | 代表 | 重心 | 不做什么 |
|---|---|---|---|
| 工作流/交付平台 | LoopForge（Tencent，Go，MIT） | 流程、门禁、证据、交付 | 不追求接入几十个 Agent |
| 多 Agent 工作台 | codex-host、Paseo、T3 Code、Antumi | 接入广度、多机、客户端 | 不做可复用工作流与门禁 |

**a7gent 选择站到第一类**，理由：

1. 这是我们已投入最多、且有真实测试覆盖的部分（130 个测试，其中状态机/门禁/调度占多数）；
2. 第二类的接入广度最终会收敛到 ACP 通用路径，差异化空间小，且要维护 N 个方言；
3. 用户真正的痛点是"多 Agent 不可控、不可验、看不懂"，不是"支持不够多"。

**由此得出的边界：**

- Agent 接入：以 **ACP 通用路径**为主，只对确有必要的 Agent 写专用适配；**不做 10 个专用 parser**。
- 多设备：做，但作为**执行后端**（谁能跑），不是产品主界面的一级信息架构。
- UI：做，但服务于"看清流程与证据"，不做通用 IDE。

### 1.3 非目标（明确不做）

- 不做通用 AI 工作流编排（Dify/n8n 那一类）
- 不做 Agent 市场、提示词市场
- 不做多租户 SaaS；不做账号体系与计费
- 不做 IDE（文件树/终端/LSP 只做最小必要）
- 不追求"一句话全自动交付"，人始终在环上

---

## 二、核心模型（已实现，本方案确认不变）

### 2.1 四层边界

```text
Workflow  怎么做（阶段、门禁）      ← a7gent 拥有，持久化
Team      谁来做（角色、能力）      ← a7gent 拥有
Task DAG  这次具体做什么            ← a7gent 拥有
Runtime   在哪、用什么执行          ← 可替换边界
```

**Core 是 Run/Task 状态的唯一写入者。** Agent 只能提交证据，不能声明成功。

### 2.2 两条不可让渡的不变式

这三条是已有代码里已经强制、后续任何改动都不能破坏的：

| 不变式 | 实现位置 | 保障手段 | 核实 |
|---|---|---|---|
| 执行器无法伪造人工放行 | `domain.rs` 的 `AgentEvidence` 不含 `human_approved` | 类型层面 | ✅ 评审核实 |
| 任务成功必须过全部门禁 | `engine.rs` 三处成功入口都先 `gate::evaluate` | 代码结构 | ✅ 评审核实 |

> **修订说明（评审 F1）**：v1 曾把"状态与事件同事务"列为第三条不变式，**这是错的**。
> 生产路径上有两处走裸写不写事件：`engine.rs:90`（崩溃恢复）、`engine.rs:869`（重试回退），
> 底层是 `store.rs` 的 `set_task_state_raw`（无事务、无事件）。
> 现有测试 `every_state_change_has_a_matching_event` 只断言"事件数 ≥ 任务数"，发现不了。
> 该条**降级为待修复缺口 G8**，并列入 P0。

### 2.3 已识别的结构性缺口（本方案要解决的）

按严重度排序，全部有实证或上游明确警告支撑：

| 编号 | 缺口 | 证据 | 后果 |
|---|---|---|---|
| **G1** | 无 attempt/generation 栅栏 | 探针实测：迟到失败覆盖了 `Succeeded` | 并行+重试下状态错乱 |
| **G2** | 门禁不区分"谁跑的检查" | `CheckResult` 无来源字段 | Agent 自报的检查可充当证据 |
| **G8** | 部分状态写入不走原子迁移 | `engine.rs:90`、`:869` 调裸写，无事件 | 状态与时间线不一致（评审 F1） |
| **G9** | `Engine::new` 恢复逻辑不安全 | 无条件把所有 `Running` 标失败（`engine.rs:82`） | 每次 HTTP 写都 new Engine → 误杀健康任务（评审 F6） |
| **G10** | 评审门禁证明不了"独立" | 只匹配角色字符串（`gate.rs:94`） | 同一执行者可自审自过（评审 N1） |
| **G3** | 失败只有"重试→失败"，没有"打回上游" | 与 LoopForge 对比 | bug-fix 复验失败只能整轮失败 |
| **G4** | 确定性步骤（build/test/lint）也必须走 Agent | 与 LoopForge 的 Script 节点对比 | 验证受 Agent 权限模式干扰，且消耗额度 |
| **G5** | 上下文打包无优先级 | `render_upstream` 先到先得 | 同样预算下丢失关键信息 |
| **G6** | 暂停语义是拒绝式 | `pause()` 有任务在跑就报错 | 无法"停止派发但允许追加指令" |
| **G7** | 无运行期并发保护 | 单进程单写者假设 | 多实例/多设备下会双跑 |

---

## 三、后续工作总览

分四个阶段，**严格按顺序**，每阶段以"测试证明行为"为完成标准。

| 阶段 | 主题 | 解决缺口 | 子项 | 预估规模 |
|---|---|---|---|---|
| **P0** | 正确性与控制面 | G1 G2 G7 G8 G9 | P0-0 前置、P0-1 栅栏、P0-2 检查归属、P0-3 租约、P0-4 控制面分离、P0-5 流式回收 | **大**（原估"中"偏低，见下） |
| **P1** | 流程表达力 | G3 G4 | P1-1 Script、P1-2 rework、P1-3 条件路由（暂缓） | 中大 |
| **P2** | 协作与体验 | G5 G6 G10 | P2-1 上下文、P2-2 暂停、P2-3 UI、P2-4 事件流 | 中大 |
| **P3** | 执行后端扩展 | — | 多设备、ACP 通用、Provider 生命周期 | 大 |

顺序理由：**不补正确性就加功能，只会放大 bug**。这是对比 LoopForge 后最重要的结论——
它 175 个引擎文件里，投入最大的是租约、恢复、终态收敛，而不是适配器数量。

**规模修正（第三轮）**：P0 从"中"上调为"大"。原因是三轮评审逐步暴露出
P0 不只是"加字段和校验"，而是包含两项架构级改造：

- **P0-4 控制面分离**：把 pause/cancel/approve 从执行锁里拆出来，涉及 `server.rs` 与
  `main.rs` 的调用方式重构；
- **P0-5 流式结果回收**：把"spawn 全部→统一回收"改为"边收边判"，是 `step_parallel` 的
  结构性改写。

两者是 rework（P1-2）与 mailbox（P2-2b）的**共同前置**，无法绕过。

---

## 四、P0：正确性加固

### P0-0 前置修复（评审新增，必须先做）

两件事不做，后面的栅栏都站不住：

**(a) G9：`Engine::new` 的恢复逻辑不安全**

现状：`engine.rs:82` **无条件**把所有 `Running` 标为 `Failed`。而 `server.rs:268`
每次 HTTP 写操作都会 `Engine::new`，所以"打开一个页面点暂停"就可能把正在跑的任务判死。

修正：
1. 恢复前必须先**持有租约**（见 P0-3），拿不到就拒绝并返回"运行被其他实例持有"；
2. 拿到租约后，只有 `lease_owner` 是自己且确实过期，才认为任务是"遗留"的；
3. 恢复动作本身要写事件（走 G8 的原子路径）。

**(b) N3：schema 版本迁移流程**

现状：`store.rs:130` 只拒绝过新的 schema，**没有升级路径**。P0 要加列，必须先把迁移做了。

修正：
1. 建立 `migrations/` 目录，每个版本一个幂等 SQL；
2. `Store::open` 时按版本顺序执行，记录到 `schema_meta`；
3. **升级测试**：造一个 v1 库，用新代码打开，断言数据完好且列已补。

---

### P0-1 执行栅栏（execution_id + generation）

**评审修正的关键点**：v1 写"成功允许跨 attempt"是**错的**。
两位评审独立指出：旧 attempt 的成功同样能推翻 rework、人工等待或新执行结果。
我误读了 LoopForge 那句话的前提（它防的是"租约仍在我手上"的情形）。

**设计**：

```rust
/// 一次执行的唯一令牌。**派发时**分配，不是失败后递增。
pub struct ExecutionId {
    pub run_id: RunId,
    pub task_id: TaskId,
    pub generation: u64,   // Run 的代际：接管/重做时递增
    pub attempt: u32,      // 该 task 的第几次执行：派发时 +1
}
```

写入校验（**唯一写入口**）：

```rust
fn should_commit(current: &TaskRuntime, exec: &ExecutionId) -> bool {
    current.generation == exec.generation && current.attempt == exec.attempt
        && matches!(current.state, Running | AwaitingInput)
}
```

**注意：没有 success 分支。成功和失败一视同仁，必须全匹配。**

**栅栏必须覆盖证据，不能只覆盖状态（评审 F3）**：

现状是"先合并证据 → 再求门禁 → 再改状态"（`engine.rs:388`），
迟到结果即使状态被拒，**证据已经污染**。

改为单事务提交：

```rust
pub fn commit_execution(
    &mut self,
    exec: &ExecutionId,
    state: TaskState,
    evidence: &AgentEvidence,   // 本次执行的证据，含 attempt 标签
    events: &[ProcessEvent],
) -> StoreResult<CommitOutcome>;   // Committed | Rejected{reason}

// 事务内顺序：校验 exec → 写证据（带 attempt）→ 写状态 → 写事件
// 任一步失败全部回滚
```

`Rejected` **必须可观测**：记一条 `execution.rejected` 事件 + 日志。

**证据按代隔离（评审 F4）**：

`CheckResult` / `Artifact` / `Review` 三者加 `attempt` 字段。
门禁求值时只看**当前 attempt** 的证据，不读历史代。

**`human_approved` 的处理（第二轮评审判定"未定义"，现补充）**：

现在是裸 `bool`，无法归属到某次执行。改为：

```rust
pub struct HumanApproval {
    pub attempt: u32,          // 批准的是哪一次执行的产出
    pub approved_at_millis: i64,
    pub approved_by: String,   // 记录来源（CLI / UI / API）
    pub reason: Option<String>,
}
// TaskEvidence.human_approved: Option<HumanApproval>
```

规则：

1. `gate::HumanApproval` **只认 `attempt == 当前 attempt`** 的批准；
2. 任务被 rework / 重试后 `attempt` 变化，旧批准自动失效（**不删除、保留历史**，
   但门禁不认）；
3. 因此"批准过一次就永久有效"的问题被结构性消除；
4. 加测试：批准后 rework，新一轮必须重新批准。

**步骤**：

1. 依赖 P0-0(a) 与 P0-0(b) 完成
2. schema：`tasks` 增 `generation`、`attempt`（已有）；证据 JSON 内每项增 `attempt`
3. `Store` 增 `commit_execution`（单事务）+ `bump_attempt_on_dispatch`
4. `engine.rs` 派发时分配 `ExecutionId`，随 `TaskOutcome` 返回；
   `transition_task` 与 `attempt_or_fail` 全部改走 `commit_execution`；
   **删除** `set_task_state_raw` 在生产路径的两处调用（G8）
5. `gate::evaluate` 增加 `attempt` 参数，只读当代证据
6. **移除 `#[ignore]` 探针，改为驱动真实入口的并发测试**（评审 N5）：
   - 过期失败不得覆盖成功 —— 走 `step_with_sink`
   - 过期成功不得复活任务 —— 走 `step_parallel`
   - 旧代证据不得满足新代门禁
   - `commit_execution` 被拒时写入 `execution.rejected` 事件
   - `approve` 路径也校验代际

   **如何"真实制造迟到提交"（第二轮评审指出未给方法）**——用可控执行器：

   ```rust
   /// 测试专用：在 execute 内部阻塞，直到测试放行。
   struct GateControlledExecutor {
       release: Arc<(Mutex<bool>, Condvar)>,
       outcome: TaskOutcome,
   }
   ```

   时序：

   1. 起 `step_parallel`（一个任务，慢）；
   2. 等执行器进入阻塞（用 channel 通知测试）；
   3. 主线程读 `ExecutionId`，人为把 generation 递增（模拟接管），
      或直接把任务重置为 Pending 并重跑；
   4. 放行旧执行器，让它带着**过期的 ExecutionId** 提交；
   5. 断言 `CommitOutcome::Rejected` 且状态未被覆盖。

   `approve` 的代际校验同理：先 `approve` 一次，再递增 generation，
   第二次 `approve` 必须被拒。**不能只测 `Store` 层**。

**验收**：5 条新测试全部驱动真实入口；原 130 条不回归；探针转正。

### P0-2 门禁的检查归属与来源

**评审修正（F4/F5）**：v1 只加了"来源"字段，不够，且**当前根本跑不通**：

```
runtime/codex_exec.rs:152   check_id = 完整命令文本
workflow.rs:54              模板期望 check_id = "tests" / "repro"
```

两者永远匹配不上。所以"只改来源标签"不可能让端到端通过。

**设计**：

```rust
pub enum CheckSource { Agent, Engine }

pub struct CheckResult {
    pub check_id: String,
    pub phase: CheckPhase,
    pub passed: bool,
    pub exit_code: Option<i32>,
    pub output_ref: Option<String>,
    pub source: CheckSource,
    pub attempt: u32,        // 归属：哪次执行产生的
}

/// Core 侧的门禁执行规范：模板声明"要跑什么"，引擎负责执行并落证。
pub struct CheckSpec {
    pub check_id: String,    // 稳定标识，模板用它引用
    pub phase: CheckPhase,
    pub command: String,     // 实际执行的命令
    pub require: CheckTrust, // Any | EngineOnly（默认 EngineOnly）
}
```

**关键改动**：`check_id` 从"命令文本"变成"由 `CheckSpec` 给定的稳定标识"。
Agent parser **只负责上报活动**，不再承担验证职责；验证由引擎统一命令运行器执行。

**`repro` 的 Before/After 归属（第二轮评审判定未定义，现补充）**：

`Gate::ReproductionChanged` 需要"修复前失败 + 修复后通过"两条记录，
而它们**必然来自不同的 attempt**：

```text
attempt 2（复现问题）  : Before 记录 —— 证明缺陷存在
attempt 5（同场景复验）: After  记录 —— 证明缺陷消失
```

所以这条门禁**不能用"只读当前 attempt 证据"的通用规则**，它需要显式的跨代引用：

```rust
pub struct ReproductionLink {
    pub check_id: String,
    pub before: CheckRef { task_id, attempt, phase: Before },
    pub after:  CheckRef { task_id, attempt, phase: After },
}
```

规则：

1. `Before` 必须来自**计划中声明为"复现"的那个任务**的成功执行；
2. `After` 必须来自**当前任务当前 attempt**；
3. 两者的 `check_id` 必须相同；
4. **跨代引用是有意的例外**，必须在代码里显式标注（不能混进通用证据查询）；
5. 若复现任务被 rework 重置，其 `Before` 记录随之失效，需重新复现。

**这是 P0-2 的一个独立子项**，验收时单独测试：
"复现任务重跑后，旧的 Before 记录不能被新任务复用"。

**步骤**：

1. `domain.rs` 增 `CheckSource`、`attempt`；`plan.rs` 增 `CheckSpec`，`Gate::CommandCheck` 改为引用 `check_id`
2. 新增 `src/runner.rs`：按 `CheckSpec` 执行命令、捕获 stdout/exit_code、
   产出 `CheckResult{source: Engine, check_id: spec.check_id, attempt}`
3. `gate.rs`：按 `attempt` 过滤，只读当代；
   `EngineOnly` 下 `Agent` 来源不参与判定
4. `runtime/*_exec.rs`：移除自行生成 `"agent_commands"` 检查的逻辑，改为只报活动
5. `workflow.rs`：`tests` 检查用 `CheckSpec{command: "cargo test"}`，`require: EngineOnly`；
   `repro` 保留 `Any`（复现必须由 Agent 完成，引擎无法独立做）
6. 新增测试：
   - Agent 来源的检查在 `EngineOnly` 下不通过
   - 旧代 Engine 通过 + 新代 Agent 通过 → 不通过（评审 F9 的场景）
   - `check_id` 稳定性：换命令不改 id，门禁仍能匹配
   - 真实 E2E：`bug-fix` 用真实执行器跑到 `reviewing`

**现有测试的迁移（第二轮评审指出，必须纳入验收）**：

改 `check_id` 语义会**打破现有测试**，方案不能只说"不回归"：

| 受影响的测试/代码 | 原因 | 处理 |
|---|---|---|
| `tests/acceptance.rs:646` `command_check_verifies_exit_code` | 构造的 `CheckResult` 缺 `source`，且 `EngineOnly` 会合法拒绝 | 改为通过 `CheckSpec`+runner 产生 Engine 证据 |
| `src/gate.rs:128` 一带的单测 | 显式构造 `CheckResult`/`Artifact`/`Review` | 补 `source` / `attempt` 字段 |
| `workflow.rs` 模板断言 | `check_id` 从命令文本改为稳定 id | 同步更新断言 |

**这一步作为 M2 的验收项之一：编译通过 + 全量测试通过 + 迁移清单逐项勾掉。**

**验收**：4 条新测试 + 上述迁移完成 + 真实 E2E 到达预期状态（不能只用 mock）。

### P0-3 运行期租约

**评审修正（F6）**：v1 的"每轮 step 前续租"不成立——长任务会跑过租约期；
且与 `Engine::new` 的无条件恢复直接冲突（见 P0-0(a)）。

**设计**：

```rust
pub struct Lease {
    pub owner: String,          // 实例唯一 id（进程 uuid）
    pub generation: u64,
    pub expires_at_millis: i64,
}
```

规则：

1. **获取**：`acquire_lease(run_id, owner, ttl)` 用单条条件 UPDATE 做 CAS：
   `WHERE lease_owner IS NULL OR lease_expires_at < now`，成功则 `generation += 1`。
2. **续租**：**独立心跳线程**，每 `ttl/3` 续一次。不是每轮 step 续。
   长任务期间由心跳保活。
3. **恢复**：必须先拿到租约才允许判定"遗留 Running"。拿不到 → `LeaseHeld{owner}`。
4. **写入校验**：所有写路径（含 HTTP 写端点）校验 `owner` 与 `generation`。
5. **释放**：`release_lease(run_id, owner)` 条件 UPDATE，只释放自己的。

**时钟**：用单调递增的墙钟毫秒 + 余量；文档记录"时钟回拨"的处理（取 `max(now, last_seen)`）。

**步骤**：

1. schema：`runs` 增 `lease_owner`、`lease_expires_at`、`generation`
2. 实现 `acquire` / `renew` / `release`，全部条件 SQL
3. `Engine` 持有 `Lease`；`step*` 入口先 `renew`；写入口再校验一次
4. `Engine::new` 改为：先 `acquire`，成功后**才**执行 P0-0(a) 的恢复
5. `server.rs` 写端点在 `LeaseHeld` 时返回 409 + 持有者信息
6. 测试：
   - 并发两个 Engine 获取租约，只有一个成功
   - 租约过期后另一实例可接管，且 `generation` 递增
   - **任务执行中租约过期**：心跳未停时不会过期；心跳停了被接管，且原任务的迟到结果被栅栏拒绝
   - 双进程脚本验证（真实两进程，不是两个线程）

**验收**：4 条测试 + 一个真实双进程脚本。

**同时解决（评审 N7）**：`MAX(sequence)+1` 在多连接下的原子性——
纳入同一事务，必要时改为 `events` 表自增列 + `run_id` 分组序号。

---

### P0-4 控制面与执行面分离（第三轮新增，架构级）

**问题来源**：第二轮 Reviewer 指出"最易踩坑：租约与 `Engine::new` 生命周期"，
Designer 进一步确认了具体形态：

```text
src/server.rs:268   每次 HTTP 写操作都会 Engine::new(...)
src/main.rs:253     CLI 每次 run 也 Engine::new(...)
```

如果 Engine 必须持租约才能工作，那么"点一下暂停"就要和"正在跑的任务"抢锁，
结果是：**任务运行期间所有控制操作返回 409**。这显然不对。

**区分两类操作**：

| 类型 | 例子 | 是否需要执行租约 |
|---|---|---|
| **控制命令** | pause / cancel / approve / accept | ❌ 不需要 |
| **执行推进** | step / step_parallel | ✅ 需要 |

**设计**：

1. 控制命令走**独立通道**：直接写一条"控制请求"到 Store（如 `control_commands` 表），
   由持有租约的执行者消费；
2. 执行者每轮 `step` 开头消费待处理命令；
3. 对于"当前没有执行者"的情况（Run 处于 Paused / AwaitingInput / 终态），
   控制命令可以**直接生效**，无需租约；
4. HTTP 写端点根据 Run 状态决定走哪条路径，**不再无条件构造 Engine**。

**这带来的额外好处**：cancel 能真正"立即生效"——
即使在长任务执行中，cancel 写入命令表后，执行者下一轮就能看到。
配合 P0-4b 的流式回收，甚至能在任务执行期间中断。

**验收**：

- 任务运行中执行 `pause`，返回 200 而不是 409
- 任务运行中执行 `cancel`，Run 在合理时间内进入 `Cancelled`
- 无执行者时 `approve` 直接生效

### P0-5 流式结果回收（第三轮新增，rework 的前置）

**问题来源**：Designer 发现 v2 的 rework 取消协议**没有实现基础**。

现状（`src/engine.rs:207-240`）：先 spawn 全部任务，**再**统一回收结果：

```rust
for (id, task, upstream) in jobs { ...spawn... }
drop(tx);
for (id, payload) in rx { ... }     // ← 全部线程结束后才开始回收
```

后果：等领域到 rework 判定时，正在跑的下游**已经全部跑完**，没有可取消的对象。
v2 写的"rework 时调用 `cancel_task`"在现有时序下**无法实现**。

**设计**：改为流式——

1. 每收到一个结果就立即处理（判门禁、决定 rework）；
2. 决定 rework 时，对仍在跑的任务发送取消信号（`Arc<AtomicBool>` 或 channel）；
3. 执行器在安全的检查点响应取消（`Executor::execute_task` 需能返回 `Cancelled`）；
4. 未响应取消的任务，其结果由 P0-1 的栅栏丢弃（代际不匹配）。

**注意**：这与 P2-2b（mailbox / 追加指令）是**同一套控制面改造**，
应合并设计，不要分两次做。因此 **P2-2b 前移到 P1 之前**（见里程碑调整）。

## 五、P1：流程表达力

### P1-1 Script 节点（确定性步骤）

**评审修正（F8 / N6）**：v1 同时引入 Shell+Python+沙箱+超时+输出管理，工作量被低估；
且"在 workspace 内执行"**不构成沙箱**，须明确边界。

**收窄后的设计（v2）**：只做 Shell。

```rust
pub enum TaskKind {
    Agent { role: String, access: Access },
    Script { body: String, outputs: Vec<ArtifactContract> },
}
```

**边界声明（必须写进文档与错误信息）**：
> Script 节点不是安全沙箱。它只在 run workspace 内以当前用户身份执行 shell，
> 受超时与输出上限约束。**不要把不可信输入交给 Script 节点。**

**与门禁的映射（评审指出的缺口）**：

| 需求 | 做法 |
|---|---|
| 退出码 → 哪个检查 | `CheckSpec.check_id` 由模板给定；脚本退出码写入该检查的 `exit_code` |
| 必需产物 | `outputs` 声明的路径必须存在，否则产 `ArtifactRequired` 失败 |
| 日志 | stdout/stderr 截断后存为产物 `script_log`，默认上限 256 KB |

**注意**：`feature` 模板的验证任务当前只有 `ArtifactRequired`（`workflow.rs:116`），
`bug-fix` 还要求 `verification` 产物。Script 节点必须**同时**产出二者，
否则模板仍会失败。

**步骤**：

1. `plan.rs` 的 `TaskSpec` 增 `kind`；老数据反序列化为 `Agent`（向后兼容）
2. 新增 `src/script.rs`：执行 shell、捕获输出、超时（默认 10 min）、输出上限
3. `engine.rs` 按 `kind` 分流；Script **不经过 `Executor` trait**
4. `workflow.rs`：`bug-fix`/`feature` 的验证任务改为 Script
5. 测试：成功 / 非零退出 / 超时 / 输出截断 / 产物缺失 / 与 Agent 任务并发

**验收**：`bug-fix` 的验证步骤**不调用 LLM**（用 mock 执行器断言"Agent 未被调用"）。

**Python 支持后移到 P3**，理由：需要额外的运行时探测与版本兼容，收益不明显。

### P1-2 rework：打回上游

**评审修正（F7）**：v1 只说"增加合法迁移"，但没定义级联事务、失败回滚、幂等；
且**正在运行的下游没有失效机制**。

**设计**：

```rust
pub struct TaskSpec {
    // ...
    pub reject_to: Option<TaskId>,       // 必须是**祖先**，plan.validate 强制
    pub max_reworks: u32,
    pub on_exhausted: ExhaustedPolicy,   // Human（默认）| Fail
}
```

**四条硬约束**：

1. **祖先约束**：`reject_to` 必须是本任务的祖先。`plan.validate` 用现有
   `ancestors` 逻辑校验，非祖先直接拒绝建计划（评审：现在只查 DAG，不查这个）。
2. **单事务级联**：重置范围 = `reject_to` 这个祖先的**全部后代**（不只是通往本任务的那条路径），
   放在**一个事务**里；任一步失败全部回滚。重置必须**幂等**。

   > **为什么是全后代（第二轮评审判定 v2 的错误）**：v2 只重置"上游到本任务路径"，
   > 会遗漏**旁支下游**——那些已经成功、产物基于被重置上游的任务。
   > 示例：`复现 → 根因 → 修复 → {复验, 文档}`，复验打回修复时，文档任务已基于旧修复成功，
   > 若不重置，它保留的是旧产物，下游会读到过期内容。
   >
   > 全后代重置的代价是重跑更多任务，但可通过 `max_reworks` 与人工放行控制。
3. **代际递增**：每次重置给受影响任务 `generation += 1`，
   使正在跑的旧执行结果被 P0-1 的栅栏拒绝。
4. **Executor 取消协议**：`Executor` 增 `cancel_task(&ExecutionId)`，
   由 `step_parallel` 在 rework 时调用；实现不了取消的执行器，
   至少保证"结果被栅栏丢弃"（不阻塞 rework 继续）。

**预算耗尽后的语义（评审指出的空洞）**：

v1 说"转 `AwaitingInput`"，但 `approve` 会重查原门禁并直接成功（`engine.rs:659`），
没有继续返工或失败的路径。修正：

- `AwaitingInput` 上挂一个 `AwaitingReason`：

```rust
enum AwaitingReason {
    HumanGate,                                  // 普通人工门禁
    ReworkExhausted { task: TaskId, upstream: TaskId },
}
```

- 人工放行 `ReworkExhausted` 时，语义是**接受当前结果继续下游**（不再返工）；
- 人工也可以选择 `reject` 走 `Fail`，记录理由；
- 这两种选择都要写事件，且**不消费 task 的 attempt**。

**步骤**：

1. `domain.rs`：`rework_count`、`AwaitingReason`、必要的状态迁移；
2. `plan.rs`：`reject_to` 的祖先校验 + `max_reworks > 0` 校验；
3. `engine.rs`：

   - `rework(task_id, reason)`：单事务级联重置 + 代际递增 + 记事件
   - `attempt_or_fail` 分流：有 `reject_to` 且判定需返工 → 走 `rework`
   - `approve` 识别 `AwaitingReason::ReworkExhausted`

4. `executor.rs`：增 `cancel_task`，默认实现空操作
5. `workflow.rs`：`bug-fix` 的"同场景复验" `reject_to = 实施修复`，`max_reworks = 2`
6. 测试：
   - 打回一次后通过
   - 打回超限 → `AwaitingInput(ReworkExhausted)`；人工放行后继续下游
   - 级联重置幂等（连调两次，事件只多一次）
   - **慢下游 + 并行返工**：迟到结果不覆盖重置后的状态
   - `reject_to` 非祖先时建计划失败

**验收**：`bug-fix` 端到端演示"复验失败 → 打回修复 → 再验通过"，全程事件可追溯。

### P1-3 条件路由（可选，P1 末尾再定）

**暂缓理由**：没有 Script 和 rework 之前，条件路由没有真实用途；且 LoopForge 自己踩过
"仓库级路由产生冲突决策"的坑。等 P1-1/P1-2 稳定后单独评估。

---

## 六、P2：协作与体验

### P2-1 上下文打包改为优先级装填（G5）

**评审修正（N2）**：v1 套用了 codex-host 的"对话轮次"模型，
但**我们根本没有轮次/会话概念**——上游输入只有直接依赖的产物（`executor.rs:35`）。

**修正后的四段式（贴合我们的真实模型）**：

```text
1. 目标锚点      原始 objective + 本次任务目标                 ≤ 2 KB
2. 必需产物      按 ArtifactContract 声明顺序，完整优先         最优预算
3. 依赖产物      直接依赖的产物，超长时非对称截断                剩余预算
4. 省略索引      被截断产物的"种类 + 原始长度 + 引用"，每项一行  ≤ 2 KB
```

非对称截断规则保留：**用户输入/需求留开头，Agent 回复留结尾（结论）**。

**对话历史（transcript）待 P2-2 的 mailbox 落地后再纳入**，现在不设计。

### P2-2 暂停语义（G6）——拆成两步交付

**评审修正（F9）**：v1 把"暂停"和"运行中追加指令"捆在一起，但后者需要控制面重构。

#### P2-2a（先做）：Pausing 停止派发

```text
Running --pause()--> Pausing --(所有在跑任务结束)--> Paused --resume()--> Running
```

- `pause()` **总是成功**，不再因为"有任务在跑"报错
- `Pausing` 期间：在跑任务允许跑完，**不再派发下游**
- 全部结束后自动转 `Paused`
- 需要新增 `RunState::Pausing` 与相应迁移

#### P2-2b（后做，独立立项）：运行中追加指令

现状障碍（评审指出）：
- `execute_task` 同步返回（`executor.rs:169`）
- stdin 写完即关闭（`codex_exec.rs:231`）
- `step_parallel` 收齐所有结果才返回

**必须先做控制面改造**：

1. 引入运行器 event loop：调度与"任务完成事件"分离；
2. 任务在独立线程/进程跑，完成通过 channel 回到引擎；
3. 保持 stdin 打开，提供 `send_input(&ExecutionId, text)`；
4. 对应 codex-host 的 mailbox：忙时排队、空闲合并送达。

**这一项工作量接近 P1 的单个子项，不应与 Pausing 捆绑。**

### P2-3 UI（已有雏形，需补完）

上一轮已交付零依赖 Web UI（`web/`）+ HTTP/SSE + 写端点。待补：

- 真实浏览器验证（目前只验证了 HTTP 层）
- 时间线按任务分组、失败与重试的视觉区分
- `rework` 与 Script 节点在 UI 上的呈现
- 多 Run 切换

### P2-4 事件流的可靠性

- SSE 断线重连的 `Last-Event-ID` 支持（目前靠前端记 `sequence`）
- 事件保留策略（当前全量保留，长期会膨胀）

---

## 七、P3：执行后端扩展

### P3-1 多设备（Fleet）

- 设备身份、配对、撤销
- 设备端 daemon 执行 Agent，中心端只做编排
- **状态归属**：设备拥有进程/文件/终端；中心端拥有 Run/Task/Gate
- 断线时：中心端保留最后确认状态并标记时间；设备重连后按 `generation` 补齐

### P3-2 Agent 接入收敛到 ACP

- 通用 ACP Adapter（基于 `agent-client-protocol` crate）
- 保留 Flavor 层表达差异（参考 codex-host 的 Adapter+Flavor 双层）
- **触发条件**：当第 4 个专用 parser 出现时，必须先做这层抽象再做第 5 个

### P3-3 Provider 生命周期

- 在设置里完成安装/更新/卸载/登录
- 必须区分"a7gent 托管安装"与"用户自己的安装"，卸载只删前者
- 安装来源必须可展示、可校验，不静默 `curl | sh`

---

## 八、文档治理

当前 `docs/` 有 6 份，内容重叠。收敛为：

| 文件 | 角色 |
|---|---|
| `docs/PLAN.md` | **总纲，唯一权威**（草案期名为 `PLAN-v1.md`，定稿时改名） |
| `docs/PLAN-v1-REVIEW.md` | 评审记录：被证伪的方案内容、修正依据 |
| `docs/ANALYSIS-*.md` | 外部项目分析与取舍依据 |
| `docs/adr/NNNN-*.md` | 架构决策记录，每条决策一份 |
| `docs/archive/` | `ROADMAP-v0.3.md`、`ROADMAP-v0.4.md`，标注"已被 PLAN.md 取代" |

> **修订说明（评审 N4）**：v1 正文说 `PLAN-v1.md` 是唯一总纲，第八章又要求改名为 `PLAN.md`，
> 自相矛盾。现统一为：**草案期 `PLAN-v1.md`，定稿时改名为 `PLAN.md` 并删除旧 `PLAN.md`。**

**ADR 要记录否掉的选项**：codex-host 有一份 "被推翻的结论" 文档。
记录**为什么否掉某条路**与记录选了什么同等重要，否则后来者会重走。

本方案的 ADR 起点（从评审已产生）：

- `0001-为什么不跟随多 Agent 工作台路线`
- `0002-为什么成功不允许跨-attempt`
- `0003-为什么-script-节点先只做-shell`

## 九、质量门禁（对 a7gent 自身）

这是"用 a7gent 的方式开发 a7gent"：

| 门禁 | 标准 |
|---|---|
| 格式 | `cargo fmt --check` 必须干净 |
| 静态检查 | `cargo clippy --all-targets` 零 warning |
| 单元 + 集成 | `cargo test` 全绿，且**新行为必须有新测试** |
| 缺陷记录 | 已知未修缺陷用 `#[ignore]` + 注释指向 ADR，不留口头承诺 |
| 真实执行 | 涉及 Agent 的改动，必须有至少一次真实 E2E（不能只用 mock） |
| **E2E 不得假绿** | 依赖缺失时**不许 `eprintln!(SKIP)` 后 `return`**（现状 `runtime/codex_exec.rs:417`）。改为 `#[ignore]` + 显式说明，或环境变量开启并在 CI 里强制打开 |
| 证据等级 | 汇报中每条结论标注 1–5 级，安全相关事实推到 4 级以上 |
| 状态写入 | 生产路径禁止调用裸写接口；由测试守住（见 M4） |

**测试不得断言 LLM 的输出措辞**——上一轮因此踩过 flaky（`回复应包含 hello`，3 次挂 1 次）。
只断言结构性事实。

---

## 十、里程碑与验收

| 里程碑 | 内容 | 完成标准 |
|---|---|---|
| **M0** | **地基**：schema 迁移 + G8 消除裸写 + 最小安全恢复 | 升级测试通过；无事件的状态写入为 0，由测试守住 |
| **M1** | 栅栏（execution_id + 证据归属） | 5 条测试驱动真实入口；`#[ignore]` 探针转正 |
| **M2** | 检查归属（CheckSpec + 统一命令运行器） | 旧代 Engine 通过 + 新代 Agent 通过 → 仍不通过；迁移清单勾完 |
| **M3** | 控制面分离（P0-4） | 任务运行中 `pause` 返回 200 而非 409 |
| **M4** | 流式回收 + 取消协议（P0-5） | 慢任务可被取消；迟到结果被栅栏丢弃 |
| **M5** | 租约完整版（CAS + 心跳 + 接管） | 真实双进程互斥；执行中过期可接管 |
| **M6** | rework | 端到端"打回→修复→通过"，含旁支下游处理 |
| **M7** | Script（仅 Shell） | `bug-fix` 验证不走 LLM |
| **M8** | 上下文重排 + Pausing | 上下文有优先级；暂停不报错 |
| **M9** | G10 评审独立性 | reviewer 身份与被审 attempt 可追溯 |
| **M10** | 控制面扩展（mailbox / 追加指令） | 运行中可追加指令 |
| **M11** | 多设备 | 两台设备各自跑 Run，状态不串 |

**排序修正（第二轮评审）：**

v2 的排序有**自相矛盾**：M0 要求"恢复前先持租约"，但租约在 M3；
M1 要求"消除裸写"，但 G8 清理在 M4。**依赖倒置。**

**第三轮修正（更彻底）**：

第一轮修的 M0 依赖 M3 的租约，仍是倒置。根因是**把"控制"和"执行"绑在同一把锁上**。

修正后的顺序逻辑：

1. **M0** 只做地基：迁移 + 消除裸写 + 让恢复不再无条件杀任务（**不引入租约**，
   改为"只有显式接管才恢复"）；
2. **M1/M2** 补栅栏与检查归属——它们是纯数据层改造，不依赖锁；
3. **M3** 先分离控制面（P0-4），使 pause/cancel/approve 不再需要执行租约；
4. **M4** 再做流式回收 + 取消协议——这是 rework 的真正前置；
5. **M5** 才做完整租约，此时"控制面不再抢锁"，双进程语义才清晰；
6. **M6** rework 得以落地（它依赖 M4 的取消能力）。

**关键**：租约从"贯穿全程的前置"降级为"M3 之后才需要的基础设施"，
因为它服务于"多实例执行"，而不是"单实例的状态正确性"。

> 相比 v1：里程碑从 7 个增到 12 个（M0–M11），其中 M3/M4 是第三轮新增的控制面改造，
> 它们是 rework（M6）与 mailbox（M10）的共同前置。

每个里程碑结束都跑：`fmt` + `clippy` + `test` + 相关真实 E2E。

---

## 十一、风险

| 风险 | 缓解 |
|---|---|
| P0 改动触及状态机核心，容易引入回归 | 改动前后各跑一次全量；探针测试先行 |
| Script 节点的沙箱安全 | 默认在 run workspace 内、超时、不继承敏感环境变量 |
| rework 的级联重置可能造成大范围重跑 | `max_reworks` 上限 + 每次重置记事件，可审计 |
| 多设备一致性 | 先做租约（P0-3），再扩到设备；不做分布式事务 |
| 范围蔓延 | 第四节已明确非目标；新增需求先进 ADR 再排期 |
| **P0-1 实现漏接入口** | 验收测试必须驱动真实入口（`step`/`step_parallel`/`approve`），不能只测 `Store`（评审 N5） |
| **证据跨代污染** | 所有证据绑定 attempt；测试"新一轮缺证据不能成功"（评审 F3/F4） |
| **`Engine::new` 误杀任务** | 恢复前必须持租约（P0-0a）；每加入一个 `Engine::new` 调用点都要评估（评审 F6） |
| **rework 级联半途失败** | 单事务 + 幂等；测试连调两次只记一次事件（评审 F7） |
| **控制面与执行面共用锁** | P0-4 分离；M3 验收要求"运行中 pause 返回 200" |
| **rework 无取消基础** | P0-5 流式回收前置；不完成则 rework 只能等全部任务跑完 |
| **E2E 假绿** | 禁止 SKIP 后 return，改为 `#[ignore]` 或强制开启 |
| **CheckSpec 改造打碎现有测试** | M2 验收含迁移清单逐项勾掉；编译失败即视为未完成 |
| **里程碑继续倒置** | 每条里程碑的"完成标准"必须能在**前面已完成**的里程碑基础上达成 |

---

## 十二、本次不做

- 不写任何实现代码（本文档是方案）
- 不改动现有测试与实现
- 不新增依赖
- 不修复已知缺陷 G1–G10（它们是本方案的输入，不是本方案的产出）

## 十三、评审历程与当前状态

| 轮次 | 评审方 | 结果 | 处理 |
|---|---|---|---|
| 第一轮 | Designer（v1） | 9 阻塞 + 7 非阻塞 | 全部修订进 v2 |
| 第一轮 | Reviewer（v1） | 同上，且实跑基线 129/1 | 全部修订进 v2 |
| 第二轮 | Reviewer（v2） | 3 阻塞 + 逐项判定 A–L | 修订进 v3 |
| 第三轮 | Designer（v2） | 未出报告，但暴露关键矛盾 | 已独立验证并修订进 v3 |

**降级说明**：本机 `claude` provider 不可用，原定的 Designer/Reviewer profile 无法使用，
两轮评审均降级到 `codex`。`claude` 修复后建议对 v3 再做一次独立复审。

**v3 仍未解决、需要第四轮讨论的**：

1. 租约所有权模型（控制命令与执行是否共用）——P0-4 给了方向，但细节未定；
2. 流式回收后，执行器的取消响应点如何定义（哪些 Agent 能在中途停）；
3. 全后代重置的重跑代价是否可接受，或需要"产物失效"的细粒度机制；
4. **P0-4 的"控制命令表"是否需要独立进程/线程消费**，
   还是由 `step` 开头同步消费即可（后者简单，但长任务期间命令会延迟生效）。
