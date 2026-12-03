# a7gent

流程驱动的多 Agent 工作台。**当前 v0.3**：可恢复编排内核 + 取消/暂停 + 真实并行 + 受控上下文 + 双 Agent 运行时 + 可订阅事件流。

## 现在能做什么

```bash
# 演示模式：用脚本化证据验证调度与门禁链路
cargo run -- run bug-fix "修复滚动抖动" --approve

# 真实模式：驱动真实 Agent 执行，实时打印它正在做什么
cargo run -- run investigation "说明 lib.rs 做什么" --real --cwd /path/to/repo --approve
cargo run -- run investigation "说明 lib.rs 做什么" --claude --cwd /path/to/repo --approve

# 事件流：供 UI 订阅
cargo run -- serve --bind 127.0.0.1:7777 --db ./a7gent.db
#   GET /health
#   GET /runs
#   GET /runs/{id}/snapshot
#   GET /runs/{id}/events?after=<seq>   (SSE)
```

用 `--db` 让 `run` 持久化，`serve` 才能读到同一份数据。

真实模式输出示例（每一步都是人能读懂的一句话，不是原始 JSON）：

```text
执行器: 真实 codex（/tmp/repo）
已批准计划，开始执行
    · 会话已建立
    · 开始处理任务
    · 阅读代码…
    · 阅读代码 · 完成
    · 整理结论: 这个函数把两个整数相加…
    · 本轮结束
```

## 设计边界

```text
Workflow   怎么做（阶段、门禁）   ← a7gent 拥有
Team       谁来做（角色、能力）   ← a7gent 拥有
Task DAG   这次做什么             ← a7gent 拥有
Runtime    在哪台设备执行         ← 可替换边界（v0.1 尚未实现）
```

**Core 是状态唯一写入者。** Agent 只能提交证据，是否成功由门禁求值决定。

完整方案见 [`docs/PLAN.md`](docs/PLAN.md)。

## 已实现的硬约束

| 约束 | 位置 | 测试 |
|---|---|---|
| 计划无环、依赖存在、并发 > 0 | `src/plan.rs` | `plan::tests` |
| 依赖未成功不派发 | `src/scheduler.rs` | `scheduler::tests` |
| 只读并行、写入串行 | `src/scheduler.rs` | `scheduler::tests` |
| 状态迁移白名单 | `src/domain.rs` | `domain::tests` |
| 缺证据不算成功 | `src/gate.rs` | `gate::tests` |
| 复现必须"前失败后通过" | `src/gate.rs` | `gate::tests` |
| 人工门禁不可自动通过 | `src/engine.rs` | `engine::tests` |
| 重启后不重复派发 | `src/store.rs` | `tests/acceptance.rs` |
| 事件序号单调持久化 | `src/store.rs` | `tests/acceptance.rs` |
| Run 完成必须显式验收 | `src/engine.rs` | `engine::tests` |
| 执行前必须显式批准计划 | `src/engine.rs` | `tests/acceptance.rs` |
| 状态写口不对执行器开放 | `src/store.rs` | `tests/acceptance.rs` |
| 执行器无法伪造人工放行 | `src/domain.rs` | `tests/acceptance.rs` |
| 门禁取最新证据（重试不掩盖失败） | `src/gate.rs` | `tests/acceptance.rs` |
| 状态与事件同事务写入 | `src/store.rs` | `tests/acceptance.rs` |
| 崩溃遗留 Running 回收为失败 | `src/engine.rs` | `tests/acceptance.rs` |
| 被拒绝的验收无副作用 | `src/engine.rs` | `tests/acceptance.rs` |
| 下游必须收到上游产物 | `src/engine.rs` | `tests/acceptance.rs` |
| 只读任务强制只读沙箱 | `src/runtime/codex_exec.rs` | 单元测试 |
| 过程事件不丢未知类型 | `src/runtime/codex.rs` | 录制回放测试 |
| 存储损坏返回错误而非 panic | `src/store.rs` | `store::robustness_tests` |
| 取消后无 Running 残留 | `src/engine.rs` | `tests/acceptance.rs` |
| 有任务在跑时不能暂停 | `src/engine.rs` | `tests/acceptance.rs` |
| 并行下事件顺序确定 | `src/engine.rs` | `tests/acceptance.rs` |
| 上下文超出预算显式截断 | `src/executor.rs` | `executor::budget_tests` |
| 内部机制事件不进用户视图 | `src/runtime/claude.rs` | 单元测试 |
| SSE 补历史并发送终止事件 | `src/server.rs` | `tests/server.rs` |

## 开发

```bash
cargo test          # 85 单元 + 34 端到端
cargo clippy --all-targets
cargo fmt --check
```

需要 Rust stable。无其他系统依赖（SQLite 已 bundled）。

## 过程可视化

`src/runtime/` 把不同 Agent 的协议收敛成统一事件：

```rust
ProcessEvent { seq, activity, summary, detail }
```

- `summary`：给人看的一句话（"阅读代码"、"运行命令 · 退出码 3"）；
- `detail`：给机器看的原始命令、输出、退出码，UI 默认折叠；
- `activity`：`Reading` / `RunningCommand` / `Editing` / `Responding` … 由确定性规则分类；
- 未知事件保留原文，不丢弃。

事件形状来自**真实运行录制的 fixture**（`tests/fixtures/`），不是从文档猜的。

## 已实现的过程可视化

四种 Agent 方言差异全部收敛在 parser 内，`ProcessEvent` 不变：

| 运行时 | 解析器 | 事件来源 |
|---|---|---|
| Codex | `runtime::codex` | 真实录制 fixture |
| Claude Code | `runtime::claude` | 真实录制 fixture |

噪声处理：`thinking_tokens` 按 500 token 聚合，钩子/权限检查/进度等内部事件静默，
但仍保留在原始行日志里可查。

## 下一步（未实现）

1. 通用 ACP 适配，减少每种 CLI 单独写 parser。
2. 前端 UI：直接消费 `snapshot` + `events`。
3. 设备（Fleet）与 Provider 生命周期管理。
4. Workflow 规划器：由目标生成 Plan，而不是只从固定模板取。
