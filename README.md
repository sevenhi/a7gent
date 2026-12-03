# a7gent

流程驱动的多 Agent 工作台。**当前为 v0.1 垂直切片**：只实现编排核心，不接真实 Agent、无 UI。

## 现在能做什么

```bash
cargo run -- run bug-fix "修复滚动抖动" --approve
cargo run -- run feature "增加任务依赖"        # 会停在人工验收
cargo run -- run investigation "看看现状"
```

输出包含每个任务的状态、证据计数，以及完整的状态迁移时间线。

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

## 开发

```bash
cargo test          # 48 单元 + 20 端到端
cargo clippy --all-targets
cargo fmt --check
```

需要 Rust stable。无其他系统依赖（SQLite 已 bundled）。

## 下一步（未实现）

1. `Executor` 的真实实现：ACP / Claude Code / Codex 子进程。
2. 事件流对外暴露（WebSocket + snapshot/sequence），供 UI 与 CLI 订阅。
3. 设备（Fleet）与 Provider 生命周期管理。
4. Workflow 规划器：由目标生成 Plan，而不是只从固定模板取。
