# a7gent

流程驱动的多 Agent 工作台。**当前 v0.2**：编排核心 + 真实 Codex 执行 + 结构化过程事件。

## 现在能做什么

```bash
# 演示模式：用脚本化证据验证调度与门禁链路
cargo run -- run bug-fix "修复滚动抖动" --approve

# 真实模式：驱动真实 Codex 执行，实时打印它正在做什么
cargo run -- run investigation "说明 lib.rs 做什么" --real --cwd /path/to/repo --approve
```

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

## 开发

```bash
cargo test          # 64 单元 + 21 端到端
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

## 下一步（未实现）

1. 更多 Runtime：Claude Code `stream-json`、ACP 通用适配。
2. 事件流对外暴露（WebSocket + snapshot/sequence），供 UI 订阅。
3. 设备（Fleet）与 Provider 生命周期管理。
4. Workflow 规划器：由目标生成 Plan，而不是只从固定模板取。
5. 并行执行：当前 `step` 是同步串行的，`max_parallel` 只在调度计算层面生效。
