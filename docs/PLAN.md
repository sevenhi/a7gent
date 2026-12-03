# a7gent 详细方案（v0.1 垂直切片）

## 1. 定位

a7gent 是**流程驱动的多 Agent 工作台**：用户给出目标，系统选择工作流、生成最小角色团队与任务图，
在可预览、可干预、可验收的前提下调度不同 Agent 执行，并把过程渲染成用户能看懂的工作过程。

四层边界，不得混淆：

| 层 | 回答的问题 | 拥有者 |
|---|---|---|
| Workflow | 应该怎么做（阶段、门禁） | a7gent Core |
| Team | 需要谁做（角色与能力） | a7gent Core |
| Task DAG | 本次具体做什么 | a7gent Core |
| Runtime | 在哪、用什么执行 | Device（本机/远程） |

**Core 是 Run/Task/Gate 状态的唯一写入者。** Agent 只能提交结果，不能直接改状态。

## 2. 与现有工具的关系

- **Paseo / T3 Code / Orca / Antumi**：控制多个 Agent；a7gent 复用的是 Agent 进程与协议能力。
- **Pstack**：提供工程流程知识（复现→根因→修复→复验、先定数据结构、多方案竞赛、对抗审查）。
  a7gent 把它编译成有状态、有门禁、可恢复的 Workflow，而不是复制一批 `SKILL.md`。
- **ACP / AG-UI / Agentplay**：分别提供协议、Agent→UI 事件、会话回放；a7gent 自研编排与状态层。

**Paseo 不是依赖项。** 它是未来可选 Connector，与 ACP/CLI Adapter 平级。

## 3. 非目标（v0.1）

不做 UI、不做真实 Agent 接入、不做多设备网络、不做自动组队 LLM 规划。
本阶段只证明：**流程、DAG、门禁、持久化、恢复是真的可运行。**

## 4. 核心实体

```text
Run        一次目标执行；绑定设备与项目；冻结 Workflow 版本与 Plan 快照
TaskSpec   计划中的任务：角色、读写权限、依赖、门禁、期望产物
TaskRecord 任务运行时状态；由 Core 唯一写入
Artifact   产物（报告、diff、命令输出）；内容寻址
CheckResult 检查结果（复现前后、测试、构建）
Event      追加式事件，单调 sequence，用于 UI 投影与恢复
Gate       门禁：产物 / 命令 / 复现变化 / 评审 / 人工
```

## 5. 状态机

```text
Run:  Draft → Planning → AwaitingApproval → Ready → Running
                                          Running ⇄ Paused
                                          Running → Blocked → Running
                                          Running → Reviewing → Accepted
                                          任意 → Cancelled / Failed

Task: Pending → Ready → Running → Succeeded
                       ├→ AwaitingInput
                       ├→ Failed
                       ├→ Skipped（依赖失败）
                       └→ Cancelled
```

硬规则（由代码强制，不靠提示词）：

1. 依赖未全部 `Succeeded` 的任务不得进入 `Ready`。
2. 同一 Run 内并发不超过 `max_parallel`。
3. 同一 Run 内**同时最多一个 Write 任务运行**（共享目录写串行化）。
4. 任务只有提交结果**且门禁通过**才算 `Succeeded`。
5. 计划不得有环、不得引用不存在的依赖、不得超过 `max_tasks`。
6. 结果未知（进程消失且无结果）标 `Failed` 或 `Unknown`，不得视为成功。
7. 执行前必须显式调用 `approve_plan()`；`step()` 不会代替用户批准计划。
8. 状态写口是 `pub(crate)` 的接口，只有引擎能改状态；执行器只能提交 `AgentEvidence`。
9. 状态迁移与对应事件在同一 SQLite 事务内写入。
10. 门禁取同一 check_id 的**最新**记录，重试后旧记录不能掩盖本次失败。
11. 启动时把遗留的 `Running` 任务视为结果未知，标记 `Failed` 并记录事件。

## 6. 门禁

```text
ArtifactRequired      必须提交指定类型产物
CommandCheck          指定命令的 CheckResult 必须达到期望退出码
ReproductionChanged   同一 check_id 的 before 必须失败、after 必须通过
AgentReview           指定角色提交评审产物（判断类，需附证据）
HumanApproval         必须用户确认（永远不能自动通过）
```

门禁由 Core 求值；Agent 自报"我做完了"不构成证据。

## 7. 事件模型

```text
EventEnvelope { event_id, sequence, ts, run_id, task_id?, actor, kind, payload }
```

追加式写入；UI 通过 snapshot + sequence 增量订阅。
恢复策略：以持久化状态为准，重放事件重建时间线；无法确认的步骤标 unknown，不自动重试有副作用的操作。

## 8. Workflow 模板

v0.1 内置三个：

- `investigation`：澄清 → 只读调查 → 汇总
- `bug-fix`：复现（门禁：失败证据）→ 根因 → 修复 → 复验（门禁：before 失败/after 通过）→ 审查 → 人工验收
- `feature`：影响面分析 → 方案 → 实现 → 验证 → 审查 → 人工验收

模板冻结到 Run；修改模板不影响历史运行。

## 9. 模块边界

```text
crates 内（v0.1 单包多模块）
  domain     实体、状态机、状态迁移校验
  plan       计划编译、DAG 校验（环、缺失依赖、预算）
  scheduler  就绪计算、并发上限、写串行化
  gate       门禁求值
  store      SQLite 持久化（run/task/artifact/event）
  executor   执行器抽象 + 假执行器
  engine     调度循环：就绪 → 派发 → 收结果 → 门禁 → 迁移
  workflow   内置模板
```

后续拆分：`a7gent-runtime`（ACP/CLI）、`a7gent-fleet`（设备）、`a7gent-provider`（安装维护）。

## 10. 里程碑

| 阶段 | 内容 | 验收 |
|---|---|---|
| M0 | 领域模型 + DAG 校验 | 单元测试：环/缺失依赖/超预算被拒 |
| M1 | 调度与门禁 | 依赖顺序、写串行、门禁拦截有测试 |
| M2 | SQLite 持久化与恢复 | 重开数据库状态一致，不重复派发 |
| M3 | CLI 垂直演示 | `a7gent run` 跑完 bug-fix 并输出时间线 |
| M4 | 真实 Runtime（Codex `exec --json`） | 真实 Agent 跑通 investigation，过程事件可读 |
| M5 | UI + 过程可视化 | 阶段/活动/产物可见 |
| M6 | 多设备 + Provider 生命周期 | 远程设备安装与运行 |

本仓库当前完成 M0–M4（Codex 单一 Runtime）。

## 11. 验收标准（M0–M3）

1. 有环计划被拒绝，错误信息指出成环任务。
2. 依赖未完成时下游不派发。
3. 只读任务可并行，写入任务串行。
4. 缺少必需产物的任务不能成功。
5. `reproduction_changed` 门禁在 before 未失败时拒绝通过。
6. 进程重启后状态一致，已完成任务不重复派发。
7. 事件 sequence 单调递增并持久化。
8. 每个任务的成功可追溯到产物与检查记录。

以上全部由 `cargo test` 覆盖。

## 12. 风险

- 假执行器验证不了真实 Agent 的恢复语义，M4 必须用真实 Agent 复验。
- 门禁类型过少会退化成"提示词流程"，需要按实际工作流逐步补类型。
- SQLite 单写模型在多设备阶段需要重新评估（中心端与设备端各自拥有状态）。
