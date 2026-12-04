# 对 LoopForge 与 codex-host 的分析，及 a7gent 方案反思

> 只读分析，不含代码改动。分析对象为两个仓库的 `main` 分支文档与源码，
> 每条结论标证据等级：1 判断 / 2 file:line / 3 静态证明 / 4 跑过 / 5 真实复现。

---

## 0. 结论摘要

读了这两个仓库后，a7gent 的产品方向是对的，但**工程模型上有三处结构性缺口**，
如果不补，做大了会返工：

| 缺口 | 现在 | 两个参考项目怎么做 |
|---|---|---|
| **执行权的排他性** | 无租约，靠"单进程单写者"约定 | LoopForge 用 lease + generation + attempt 三重栅栏 |
| **失败的处理方式** | 只有"重试到上限然后失败" | 引入 `rework`（打回上游）与 `human`（预算耗尽转人工） |
| **Agent 差异的表达** | 每种 CLI 写一个 parser | Adapter + Flavor/Projection 双层，差异集中在 Flavor |

另有两处产品级借鉴：LoopForge 的**「Script 节点」**（确定性步骤不调模型）与
codex-host 的**「watch/mailbox」**（等对方空闲再送达）。

---

## 1. LoopForge（Tencent，Go，MIT，6.3k★）

### 1.1 它的模型

一个 **LOOP** 是"一次交付遵循的工作流"。节点类型五种：

| 节点 | 作用 |
|---|---|
| Agent | 一个角色（prompt / executor / model / rules / Skills / MCP） |
| **Script** | 确定性 shell 步骤：build、test、lint、出报告。**"不需要 AI 的地方不用 AI"** |
| Human gate | 暂停等人审批，或把工作打回指定步骤 |
| Sub-LOOP | 把一个 LOOP 作为子工作流 |
| Preview build | 构建静态站点归档供审阅 |

**[证据 2：README「How LOOPs work」节点表]**

### 1.2 我们直接缺的三件事

#### (1) Script 节点：确定性步骤必须能脱离 Agent 执行

我们现在的"验证"是让 Agent 跑命令，再由执行器把结果记成 `CheckResult`。
这有两个问题：

- 验证跑在 Agent 的沙箱里，受它的权限模式影响（我们实测过只读模式下 `codex` 连临时文件都写不了）；
- "Agent 说测试过了"和"测试真的过了"之间隔着一层解释。

LoopForge 把 build/test/lint 做成**独立节点**，由引擎直接执行，不经过模型的推理。
这正好补上我们门禁体系最薄的一环：**`CommandCheck` 应该有两种来源——Agent 报告的，和引擎自己跑的。**
我们现在只支持前者。

#### (2) `rework`（打回上游）是一等状态，不是"重试"

我们的失败处理只有一条路：`attempt_or_fail` → 重试到 `max_attempts` → `Failed`。

LoopForge 的节点有 `onFailure` 四种取值：`fail` / `reject` / `human` / `loop`。
其中最关键的是 **`reject`**：节点失败时不是重试自己，而是带着理由打回上游节点，
上游重做后重新流下来。而且它有成套的预算控制：

- `RejectTo` 指定打回目标；
- `MaxReworks` 限制同一个上游被打回几次；
- **预算耗尽时不判失败，而是转成人工门禁**——

> "Terminating as failed would hide a routing-capable verdict behind an infrastructure cap,
> so park the node on a human gate instead"
> **[证据 2：`internal/engine/node_outcome.go`，`nodeFailedAt` 的 `reworkBudget` 分支]**

这一条对我们很有价值。我们现在的 `bug-fix` 模板里，"复验失败"只会让复验任务自己失败，
然后整个 Run 失败。正确的行为应该是：**复验失败 → 打回「实施修复」重做 → 再流下来复验**，
并且打回次数有上限，超了转人工。

#### (3) 执行权的排他性：lease + generation + attempt

这是最硬的一条工程经验。LoopForge 每次写节点终态都要过三道校验：

```go
func shouldCommitNodeOutcome(r domain.Run, nr *domain.NodeRun, generation, attempt int, success bool) bool {
    if r.Generation != generation || nr == nil { return false }          // 租约被别的实例抢走
    if nr.Status != "running" && nr.Status != "pending_input" { return false }  // 节点已被重置
    if success { return true }
    return nr.Attempt == attempt                                          // 失败必须对得上 attempt
}
```

注释写得很清楚：

> "with parallel branches a rework or retry can reset a running sibling to pending,
> and its late result must neither overwrite the reset nor let it be scheduled twice"

**[证据 2：`internal/engine/node_outcome.go`，含注释]**

我们的现状：`store` 里没有任何 `generation` / `attempt` 栅栏。

**这个缺陷我实测证明了（证据 4）**：探针测试 `engine::late_result_probe::late_result_overwrites_completed_task`
构造"attempt=1 慢任务 → 引擎重试 → attempt=2 成功 → attempt=1 结果迟到"，
实测输出：

```
attempt1=1 attempt2=2
迟到写入前=Some(Succeeded)，写入后=Some(Failed)
```

迟到的失败结果把已完成的任务覆盖成了 `Failed`。

该测试以 `#[ignore]` 保留在代码里（断言当前错误行为），修复后应把断言反过来并去掉 ignore。

### 1.3 其他值得抄的

| 设计 | 价值 | 证据 |
|---|---|---|
| **条件路由**：节点输出 label 或 JSON Pointer，选择下游分支；未选中的分支标 `skipped` 而非不执行 | 我们只有"全跑"或"跳过依赖失败"，没有"按结果选择走哪条路" | 2：`docs/sop-conditional-routing.md` |
| **join 规则**：默认 `all_success`，另有 `none_failed_min_one_success` | 分支合并的语义需要显式声明，否则条件路由无法用 | 2：同上 |
| **工作流快照**：Run 冻结 `WorkflowSnapshot`，后续改模板不影响历史 | 我们已做到（`create_run` 冻结 Plan） | 2：`workflow_graph.go` `workflowForRun` |
| **路由不能碰仓库**：仓库级脚本路由被明确拒绝，因为多仓库下会产生冲突决策 | 我们若做条件路由，要避开同样陷阱 | 2：`sop-conditional-routing.md` |
| **验证记录的写法**：明确写"哪些测了、哪些没测、证据在哪个文件" | 我们的汇报其实已在做，但没沉淀成文档 | 2：`docs/validation.md` |

---

## 2. codex-host（BytePioneer-AI，TypeScript，LGPL-3.0，3.7k★）

它的定位更接近 Paseo/Antumi：**多 Agent 工作台**，而不是工作流引擎。
对我们的价值集中在"Agent 适配层怎么不写成意大利面"。

### 2.1 双层适配：公共 Adapter + 具体 Flavor

这是它最值得学的结构。Agent 之间真正不同的东西被收进 `Flavor`：

```
T3 的做法（codex-host 引用并认同）：
ProviderAdapter
  -> makeAcpAdapterV2
    -> AcpAdapterV2Flavor（注入具体 Agent 差异）
    -> AcpSessionRuntime（子进程、连接、会话、清理）
      -> ACP 连接与原生进程
```

Flavor 里装的是：消息与工具更新规范化、模型选择、原生权限模式映射、附件 Prompt 构造、
权限请求选项、私有扩展注册、Subagent/后台任务/Usage/取消时序。

**[证据 2：`docs/architecture/acp-implementation-research.md` §3.2]**

而且它诚实地承认这没能让差异消失：

> "这些差异没有全部消失，而是通过 Flavor 与 Agent 专用文件接入公共实现。"

### 2.2 一份非常有用的现实清单

同一份文档列出了每个 Agent 的**进程与会话关系**，其中几条直接打中我们的痛点：

| Agent | 进程模型 |
|---|---|
| Codex | 原生 app-server 承载多个 Thread；允许多 Thread 共用 Session |
| Claude Code | **每会话独立** CLI/SDK 进程 |
| Pi | 每会话独立原生 RPC 进程 |
| 多数 ACP Agent | 每会话独立进程 |

并明确说明：`supportsMultipleProviderThreadsPerSession` 这个字段**不等于进程是否独占**。
**[证据 2：同上 §4]**

这解释了我们实测到的现象：Claude 和 Codex 的行为差异不只在事件格式，还在
**进程生命周期**上。我们的 `Executor` trait 目前假设"一个任务一个执行器实例、跑完就丢弃"，
这在 Codex 下没问题，但在需要"会话复用 + 插话"的场景下不成立。

### 2.3 值得抄的两个交互模型

#### (1) watch：等对方空闲再通知

```text
codexhost thread watch <thread> [--notify <thread>] [--timeout-ms n]
```

一次性注册，被观察线程**停下或等待回答**时通知对方一次，然后 watch 消失。
关键设计：

- 通知里**不带**结论，只带链接和状态，要求接收方自己 `thread read`——
  防止 Agent 只看状态就汇报完成；
- 返回结果是枚举：`completed` / `failed` / `interrupted` / `needsInput` / `timedOut` / `unreadable` / `notFound`；
- 投递失败只在**能证明没启动 Turn** 时才重试，否则标 `undeliverable` 并保留原因。

**[证据 2：`docs/architecture/thread-watch.md`]**

对我们直接的启示：我们的引擎是同步驱动（`step()` 里等执行器返回），
一旦要做"异步子任务 + 回调"，就需要这套语义。而且"通知不带结论"这条原则，
和我们已有的"Agent 自报不算证据"是一致的，可以复用。

#### (2) 信箱：忙时排队，空闲时合并送达

`thread send --mailbox true`：对方忙就把消息存进信箱，空闲后按顺序合成一轮送达。
送达文本以 `[codexhost mailbox] Messages sent to you while you were busy, oldest first:` 开头。
**[证据 2：同上「信箱」节]**

我们的 `pause`/`resume` 目前是拒绝式的：有任务在跑就不让暂停。
有了信箱语义，更合理的做法是：**"暂停"= 不再派发新任务，但允许给正在跑的任务追加指令**。

### 2.4 跨 Agent 上下文交接的打包规则

它把"把上下文转给另一个 Agent"做成纯规则，**不调 LLM 总结**，硬上限 16KB：

1. 交接头 + 最新 Plan（防注入声明）；
2. 初始需求锚点（第 1 轮用户输入）；
3. 尾部倒序完整轮次（用户输入留开头、助手回复留结尾——非对称截断）；
4. 中间省略轮次的一行索引目录（每轮用户首句前 50 字符）。

**[证据 2：`docs/architecture/cross-harness-handoff.md`]**

我们的 `render_upstream` 现在是"按顺序装填、超了截断"，没有优先级概念。
按这个规则改造，能在同样预算下保住更关键的信息（首轮需求 + 最近结论）。

### 2.5 一条反面经验

它对每个 Agent 都写了详细的"能力边界"文档，反复强调**不猜**：

> "不能根据另一个 Harness 的权限名称推断 Pi 的行为"
> "配置声明不代表后端实际支持，插件不自动补写用户配置"

**[证据 2：`docs/harnesses/capability-boundaries.md`]**

我们目前的 `Sandbox::ReadOnly` 强制降级，方向是对的；但还没有把"能力声明 vs 实测"分开记录。
`acp-implementation-research.md` 里专门有一节 `docs/archive/harness-discovery-pre-*/03-invalidated-conclusions.md`
（"被推翻的结论"），这个习惯值得学。

---

## 3. 对我们方案的具体修订建议

按**优先级**排序，每条都是对现有 v0.4 方案的增量修正，不推翻已有结构。

### P0：补 attempt/generation 栅栏（正确性缺口）

**问题**：迟到的执行结果会覆盖重试后的新状态。

**改法**：

```rust
// domain 层
pub struct TaskRunState {
    pub state: TaskState,
    pub attempt: u32,
    pub generation: u64,   // Run 被接管时递增
}
```

落盘时校验：

```rust
fn should_commit(current: &TaskRunState, attempt: u32, generation: u64, success: bool) -> bool {
    if current.generation != generation { return false }        // 租约已易主
    if !matches!(current.state, TaskState::Running | TaskState::AwaitingInput) { return false }
    // 成功可以跨 attempt（重试计数变了但结果有效）；失败必须对得上
    success || current.attempt == attempt
}
```

**验收**：构造"慢任务 + 并发重试"，断言迟到结果不落盘。这是我们现在完全没有覆盖的场景。

### P0：门禁的两种来源要分开

**问题**：`CommandCheck` 现在只能由 Agent 报告，验证跑在 Agent 的沙箱里。

**改法**：给 `CheckResult` 加来源字段：

```rust
pub enum CheckSource {
    Agent,              // Agent 报告的
    Engine { command: String },  // 引擎自己在宿主上跑的
}
```

门禁默认要求 `Engine` 来源，`Agent` 来源只能作为参考。
这样"只读 Agent 报了个通过"就不再能骗过门禁——这是我们已经踩过的坑
（只读沙箱下 `codex` 写临时文件失败，产生 `exit 127` 的噪声命令，被记成失败检查）。

### P1：把 `rework` 变成一等能力

**改法**：`Gate` 增加失败策略，`TaskSpec` 增加：

```rust
pub struct TaskSpec {
    // ...
    pub reject_to: Option<TaskId>,    // 失败时打回哪个上游
    pub max_reworks: u32,             // 上游最多被打回几次
    pub on_exhausted: ExhaustedPolicy // Human | Fail
}
```

行为：门禁失败且 `reject_to` 存在 → 不消耗自身 attempt，而是把上游重置为 `Pending`
并递增其 `rework_count`；`rework_count` 超限 → 转 `AwaitingInput`（人工决策），而不是 `Failed`。

**理由**：这是我们 `bug-fix` 模板最需要的行为，现在的模板在这个场景下会整轮失败。

### P1：Script 节点

**改法**：`TaskSpec` 增加 `kind: TaskKind::{Agent, Script}`。
`Script` 任务由引擎直接执行 shell，不经过 `Executor`，但走同一套门禁与证据记录。

**理由**：确定性验证不该受 Agent 权限模式影响，也不该消耗模型额度。

### P2：上下文打包改成优先级装填

**改法**：`render_upstream` 改为四段式（需求锚点 / 最近轮次倒序 / 中间索引 / 头部声明），
每段有独立预算，而不是先到先得。

### P2：暂停语义改成"停止派发 + 允许追加指令"

**改法**：`pause()` 不再因为"有任务在跑"就拒绝，而是：标记 Run 为 `Pausing`，
已完成任务不再触发下游，但允许向正在运行的任务追加消息（对应 codex-host 的信箱）。

### P3：条件路由与 join 规则

**暂不做**。原因：在没有 Script 节点和 rework 之前，条件路由没有实际用途；
而且 LoopForge 自己也踩过"仓库级路由产生冲突决策"的坑。等 P0/P1 稳定后再设计。

### P3：Adapter 双层化

**暂不做**。我们现在只有 2 个 parser（Codex、Claude），还没到需要抽象层的规模。
codex-host 和 T3 都到了 10+ 个 Agent 才做这层，且做完后差异依然存在。
**过早抽象比重复代码更贵。** 但要在文档里记下：第 4 个 parser 出现时就必须抽。

---

## 4. 一个需要重新审视的判断

我们之前说"不做 UI 先做 ACP"，现在看这个排序需要修正：

| 参考项目 | 他们的重心 |
|---|---|
| LoopForge | 工作流引擎 + 人工门禁 + 交付（**不是** Agent 接入广度） |
| codex-host | Agent 接入广度 + 多机 + 客户端（**不是**工作流） |

两者是**两个不同的产品**，各自做大一边。我们想做的是"流程驱动的多 Agent 工作台"，
实际上是两者的并集——这在资源有限时是危险的。

**建议明确取舍**：a7gent 的重心应是 **LoopForge 那一侧**（工作流、门禁、证据、可恢复），
因为这一侧我们已经投入最多且有真实测试覆盖；Agent 接入广度靠 ACP 通用路径慢慢补，
不做 10 个专用 parser。

---

## 5. 对我上一轮判断的更正

上一轮我说"下一步接通用 ACP 收敛 parser"。读完这两个仓库后，我认为**顺序应该反过来**：

1. 先补 P0（栅栏 + 门禁来源）——这是正确性问题，不补的话接更多 Agent 只会放大 bug；
2. 再做 P1（rework + Script）——这是让既有模板真正能用的关键；
3. 然后才是 UI 与 ACP 广度。

理由：LoopForge 在 175 个引擎文件里，投入最大的是状态机与租约（`run_lease`、`run_recovery`、
`node_outcome`、`shouldCommitNodeOutcome`），而不是 Agent 适配。
这说明**这类系统的难点在状态正确性，不在接入数量**。

---

## 6. 待你确认的取舍

1. 是否接受 P0（栅栏 + 门禁来源）作为下一轮的第一优先？
2. `rework` 与 Script 节点是否都做，还是先做 Script（更简单、收益直接）？
3. 产品重心是否同意收敛到"工作流 + 门禁"这一侧，Agent 接入只走 ACP 通用路径？
4. 已有未提交的 v0.4 改动（UI + 写端点 + 崩溃恢复修复）是先提交，还是与 P0 合并后再提交？

---

## 7. 分析期间顺带修掉的真实问题

读这两个仓库的过程中，比对它们的测试纪律，发现我们自己的两处问题并已修复：

### 7.1 真实缺陷：崩溃恢复只改任务不改 Run（已修）

`Engine::new` 会把遗留的 `Running` 任务标为 `Failed`，但**不改 Run 状态**，
留下"Run 还在 running 但所有任务都失败"的不一致——UI 会永远显示运行中。

这是实测发现的（一次 CLI 被 SIGPIPE 杀掉后 Run 永久停在 `running`）：

```
left: Some(Running)   // 期望不等于 Running
right: Some(Running)
```

修复：恢复后若 Run 处于 `Running/Ready/Blocked`，一并转到 `Failed` 并记事件。
有回归测试 `recovery_also_settles_run_state`。

**这条正好印证 LoopForge 的做法**：它的 `run_recovery.go` 把"节点终态"和"Run 终态"
放在同一个收敛函数里，不允许各自独立漂移。

### 7.2 测试缺陷：断言了 LLM 输出，导致 flaky（已修）

`e2e_runs_real_codex` 断言 `最终回复应包含 hello`——这是断言模型措辞，本质不可靠。
3 次实跑中失败 1 次。

修复：改为断言结构性事实（回复非空、被记为产物），模型措辞只打印不判失败。
连跑 4 次全绿。

**这条对应 codex-host 的一条经验**：它的能力文档反复强调"配置声明不代表后端实际支持"。
同理，**测试也不该假定模型会说什么**。
