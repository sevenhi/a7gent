# PLAN-v1 评审记录

> 评审方：Designer（方案合理性）、Reviewer（漏洞与风险），均只读。
> 说明：本机 `claude` provider 不可用（正在修复），评审降级到 `codex` 执行。
> 这是**降级**，不是原计划的 Designer/Reviewer profile；后续 claude 修好后应复审一次。

---

## 一、被证伪的方案内容（必须改）

### F1. "状态与事件同事务"不是全局不变式 —— 我写错了

方案第二章把这条列为三条不可让渡不变式之一。**Reviewer 用代码证伪（证据 3）**：

```
src/store.rs:275    set_task_state_raw —— 裸 UPDATE，无事务、无事件
src/engine.rs:90    生产路径：崩溃恢复把任务标 Failed，走裸写，不写事件
src/engine.rs:869   生产路径：重试把任务回 Pending，走裸写，不写事件
```

现有测试 `every_state_change_has_a_matching_event` 只断言"事件数 ≥ 任务数"，
**发现不了这个问题**——这是我自己写的弱断言。

**修正**：不变式改为"经 `transition_*_atomic` 的迁移才有事件保证"；
并把 `set_task_state_raw` 在生产路径上的两处调用改成原子版本。
这条从"不变式"降级为"待修复缺口"，编号 G8。

### F2. P0-1 的"成功可跨 attempt"是错误设计 —— 两位评审一致否决

我在方案里写"成功允许跨 attempt，理由是 LoopForge 说
'a live agent that passed gates is not dropped for an attempt mismatch'"。

**两位评审都判定这是误用**：

- Designer（证据 2）：`approve` 已允许 `AwaitingInput → Succeeded`，
  旧 attempt 的成功同样能推翻 rework、人工等待或新执行结果。
- Reviewer（证据 2）：旧 attempt 的产物/评审**先追加到历史证据**，再对合并后的
  全量证据过门禁；过期成功仍可把新一轮标成 `Succeeded`。

**我误读的地方**：LoopForge 那句话的前提是"租约仍归我、节点仍是 running"，
它防的是"重试计数变了但这次执行本身仍然有效"。而我们的 `attempt` 是**唯一执行代标识**，
语义不同。直接照搬结论而不看前提，是我的错误。

**修正**：`(run_id, task_id, generation, attempt)` **全匹配**才允许提交，
成功不允许跨 attempt。

### F3. 栅栏只护状态、不护证据 —— 两人都指出，这是漏项

- 现在 `engine.rs:388` 先把结果**合并进证据**，再求门禁、再改状态。
- 迟到结果即使状态被拒，**证据已经污染**；活动事件也会串到新一轮。

**修正**：栅栏必须覆盖"证据 + 状态 + 门禁判定 + 事件"，且在同一事务内。
`attempt` 改为**派发时分配**（而非失败后递增），作为执行令牌随结果返回。

### F4. G2 只加"来源"不够，要加"归属"

Designer（证据 2）：门禁跨 attempt 取历史记录，人工批准也永久保留；
旧成功可让重做后的任务通过。

**修正**：`CheckResult` / `Artifact` / `Review` / `human_approved` **全部绑定 attempt**；
返工时按 attempt 隔离，不再读旧代的证据。

### F5. G2 的 EngineOnly 当前无生产链路 —— 端到端根本跑不通

两人都独立指出（证据 2）：

```
src/runtime/codex_exec.rs:152  check_id = 完整命令文本
src/workflow.rs:54             模板期望 check_id = "tests" / "repro"
```

两者**永远匹配不上**。所以"只改来源标签"不可能让端到端通过。

**修正**：`{check_id, phase, command}` 作为 Core 侧门禁执行规范，
由统一命令运行器执行并落证；Agent parser 不再承担验证职责。

### F6. P0-3 的租约设计不成立

- Reviewer（证据 2）：只在同步 `step` 入口续租，覆盖不了长任务。
- 两人都指出：`Engine::new` **无条件**把所有 `Running` 标失败（`src/engine.rs:82`），
  而每次 HTTP 写操作都会 new 一个 Engine（`src/server.rs:268`）——
  **健康任务会被误杀**，且与"过期接管"直接冲突。

**修正**：租约改为 ①原子 CAS 获取 ②独立心跳线程续租 ③先拿到租约再恢复过期 Running
④所有写路径校验 owner/generation。

**并且新增一条独立缺陷（G9）**：`Engine::new` 的恢复逻辑本身不安全，需要先修，
否则 P0-3 无法落地。

### F7. rework 的两个致命细节

- 终态冻结（`src/domain.rs:95`）禁止 `Succeeded → Pending`，方案只说"增加合法迁移"，
  没定义**级联事务、失败回滚、幂等**——可能重置一半永久卡死。
- **正在运行的下游没有失效机制**：`step_parallel` 会整批等所有线程结束（`src/engine.rs:188`），
  同 generation 的迟到成功仍被接受。

**修正**：
1. `reject_to` 必须是**祖先**（`plan.validate` 目前只查 DAG，需加约束）；
2. 级联重置放在**单事务**内，幂等；
3. Executor 需要**取消/失效协议**（现在没有，`src/executor.rs:147`）；
4. 每次重置也递增代际标识。

### F8. Script 与模板门禁不匹配

`feature` 的验证任务只有 `ArtifactRequired`（`src/workflow.rs:116`），
而 Script 方案只承诺产 `CheckResult`；`bug-fix` 又要求 verification 产物。

**修正**：定义退出码→检查的映射、必需日志产物、结构化 outputs 的生成规则。
另：Designer 指出"在 workspace 内执行"**不构成沙箱**，要明确这是权限边界还是仅默认 cwd。

### F9. 暂停+追加指令需要重设计控制面

两人一致（证据 2）：`execute_task` 同步返回（`src/executor.rs:169`），
stdin 写完即关闭（`src/runtime/codex_exec.rs:231`），并行 step 收齐所有结果才返回。

**修正**：引入运行器 event loop，分离"调度"与"任务完成事件"；
**先只做 Pausing（停止派发），mailbox/steering 单独立项**，不与暂停捆绑。

---

## 二、非阻塞但应采纳的改进

| # | 发现 | 采纳方式 |
|---|---|---|
| N1 | `AgentReview` 只匹配角色字符串，**证明不了"独立审查"**（`src/gate.rs:94`） | 记录 reviewer 的执行身份 + 被审 attempt，新增 G10 |
| N2 | P2-1 套用了不存在的"对话轮次"模型；当前上游只有直接依赖的产物 | 改为"目标锚点 / 依赖优先级 / 必需产物 / 省略索引"四段 |
| N3 | 迁移步骤不可执行：只有 schema 版本校验，没有 `ALTER TABLE` 流程（`src/store.rs:130`） | P0 增加"版本迁移 + 升级测试"前置步骤 |
| N4 | 文档治理自相矛盾：正文说 `PLAN-v1.md` 是唯一总纲，第八章又要求改名为 `PLAN.md` | 统一为 `docs/PLAN.md`，草案期用 `PLAN-v1.md` 并在结论时改名 |
| N5 | M1 的探针直接裸写 Store，修完栅栏仍可能只验证旁路 | 改为驱动真实入口（`step_with_sink` / `step_parallel` / `approve`） |
| N6 | Script 同时引入 Shell+Python+沙箱+超时+输出，工作量被低估 | 先只做 Shell，Python 后移 |
| N7 | `MAX(sequence)+1` 在多连接下无原子保护（`src/store.rs:417`） | 随 P0-3 一起做事务化序列 |

---

## 三、被两位评审确认成立的方案内容

Reviewer 实际核对了方案对现状的断言，全部成立（证据 4）：

| 断言 | 结论 |
|---|---|
| `AgentEvidence` 不含 `human_approved` | ✅ `src/domain.rs:224` |
| 成功入口都先 `gate::evaluate` | ✅ 三处：`src/engine.rs:290` / `:418` / `:659` |
| 测试数量 | ✅ 静态 130 个；实跑 **129 passed + 1 ignored** |
| `cargo clippy --all-targets` | ✅ 通过 |
| P0-1 缺陷真实存在 | ✅ 原探针实跑确认 `Succeeded → Failed` |

Designer 也确认：**"站到工作流/门禁一侧"的定位成立**，P0→P3 的大方向合理。

---

## 四、对方案的第二轮修订要点

基于以上，v2 修订如下（不改代码，只改文档）：

1. **不变式从 3 条改为 2 条**，把"状态与事件同事务"降级为 G8 待修复项。
2. **P0-1 重写**：取消"成功跨 attempt"；引入派发时分配的 `execution_id`；
   栅栏覆盖证据+状态+事件+门禁判定，单事务。
3. **G2 扩为"证据归属"**：所有证据绑定 attempt，返工按代隔离。
4. **P0 增加两个前置项**：
   - 修复 `Engine::new` 恢复逻辑（G9）
   - schema 版本迁移流程（N3）
5. **P0-3 租约重写**：CAS 获取 + 独立心跳 + 先持租约再恢复。
6. **P1-2 rework 重写**：祖先约束 + 单事务级联 + Executor 取消协议 + 代际递增。
7. **P1-1 Script 收窄**：先只做 Shell，明确门禁映射与"不是沙箱"。
8. **P2-2 拆开**：Pausing 单独交付；mailbox/steering 单独立项。
9. **新增 G10**：评审独立性（reviewer 身份 + 被审 attempt）。
10. **M1 探针改为真实入口**。

---

## 五、第二轮复审（v2）

Reviewer 实跑基线：**129 passed / 1 ignored**（证据 4）。

### 逐项判定

| 项 | 判定 | 依据 |
|---|---|---|
| A / F1 不变式降级 | **部分修** | 已降为 G8、设 M4，但 P0-1 先改裸写、M4 排在 M1 后 → **顺序矛盾** |
| B / F2 成功跨 attempt | **已修** | 全匹配校验，无豁免残留 |
| C / F3 栅栏护证据 | **已修** | 证据/状态/事件/门禁判定纳入同一提交路径 |
| D / F4 证据归属 | **部分修** | 四类均声明绑定，但 `human_approved: bool` **如何携带 attempt 未定义** |
| E / F5 CheckSpec | **部分修** | 稳定 id 闭合，但 `repro` 的 Before/After 两次执行未定义；**且会打破现有测试**，方案没列迁移 |
| F / F6 租约 | **部分修** | CAS/心跳/顺序齐全，但"自己且已过期"条件与 HTTP 写操作争抢租约未解决 |
| G / F7 rework | **部分修** | 只重置祖先路径会**遗漏已运行/成功的旁支下游**；`AwaitingReason` 放行后如何绕过未通过的门禁未定义 |
| H / F9 暂停拆分 | **已修** | 2a/2b 拆分合理，工作量不再低估 |
| I / N3 迁移 | **已修** | 目录+顺序执行+升级测试足够启动 |
| J / N5 真实入口 | **部分修** | M1 明示了，但"如何真实制造迟到提交"与 `approve` 的测法未给 |

### 第二轮阻塞项（3 条）

1. **里程碑排序矛盾**（M0 依赖 M3 的租约，M1 依赖 M4 的 G8）——依赖倒置。
2. **rework 范围与人工放行语义**仍可产生错误成功。
3. **现有测试的具体迁移未纳入验收**——方案只说"不回归"。

### 第二轮最有价值的一条

> "最易踩坑：租约与 `Engine::new` 生命周期。HTTP 操作与执行引擎**争抢同一互斥租约**，
> 心跳线程还需跨 `&mut Store` 安全续租，容易导致控制端全 409 或后台误恢复。"

这条指出了一个我们都没正面处理的架构问题：**控制面与执行面共用一把锁**。
`server.rs:268` 每次写操作都构造 Engine，而 Engine 需要租约——
这意味着"点一下暂停"要和"正在跑的任务"抢锁。

**这不是实现细节，是分层问题**：控制操作（pause/cancel/approve）本不该需要执行租约，
它们应该走一条"控制命令"通道，由持有租约的执行者消费。

我已在 v2 里记录此问题，但**没有给出设计**——这需要第三轮讨论。

## 六、评审质量评价

两份报告都做到了 brief 要求：

- 全部给到 `file:line`；
- 明确指出我的设计错误（F2、F3、F4、F6 都是两人独立发现）；
- Reviewer 主动实跑了测试与探针（`129 passed / 1 ignored`），并**核对我对现状的断言**，
  抓出 F1 这条我自己写错的"不变式"；
- 没有停留在"建议多加测试"，而是指出**哪个场景没测会漏掉什么**。

**结论：第一轮评审有效，方案已修订为 v2。**

## 七、v2 修订清单

| 评审项 | v2 的处理 | 位置 |
|---|---|---|
| F1 | 不变式从 3 条降为 2 条；新增 G8；并入 M0 | §2.2、§2.3、§10 |
| F2 | 取消"成功跨 attempt"；引入 `ExecutionId` 全匹配 | §P0-1 |
| F3 | `commit_execution` 单事务覆盖证据+状态+事件 | §P0-1 |
| F4 | 三类证据加 `attempt`；`human_approved` 改为 `HumanApproval` 结构体 | §P0-1 |
| F5 | 引入 `CheckSpec`，`check_id` 变稳定标识；引擎统一跑验证 | §P0-2 |
| F6 | CAS 获取 + 独立心跳 + 先持租约再恢复 | §P0-3 |
| F7 | 祖先约束 + 单事务级联 + `cancel_task` 协议 + 代际递增 | §P1-2 |
| F8 | Script 只做 Shell；明确"不是沙箱"；定义门禁映射 | §P1-1 |
| F9 | 拆成 P2-2a（Pausing）/ P2-2b（控制面改造） | §P2-2 |
| N1/G10 | 新增缺口与独立里程碑 M7 | §2.3、§10 |
| N2 | 上下文四段式改为贴合真实模型 | §P2-1 |
| N3 | 迁移流程列为 M0 的一部分 | §P0-0(b) |
| N4 | 统一文档命名规则 | §8 |
| N5 | M1 验收要求驱动真实入口 | §10 |
| N6 | Script 收窄为 Shell，Python 后移到 P3 | §P1-1 |
| N7 | `MAX(sequence)+1` 纳入 P0-3 事务化 | §P0-3 |

## 七点五、Designer 复审（未完成，但暴露了关键矛盾）

Designer 在探索阶段发现了 v2 的**结构性矛盾**，但未能产出最终报告（卡在反复跑测试，
已归档）。它指出的问题我已独立验证：

### 关键矛盾：`step_parallel` 的 rework 取消时序不成立

**Designer 的判断（证据 2）**：rework 判定发生在 `attempt_or_fail`，
而 `attempt_or_fail` 只在**结果回收阶段**被调用；但 `step_parallel` 的
**结果回收在全部线程 join 之后**：

```rust
// src/engine.rs:207   spawn 所有任务
for (id, task, upstream) in jobs { ... spawn ... }
drop(tx);
// src/engine.rs:240+  然后才回收
for (id, payload) in rx { ... }
```

**推论（我已核对代码，证据 3）**：等领域到 rework 判定时，
"正在跑的下游"已经全部跑完——**没有可取消的对象**。
所以 v2 写的"由 `step_parallel` 在 rework 时调用 `cancel_task`"**在现有时序下无法实现**。

**这不是加个 `cancel_task` 方法能解决的**，需要把结果回收改为**流式**：
一边收结果一边判定，才能对未完成的任务发起取消。这与 P2-2b 的"控制面改造"
是同一件事——两者应合并设计。

### 其他已核对成立的发现

| 发现 | 核对结果 |
|---|---|
| `CheckSpec` 改造会**编译失败**现有测试（显式构造 `CheckResult` 缺字段） | ✅ 成立，迁移清单已列 |
| `Engine::new` 在测试中有 41 处调用，租约生命周期未定义 | ✅ 已确认：生产 2 处（`main.rs:253`、`server.rs:268`），测试 41 处 |
| `gate::evaluate` 未纳入提交事务 | ✅ 成立：v2 说"前置门禁判定纳入"，但 `gate::evaluate` 仍在事务外调用 |
| `repro` 的 Before/After 与 attempt 模型未对齐 | ✅ 成立，v2 未定义 |
| 无人值守 E2E 会打印 SKIP 后通过 | ✅ 成立（`codex_exec.rs:417`），作为验收会假绿 |

## 七点六、第二轮判定项的补齐记录

第二轮 Reviewer 逐项判定的结果与实际处理：

| 项 | 第二轮判定 | v3 的实际处理 | 位置 |
|---|---|---|---|
| A / F1 | 部分修 | 里程碑重排三次，G8 并入 M0，不再倒置 | §10 |
| B / F2 | 已修 | 无残留 | §P0-1 |
| C / F3 | 已修 | — | §P0-1 |
| D / F4 | 部分修 | 补 `HumanApproval{attempt, at, by, reason}`，只认当代 | §P0-1 |
| E / F5 | 部分修 | 补 `ReproductionLink`（Before/After 跨代引用的显式例外） | §P0-2 |
| F / F6 | 部分修 | 新增 P0-4 控制面分离；租约降级到 M5 | §P0-4、§10 |
| G / F7 | 部分修 | 改为"全后代重置"（含旁支下游） | §P1-2 |
| H / F9 | 已修 | — | §P2-2 |
| I / N3 | 已修 | — | §P0-0 |
| J / N5 | 部分修 | 补 `GateControlledExecutor`，给出制造迟到提交的具体时序 | §P0-1 |
| K 里程碑 | — | 重排三次，M0–M11 | §10 |
| L 最易踩坑 | — | 已作为 P0-4 独立设计 | §P0-4 |

**结论：第二轮的全部 10 项判定 + 2 个新增问题，v3 已逐项处理。**

## 八、第三轮待解决

**尚未解决、需要继续讨论的**：

1. **控制面与执行面的锁分离**（第二轮 Reviewer 指出的最易踩坑项）。
   需要设计"控制命令通道"，让 pause/cancel/approve 不需要执行租约。
2. **rework 的旁支下游处理**：只重置祖先路径会遗漏"已成功但依赖上游产物"的旁支。
3. **`repro` 的 Before/After 两次执行**如何与 `attempt` 模型对齐
   （同一次执行内两个 phase，还是两次执行？）。
4. **对现有测试的影响面**：`CheckSpec` 改造会让一批构造 `CheckResult` 的测试编译失败，
   迁移清单已列，但需要在 M2 实际执行时逐项确认。
5. **`step_parallel` 的结果回收必须改为流式**（Designer 发现）：
   否则 rework 的取消协议没有实现基础，P2-2b 也无法落地。
   这三件事（流式回收 / cancel_task / mailbox）应作为**同一个控制面改造**统一设计。
6. **租约的所有权模型**：`Engine::new` 每次调用都要租约，但 HTTP 每次写操作都 new 一个 Engine。
   需要明确"控制命令"与"执行"是否共用租约——目前方案默认共用，会导致
   控制端在任务运行期间全部 409。
7. **E2E 测试的 SKIP 不等于通过**：`codex_exec.rs:417` 在依赖缺失时打印 SKIP 就返回成功。
   作为验收标准，需要改成"环境不可用即 fail"或显式标记"未验证"。
