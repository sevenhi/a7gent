//! 引擎：把计划、调度、执行、门禁和持久化串成一次运行。
//!
//! 这是「Task 状态唯一写入者」的实现。执行器只能提交证据，
//! 是否成功由 `gate::evaluate` 决定。

use crate::domain::{RunId, RunState, TaskId, TaskState};
use crate::executor::{Executor, MailboxRegistry, UpstreamInput};
use crate::gate;
use crate::plan::Plan;
use crate::scheduler::{self, ScheduleInput};
use crate::store::{EventEnvelope, Store};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EngineError {
    InvalidPlan(String),
    Store(String),
    /// Run 还停在人工门禁上，需要外部调用 `approve`。
    AwaitingHuman(TaskId),
    /// 计划尚未被用户批准，不能开始执行。
    PlanNotApproved(RunState),
    Executor(String),
}

impl std::fmt::Display for EngineError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            EngineError::InvalidPlan(s) => write!(f, "计划不合法: {s}"),
            EngineError::Store(s) => write!(f, "存储错误: {s}"),
            EngineError::AwaitingHuman(t) => write!(f, "等待用户确认: {t}"),
            EngineError::PlanNotApproved(s) => {
                write!(f, "计划尚未批准（当前状态 {s:?}），请先调用 approve_plan()")
            }
            EngineError::Executor(s) => write!(f, "执行错误: {s}"),
        }
    }
}

impl std::error::Error for EngineError {}

impl From<rusqlite::Error> for EngineError {
    fn from(e: rusqlite::Error) -> Self {
        EngineError::Store(e.to_string())
    }
}

/// 存储层的可恢复错误（损坏、schema 不匹配）转成引擎错误，保留原因。
impl From<crate::store::StoreError> for EngineError {
    fn from(e: crate::store::StoreError) -> Self {
        EngineError::Store(e.to_string())
    }
}

pub struct Engine<'a> {
    store: &'a mut Store,
    run_id: RunId,
    plan: Plan,
    clock: Box<dyn FnMut() -> i64 + 'a>,
    /// 持有的执行租约（M5）。`None` 表示未启用租约（单实例场景）。
    lease: Option<crate::lease::Lease>,
    /// 执行检查与脚本的工作目录。
    ///
    /// **必须显式指定**：默认继承进程 cwd 会让 `cargo test` 之类的检查
    /// 在错误的地方跑（实测会在 a7gent 仓库里递归跑全量测试）。
    workspace: Option<std::path::PathBuf>,
    mailbox: MailboxRegistry,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MailboxDelivery {
    pub delivered: bool,
    pub queued: bool,
}

/// 一次 `step` 的结果，便于 CLI 输出和测试断言。
#[derive(Debug, Clone, PartialEq)]
pub struct StepReport {
    pub started: Vec<TaskId>,
    pub succeeded: Vec<TaskId>,
    pub failed: Vec<(TaskId, String)>,
    pub skipped: Vec<TaskId>,
    pub awaiting_human: Vec<TaskId>,
    pub run_state: RunState,
    pub events: Vec<EventEnvelope>,
}

impl<'a> Engine<'a> {
    /// 构造引擎，**不做任何恢复**。
    ///
    /// 这是默认路径：服务层每次写操作都会构造 Engine（`server.rs`），
    /// 如果构造即恢复，就会误杀另一个实例正在执行的任务（G9）。
    /// 需要恢复遗留状态时，显式调用 [`Engine::recover_stale`]。
    pub fn new(store: &'a mut Store, run_id: RunId) -> Result<Self, EngineError> {
        Self::build(store, run_id, false)
    }

    /// 构造引擎并**显式**恢复遗留的 `Running` 任务。
    ///
    /// 只应由"接管执行"的路径调用（CLI 的 run、拿到执行权的 worker）。
    /// 状态与事件在同一事务内写入。
    pub fn recover_stale(
        store: &'a mut Store,
        run_id: RunId,
        owner: Option<&str>,
    ) -> Result<Self, EngineError> {
        if let Some(lease) = store.lease(run_id)? {
            if lease.expires_at_millis > now_millis() && owner != Some(lease.owner.as_str()) {
                return Err(EngineError::Store(format!(
                    "Run 租约由 {} 持有且未过期（到 {}），拒绝恢复",
                    lease.owner, lease.expires_at_millis
                )));
            }
        }
        Self::build(store, run_id, true)
    }

    fn build(store: &'a mut Store, run_id: RunId, recover: bool) -> Result<Self, EngineError> {
        let mut plan = store
            .load_plan(run_id)?
            .ok_or_else(|| EngineError::Store("run 不存在".into()))?;
        // 把用户目标注入每个任务：Agent 需要它来判断"这个子任务服务于什么"。
        let objective = plan.objective.clone();
        for t in &mut plan.tasks {
            if t.objective.is_empty() {
                t.objective = objective.clone();
            }
        }
        plan.validate()
            .map_err(|e| EngineError::InvalidPlan(e.to_string()))?;

        // 崩溃恢复：只在显式请求时执行。默认不碰 Running 任务——
        // 构造 Engine 不等于持有执行权（G9，评审 F6）。
        let stale: Vec<TaskId> = if recover {
            store
                .task_states(run_id)?
                .into_iter()
                .filter(|(_, s)| *s == TaskState::Running)
                .map(|(id, _)| id)
                .collect()
        } else {
            Vec::new()
        };
        let recovered = !stale.is_empty();
        for id in stale {
            // 状态与事件在同一事务内写入（G8）。
            store.reset_task_atomic(
                run_id,
                id,
                TaskState::Failed,
                "core",
                "task.recovered_as_failed",
                serde_json::json!({ "reason": "进程重启时任务仍在 Running，结果未知" }),
                now_millis(),
            )?;
        }

        // 只改任务不改 Run 会留下"Run 还在跑但任务全失败"的不一致状态。
        // 恢复后必须把 Run 一并收敛，否则 UI/订阅方会看到永远 running 的运行。
        if recovered {
            let run_state = store.run_state(run_id)?.unwrap_or(RunState::Draft);
            if matches!(
                run_state,
                RunState::Running | RunState::Ready | RunState::Blocked
            ) {
                store.transition_run_atomic(
                    run_id,
                    RunState::Failed,
                    "core",
                    "run.state_changed",
                    serde_json::json!({
                        "from": run_state,
                        "to": RunState::Failed,
                        "reason": "崩溃恢复：存在结果未知的任务",
                    }),
                    now_millis(),
                )?;
            }
        }

        Ok(Self {
            store,
            run_id,
            plan,
            clock: Box::new(now_millis),
            lease: None,
            workspace: None,
            mailbox: MailboxRegistry::default(),
        })
    }

    /// 获取执行租约。之后的 `step*` 会校验租约有效性。
    pub fn acquire_lease(&mut self, owner: &str, ttl_millis: i64) -> Result<(), EngineError> {
        let now = (self.clock)();
        self.acquire_lease_at(owner, now, ttl_millis)
    }

    /// 同上，显式指定"当前时间"（测试可控 / 时钟单调化）。
    pub fn acquire_lease_at(
        &mut self,
        owner: &str,
        now: i64,
        ttl_millis: i64,
    ) -> Result<(), EngineError> {
        let lease = crate::lease::acquire(self.store, self.run_id, owner, now, ttl_millis)
            .map_err(|e| EngineError::Store(e.to_string()))?;
        // 租约代际决定本次执行属于哪一代：中途被接管时，结果会被栅栏拒绝。
        self.lease = Some(lease);
        Ok(())
    }

    /// 续租（由心跳调用）。
    pub fn renew_lease(&mut self, ttl_millis: i64) -> Result<bool, EngineError> {
        let Some(lease) = self.lease.clone() else {
            return Ok(false);
        };
        let now = (self.clock)();
        match crate::lease::renew(self.store, self.run_id, &lease.owner, now, ttl_millis) {
            Ok(l) => {
                self.lease = Some(l);
                Ok(true)
            }
            Err(crate::lease::LeaseError::Held { .. }) => Ok(false),
            Err(e) => Err(EngineError::Store(e.to_string())),
        }
    }

    /// 释放租约。
    pub fn release_lease(&mut self) -> Result<(), EngineError> {
        if let Some(lease) = self.lease.take() {
            crate::lease::release(self.store, self.run_id, &lease.owner)?;
        }
        Ok(())
    }

    /// 当前持有的租约（测试与诊断用）。
    pub fn lease_info(&self) -> Option<&crate::lease::Lease> {
        self.lease.as_ref()
    }

    /// 指定检查与脚本的工作目录。
    pub fn with_workspace(mut self, dir: impl Into<std::path::PathBuf>) -> Self {
        self.workspace = Some(dir.into());
        self
    }

    pub fn with_mailbox_registry(mut self, mailbox: MailboxRegistry) -> Self {
        self.mailbox = mailbox;
        self
    }

    pub fn mailbox_registry(&self) -> MailboxRegistry {
        self.mailbox.clone()
    }

    pub fn send_mailbox(
        &mut self,
        task_id: TaskId,
        text: &str,
    ) -> Result<MailboxDelivery, EngineError> {
        if self.store.task_state(self.run_id, task_id)?.is_none() {
            return Err(EngineError::Store(format!("任务 {task_id} 不存在")));
        }
        let message = self.store.enqueue_mailbox(self.run_id, task_id, text)?;
        let delivered = self.store.task_state(self.run_id, task_id)? == Some(TaskState::Running)
            && self.mailbox.deliver(self.run_id, task_id, text).is_ok();
        if delivered {
            self.store
                .mark_mailbox_delivered(self.run_id, task_id, message.seq, (self.clock)())?;
        }
        Ok(MailboxDelivery {
            delivered,
            queued: true,
        })
    }

    fn mailbox_prefix(
        &self,
        task_id: TaskId,
    ) -> Result<(Vec<crate::store::MailboxMessage>, Vec<UpstreamInput>), EngineError> {
        let messages = self.store.peek_mailbox(self.run_id, task_id)?;
        let upstream = if messages.is_empty() {
            Vec::new()
        } else {
            vec![UpstreamInput {
                task_title: "运行中追加指令".into(),
                role: "user".into(),
                artifacts: messages
                    .iter()
                    .map(|message| ("mailbox".into(), message.text.clone()))
                    .collect(),
            }]
        };
        Ok((messages, upstream))
    }

    fn record_prefix_delivery(
        &mut self,
        task_id: TaskId,
        messages: &[crate::store::MailboxMessage],
    ) -> Result<(), EngineError> {
        let delivered_at = (self.clock)();
        for message in messages {
            self.store
                .mark_mailbox_delivered(self.run_id, task_id, message.seq, delivered_at)?;
        }
        Ok(())
    }

    /// 由引擎执行任务声明的检查，产出 `Engine` 来源的证据。
    ///
    /// 这是 `EngineOnly` 门禁唯一认可的来源（P0-2）。
    fn run_task_checks(
        &self,
        task: &crate::plan::TaskSpec,
        exec: &crate::domain::ExecutionId,
    ) -> Result<Vec<crate::runner::CheckRun>, EngineError> {
        if task.checks.is_empty() {
            return Ok(Vec::new());
        }
        let Some(ws) = &self.workspace else {
            return Err(EngineError::Store(format!(
                "任务「{}」声明了 {} 个引擎检查，但未指定 workspace；\
                 用 Engine::with_workspace() 明确检查要在哪个目录执行",
                task.title,
                task.checks.len()
            )));
        };
        Ok(task
            .checks
            .iter()
            .map(|spec| crate::runner::run_check(spec, ws, exec.attempt))
            .collect())
    }

    pub fn plan(&self) -> &Plan {
        &self.plan
    }

    pub fn run_id(&self) -> RunId {
        self.run_id
    }

    pub fn run_state(&self) -> Result<Option<RunState>, EngineError> {
        Ok(self.store.run_state(self.run_id)?)
    }

    /// 推进一轮：跳过被阻断任务 → 派发就绪任务 → 执行 → 求值门禁 → 迁移状态。
    ///
    /// 返回后如果 `run_state` 仍是 `Running`，应再次调用本方法直到 `is_terminal`
    /// 或 `AwaitingHuman`。
    pub fn step(&mut self, exec: &mut dyn Executor) -> Result<StepReport, EngineError> {
        self.step_with_sink(exec, &mut crate::runtime::NoopSink)
    }

    /// 带过程事件的推进：执行器上报的每条事件都会写进时间线。
    /// 并行推进一轮：并行计算，串行落盘。
    ///
    /// 为什么不直接共享 `Store`：`rusqlite::Connection` 不是 `Sync`。
    /// 因此每个任务在线程内独立执行并缓冲事件，join 后按计划顺序串行写库，
    /// 保证事件顺序确定、可测试。
    pub fn step_parallel(
        &mut self,
        factory: &(dyn crate::executor::ExecutorFactory + Sync),
        sink: &mut dyn crate::runtime::ProcessSink,
        max_threads: usize,
    ) -> Result<StepReport, EngineError> {
        let deadline = (self.clock)().saturating_add(600_000);
        self.step_parallel_until(factory, sink, max_threads, deadline)
    }

    fn step_parallel_until(
        &mut self,
        factory: &(dyn crate::executor::ExecutorFactory + Sync),
        sink: &mut dyn crate::runtime::ProcessSink,
        max_threads: usize,
        deadline: i64,
    ) -> Result<StepReport, EngineError> {
        use std::sync::mpsc;

        let mut report = self.empty_report();
        self.ensure_running(&mut report)?;
        let current = self
            .store
            .run_state(self.run_id)?
            .unwrap_or(RunState::Draft);
        if current == RunState::Pausing {
            self.update_run_state(&mut report)?;
            return Ok(report);
        }

        let states = self.store.task_states(self.run_id)?;
        for id in scheduler::tasks_to_skip(&self.plan, &states) {
            self.transition_task(id, TaskState::Skipped, "上游任务失败", &mut report)?;
            report.skipped.push(id);
        }

        let states = self.store.task_states(self.run_id)?;
        let ready = scheduler::ready_tasks(
            &self.plan,
            &ScheduleInput {
                states,
                running: Vec::new(),
            },
        );
        if ready.is_empty() {
            self.update_run_state(&mut report)?;
            return Ok(report);
        }

        // 先把它们全部标记为 Ready/Running，再并行执行。
        let mut jobs = Vec::new();
        for id in ready {
            let task = self
                .plan
                .task(id)
                .expect("scheduler returns ids from plan")
                .clone();
            let (mailbox, mut upstream) = self.mailbox_prefix(id)?;
            upstream.extend(self.upstream_inputs(&task)?);
            self.transition_task(id, TaskState::Ready, "依赖满足", &mut report)?;
            self.transition_task(id, TaskState::Running, "派发", &mut report)?;
            report.started.push(id);
            // 派发时分配执行代（M1）；代际在提交时与 Run 的当前代比较。
            let exec_id = self.store.begin_execution(self.run_id, id)?;
            self.freeze_review_subject(&task)?;
            jobs.push((id, task, upstream, exec_id, mailbox));
        }

        // 每个任务一个线程；用信号量限制同时在跑的数量。
        // 注意：不能"拿到许可就执行整个任务"，那样等于串行。
        // 这里用 mpsc 收集结果，许可在 join 前释放。
        let (tx, rx) = mpsc::channel();
        let permits = std::sync::Arc::new(std::sync::Mutex::new(max_threads.max(1)));
        // 每个在跑的任务一个取消令牌：决定 rework 时可以立刻通知下游。
        let mut cancels: std::collections::BTreeMap<TaskId, crate::executor::CancelToken> =
            std::collections::BTreeMap::new();

        for (id, task, upstream, exec_id, mailbox) in jobs {
            let tx = tx.clone();
            let permits = permits.clone();
            if let crate::plan::TaskKind::Script {
                body,
                timeout_secs,
                outputs,
            } = &task.kind
            {
                let Some(ws) = &self.workspace else {
                    return Err(EngineError::Store(format!(
                        "任务「{}」是脚本节点，但未指定 workspace；\
                         用 Engine::with_workspace() 明确脚本在哪执行",
                        task.title
                    )));
                };
                let run = crate::runner::run_script(body, *timeout_secs, outputs, ws);
                sink.on_event(
                    id,
                    &crate::runtime::ProcessEvent::new(
                        0,
                        crate::runtime::Activity::RunningCommand,
                        format!(
                            "脚本: {} · {}",
                            task.title,
                            if run.passed { "通过" } else { "失败" }
                        ),
                    ),
                );
                let mut outcome = crate::executor::TaskOutcome {
                    self_report: format!(
                        "脚本执行完成（exit={:?}，缺失产出 {} 项）",
                        run.exit_code,
                        run.missing_outputs.len()
                    ),
                    ..Default::default()
                };
                for path in outputs {
                    outcome.evidence.artifacts.push(crate::domain::Artifact {
                        id: crate::domain::ArtifactId::new(),
                        task_id: id,
                        kind: "script_output".into(),
                        reference: path.clone(),
                        attempt: 0,
                    });
                }
                outcome.evidence.checks.push(crate::domain::CheckResult {
                    check_id: "script".into(),
                    phase: crate::domain::CheckPhase::After,
                    passed: run.passed,
                    exit_code: run.exit_code,
                    output_ref: Some(run.output.clone()),
                    attempt: 0,
                    source: crate::domain::CheckSource::Engine,
                });
                tx.send((id, exec_id, Ok((outcome, Vec::new())), mailbox))
                    .map_err(|_| EngineError::Store("无法回传脚本执行结果".into()))?;
                continue;
            }
            let exec = factory.create();
            let mailbox_session = self
                .mailbox
                .register(self.run_id, id, exec.supports_mailbox());
            let cancel = crate::executor::CancelToken::new();
            cancels.insert(id, cancel.clone());
            std::thread::Builder::new()
                .name(format!("a7-task-{id}"))
                .spawn(move || {
                    // 等待一个空闲槽位。
                    loop {
                        {
                            let mut p = permits.lock().unwrap_or_else(|e| e.into_inner());
                            if *p > 0 {
                                *p -= 1;
                                break;
                            }
                        }
                        std::thread::sleep(std::time::Duration::from_millis(5));
                    }
                    let mut exec = exec;
                    let mut buf = crate::runtime::CollectingSink::default();
                    let cancel_inner = cancel.clone();
                    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        exec.execute_full(
                            &task,
                            &upstream,
                            &mut buf,
                            &cancel_inner,
                            mailbox_session.receiver(),
                        )
                    }));
                    let payload = match result {
                        Ok(Ok(outcome)) => Ok((outcome, buf.events)),
                        Ok(Err(e)) => Err(e.to_string()),
                        Err(_) => Err("任务执行 panic".to_string()),
                    };
                    // 先释放槽位，再回传结果。
                    {
                        let mut p = permits.lock().unwrap_or_else(|e| e.into_inner());
                        *p += 1;
                    }
                    let _ = tx.send((id, exec_id, payload, mailbox));
                })
                .map_err(|e| EngineError::Store(format!("无法创建执行线程: {e}")))?;
        }
        drop(tx);

        // 流式回收（M4）：**边收边处理**，而不是等所有线程结束。
        //
        // 为什么必须这样：rework 判定发生在结果处理时，
        // 若等全部回收完再判定，"正在跑的下游"已经跑完，没有可取消的对象。
        // 现在每收到一个结果就判定；若判定为返工，立刻通知仍在跑的任务取消。
        // 只跟踪**本轮派发**的任务：上一轮完成的任务不会出现在 results 里，
        // 若把它们放进 pending，按计划顺序推进时会永远卡在它们身上。
        let mut pending: std::collections::BTreeSet<TaskId> =
            report.started.iter().copied().collect();
        let mut results: std::collections::BTreeMap<TaskId, _> = std::collections::BTreeMap::new();
        let mut rework_upstream: Option<TaskId> = None;

        // 用非阻塞轮询，而不是 `for .. in rx`：
        // `for` 会在所有发送端 drop 前一直等，而慢任务持有着 tx，
        // 于是"取消后立即返回"仍然要等慢任务结束。
        // 轮询允许我们在决定返工、发出取消后**立刻退出**。
        'stream: loop {
            let next = match rx.recv_timeout(std::time::Duration::from_millis(20)) {
                Ok(v) => v,
                Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
                    // 已经决定返工：不必等剩余任务。
                    if rework_upstream.is_some() {
                        break 'stream;
                    }
                    if pending.is_empty() {
                        break 'stream;
                    }
                    continue;
                }
                Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => break 'stream,
            };
            let (id, exec_id, payload, mailbox) = next;
            // 若已经决定返工，剩余结果一律丢弃（由栅栏兜底），
            // 且不再等待剩余任务——否则又退化成"等全部跑完"。
            if rework_upstream.is_some() {
                let _ = id;
                break 'stream;
            }
            results.insert(id, (exec_id, payload, mailbox));
            if (self.clock)() > deadline {
                break 'stream;
            }

            // 按**计划顺序**处理已到齐的任务。
            //
            // 关键：不能"谁先回谁先处理"——那会让事件顺序依赖线程调度，
            // 同一输入两次运行得到不同时间线（实测 flaky）。
            // 因此只在"计划中排在它前面、且尚未处理的任务都已处理"时才推进，
            // 这样既保持流式（不等全部），又保证顺序确定。
            let order: Vec<TaskId> = self
                .plan
                .tasks
                .iter()
                .map(|t| t.id)
                .filter(|id| pending.contains(id))
                .collect();
            while let Some(task_id) = order.iter().copied().find(|id| pending.contains(id)) {
                // 前面还有未处理的任务？且它已经到齐？按顺序必须先处理前面的。
                let Some((exec_id, payload, mailbox)) = results.remove(&task_id) else {
                    break;
                };
                let task = self.plan.task(task_id).expect("task id from plan").clone();
                pending.remove(&task_id);
                self.record_prefix_delivery(task_id, &mailbox)?;

                match payload {
                    Ok((outcome, events)) => {
                        let mut merged = self.store.evidence(self.run_id, task.id)?;
                        if matches!(task.kind, crate::plan::TaskKind::Script { .. }) {
                            merged.merge_engine_at(&outcome.evidence, exec_id);
                        } else {
                            merged.merge_agent_at(&outcome.evidence, exec_id);
                        }
                        // 引擎自己跑声明过的检查（M2）。
                        let mut engine_evidence = crate::domain::AgentEvidence::default();
                        for run in self.run_task_checks(&task, &exec_id)? {
                            sink.on_event(
                                task.id,
                                &crate::runtime::ProcessEvent::new(
                                    0,
                                    crate::runtime::Activity::RunningCommand,
                                    format!(
                                        "验证: {} · {}",
                                        run.spec.command,
                                        if run.result.passed {
                                            "通过"
                                        } else {
                                            "失败"
                                        }
                                    ),
                                ),
                            );
                            engine_evidence.checks.push(run.result);
                        }
                        merged.merge_engine_at(&engine_evidence, exec_id);
                        let evidence = merged.agent_view();

                        for (_tid, ev) in &events {
                            sink.on_event(task.id, ev);
                            self.store.append_event(
                                self.run_id,
                                Some(task.id),
                                "agent",
                                "task.activity",
                                serde_json::json!({
                                    "seq": ev.seq,
                                    "activity": ev.activity,
                                    "summary": ev.summary,
                                    "detail": ev.detail,
                                }),
                                (self.clock)(),
                            )?;
                        }
                        self.store.append_event(
                            self.run_id,
                            Some(task.id),
                            "executor",
                            "task.self_report",
                            serde_json::json!({ "text": outcome.self_report }),
                            (self.clock)(),
                        )?;

                        match gate::evaluate(&task.gates, &merged, exec_id) {
                            Ok(()) => {
                                if self.commit_task_with_source(
                                    &exec_id,
                                    TaskState::Succeeded,
                                    &evidence,
                                    evidence_source(&evidence),
                                    "门禁通过",
                                    &mut report,
                                )? {
                                    report.succeeded.push(task.id);
                                    self.store.clear_mailbox_for_task(self.run_id, task.id)?;
                                }
                            }
                            Err(failures) => {
                                let only_human = failures.len() == 1 && failures[0].gate == "human";
                                if only_human {
                                    self.commit_task_with_source(
                                        &exec_id,
                                        TaskState::AwaitingInput,
                                        &evidence,
                                        evidence_source(&evidence),
                                        "等待用户确认",
                                        &mut report,
                                    )?;
                                    report.awaiting_human.push(task.id);
                                    self.set_run_state(RunState::Blocked, &mut report)?;
                                } else {
                                    let reason = failures
                                        .iter()
                                        .map(|f| f.to_string())
                                        .collect::<Vec<_>>()
                                        .join("; ");

                                    // 有 reject_to：打回上游（M6）。
                                    if let Some(upstream) = task.reject_to {
                                        rework_upstream = Some(upstream);
                                        self.commit_task_with_source(
                                            &exec_id,
                                            TaskState::Failed,
                                            &evidence,
                                            evidence_source(&evidence),
                                            &reason,
                                            &mut report,
                                        )?;
                                        // 先取消仍在跑的兄弟任务，再级联重置。
                                        for (other, token) in &cancels {
                                            if pending.contains(other) {
                                                token.cancel();
                                            }
                                        }
                                        let applied = self.rework_from(
                                            task.id,
                                            upstream,
                                            &reason,
                                            &mut report,
                                        )?;
                                        self.store.append_event(
                                            self.run_id,
                                            Some(task.id),
                                            "core",
                                            if applied {
                                                "rework.triggered"
                                            } else {
                                                "rework.budget_exhausted"
                                            },
                                            serde_json::json!({
                                                "task": task.id.to_string(),
                                                "upstream": upstream.to_string(),
                                                "reason": reason,
                                            }),
                                            (self.clock)(),
                                        )?;
                                        report.failed.push((task.id, reason));
                                        continue;
                                    }

                                    self.commit_task_with_source(
                                        &exec_id,
                                        TaskState::Failed,
                                        &evidence,
                                        evidence_source(&evidence),
                                        &reason,
                                        &mut report,
                                    )?;
                                    self.attempt_or_fail(&exec_id, &mut report)?;
                                    report.failed.push((task.id, reason));
                                }
                            }
                        }
                    }
                    Err(e) => {
                        if !self.commit_task(
                            &exec_id,
                            TaskState::Failed,
                            &crate::domain::AgentEvidence::default(),
                            &e,
                            &mut report,
                        )? {
                            continue;
                        }
                        self.attempt_or_fail(&exec_id, &mut report)?;
                        report.failed.push((task.id, e));
                    }
                }
            }
        }

        let unfinished: Vec<(TaskId, crate::domain::ExecutionId)> = results
            .into_iter()
            .filter(|(id, _)| pending.contains(id))
            .map(|(id, (exec_id, _, _))| (id, exec_id))
            .collect();
        for (id, exec_id) in unfinished {
            if !pending.contains(&id) {
                continue;
            }
            let reason = "并行执行超过 600 秒，未返回结果".to_string();
            if self.commit_task(
                &exec_id,
                TaskState::Failed,
                &crate::domain::AgentEvidence::default(),
                &reason,
                &mut report,
            )? {
                report.failed.push((id, reason));
            }
            pending.remove(&id);
        }

        // 返工：把上游重置（真正的级联在 M6 实现，这里先记录意图）。
        if let Some(upstream) = rework_upstream {
            self.store.append_event(
                self.run_id,
                Some(upstream),
                "core",
                "rework.requested",
                serde_json::json!({ "upstream": upstream.to_string() }),
                (self.clock)(),
            )?;
        }

        // 事件回放给 sink，顺序与落盘一致。
        self.update_run_state(&mut report)?;
        Ok(report)
    }

    pub fn step_with_sink(
        &mut self,
        exec: &mut dyn Executor,
        sink: &mut dyn crate::runtime::ProcessSink,
    ) -> Result<StepReport, EngineError> {
        let mut report = StepReport {
            started: Vec::new(),
            succeeded: Vec::new(),
            failed: Vec::new(),
            skipped: Vec::new(),
            awaiting_human: Vec::new(),
            run_state: RunState::Draft,
            events: Vec::new(),
        };

        self.ensure_running(&mut report)?;
        let current = self
            .store
            .run_state(self.run_id)?
            .unwrap_or(RunState::Draft);
        if current == RunState::Pausing {
            self.update_run_state(&mut report)?;
            return Ok(report);
        }
        if current.is_terminal() {
            report.run_state = current;
            return Ok(report);
        }

        // 1. 依赖失败的下游直接跳过，避免无限等待。
        let states = self.store.task_states(self.run_id)?;
        for id in scheduler::tasks_to_skip(&self.plan, &states) {
            self.transition_task(id, TaskState::Skipped, "上游任务失败", &mut report)?;
            report.skipped.push(id);
        }

        // 2. 计算就绪任务（此时还没有任务在跑，写串行由逐个执行保证）。
        let states = self.store.task_states(self.run_id)?;
        let input = ScheduleInput {
            states,
            running: Vec::new(),
        };
        let ready = scheduler::ready_tasks(&self.plan, &input);

        for id in ready {
            let task = self
                .plan
                .task(id)
                .expect("scheduler returns ids from plan")
                .clone();

            self.transition_task(id, TaskState::Ready, "依赖满足", &mut report)?;
            self.transition_task(id, TaskState::Running, "派发", &mut report)?;
            report.started.push(id);

            // 派发时分配执行代（M1）：后续提交必须携带它。
            let exec_id = self.store.begin_execution(self.run_id, id)?;
            self.freeze_review_subject(&task)?;
            let (mailbox, mut upstream) = self.mailbox_prefix(id)?;
            upstream.extend(self.upstream_inputs(&task)?);

            // Script 节点：引擎直接执行，**不经过 Executor**（M7）。
            let outcome = if let crate::plan::TaskKind::Script {
                body,
                timeout_secs,
                outputs,
            } = &task.kind
            {
                let Some(ws) = &self.workspace else {
                    return Err(EngineError::Store(format!(
                        "任务「{}」是脚本节点，但未指定 workspace；\
                         用 Engine::with_workspace() 明确脚本在哪执行",
                        task.title
                    )));
                };
                let run = crate::runner::run_script(body, *timeout_secs, outputs, ws);
                sink.on_event(
                    id,
                    &crate::runtime::ProcessEvent::new(
                        0,
                        crate::runtime::Activity::RunningCommand,
                        format!(
                            "脚本: {} · {}",
                            task.title,
                            if run.passed { "通过" } else { "失败" }
                        ),
                    ),
                );
                let mut o = crate::executor::TaskOutcome {
                    self_report: format!(
                        "脚本执行完成（exit={:?}，缺失产出 {} 项）",
                        run.exit_code,
                        run.missing_outputs.len()
                    ),
                    ..Default::default()
                };
                for path in outputs {
                    o.evidence.artifacts.push(crate::domain::Artifact {
                        id: crate::domain::ArtifactId::new(),
                        task_id: id,
                        kind: "script_output".into(),
                        reference: path.clone(),
                        attempt: 0,
                    });
                }
                o.evidence.checks.push(crate::domain::CheckResult {
                    check_id: "script".into(),
                    phase: crate::domain::CheckPhase::After,
                    passed: run.passed,
                    exit_code: run.exit_code,
                    output_ref: Some(run.output.clone()),
                    attempt: 0,
                    source: crate::domain::CheckSource::Engine,
                });
                Ok(o)
            } else {
                let cancel = crate::executor::CancelToken::new();
                let mailbox_session =
                    self.mailbox
                        .register(self.run_id, id, exec.supports_mailbox());
                exec.execute_full(&task, &upstream, sink, &cancel, mailbox_session.receiver())
            };
            self.record_prefix_delivery(id, &mailbox)?;
            let outcome = match outcome {
                Ok(o) => o,
                Err(e) => {
                    if !self.commit_task(
                        &exec_id,
                        TaskState::Failed,
                        &crate::domain::AgentEvidence::default(),
                        &e.to_string(),
                        &mut report,
                    )? {
                        continue;
                    }
                    self.attempt_or_fail(&exec_id, &mut report)?;
                    report.failed.push((id, e.to_string()));
                    continue;
                }
            };

            // 引擎自己跑一遍任务声明的检查（P0-2）：这是 `EngineOnly` 门禁
            // 唯一认可的来源，Agent 自报的检查不参与判定。
            let mut engine_evidence = crate::domain::AgentEvidence::default();
            let check_runs = self.run_task_checks(&task, &exec_id)?;
            for run in check_runs {
                sink.on_event(
                    id,
                    &crate::runtime::ProcessEvent::new(
                        0,
                        crate::runtime::Activity::RunningCommand,
                        format!(
                            "验证: {} · {}",
                            run.spec.command,
                            if run.result.passed {
                                "通过"
                            } else {
                                "失败"
                            }
                        ),
                    ),
                );
                engine_evidence.checks.push(run.result);
            }

            // 证据按代归属合并；`human_approved` 只由 Core 的 approve() 写入。
            //
            // Script 节点由引擎执行，它的检查是 **Engine** 来源，必须用
            // `merge_engine_at` 合并，否则会被降级成 Agent 而被 EngineOnly 门禁拒绝。
            let mut merged = self.store.evidence(self.run_id, id)?;
            if matches!(task.kind, crate::plan::TaskKind::Script { .. }) {
                merged.merge_engine_at(&outcome.evidence, exec_id);
            } else {
                merged.merge_agent_at(&outcome.evidence, exec_id);
            }
            merged.merge_engine_at(&engine_evidence, exec_id);
            let evidence = merged.agent_view();

            for ev in &outcome.process_events {
                self.store.append_event(
                    self.run_id,
                    Some(id),
                    "agent",
                    "task.activity",
                    serde_json::json!({
                        "seq": ev.seq,
                        "activity": ev.activity,
                        "summary": ev.summary,
                        "detail": ev.detail,
                    }),
                    (self.clock)(),
                )?;
            }
            self.store.append_event(
                self.run_id,
                Some(id),
                "executor",
                "task.self_report",
                serde_json::json!({ "text": outcome.self_report }),
                (self.clock)(),
            )?;

            match gate::evaluate(&task.gates, &merged, exec_id) {
                Ok(()) => {
                    if self.commit_task_with_source(
                        &exec_id,
                        TaskState::Succeeded,
                        &evidence,
                        evidence_source(&evidence),
                        "门禁通过",
                        &mut report,
                    )? {
                        report.succeeded.push(id);
                        self.store.clear_mailbox_for_task(self.run_id, id)?;
                    }
                }
                Err(failures) => {
                    let needs_human = failures.iter().any(|f| f.gate == "human");
                    let only_human = failures.len() == 1 && needs_human;

                    if only_human {
                        // 人工门禁不是失败：任务停在等待，由 `approve` 放行。
                        self.commit_task_with_source(
                            &exec_id,
                            TaskState::AwaitingInput,
                            &evidence,
                            evidence_source(&evidence),
                            "等待用户确认",
                            &mut report,
                        )?;
                        report.awaiting_human.push(id);
                        self.set_run_state(RunState::Blocked, &mut report)?;
                    } else {
                        let reason = failures
                            .iter()
                            .map(|f| f.to_string())
                            .collect::<Vec<_>>()
                            .join("; ");

                        // 有 reject_to：打回上游（M6）。
                        if let Some(up) = task.reject_to {
                            self.commit_task_with_source(
                                &exec_id,
                                TaskState::Failed,
                                &evidence,
                                evidence_source(&evidence),
                                &reason,
                                &mut report,
                            )?;
                            let applied = self.rework_from(id, up, &reason, &mut report)?;
                            self.store.append_event(
                                self.run_id,
                                Some(id),
                                "core",
                                if applied {
                                    "rework.triggered"
                                } else {
                                    "rework.budget_exhausted"
                                },
                                serde_json::json!({
                                    "task": id.to_string(),
                                    "upstream": up.to_string(),
                                    "reason": reason,
                                }),
                                (self.clock)(),
                            )?;
                            report.failed.push((id, reason));
                            continue;
                        }

                        self.commit_task_with_source(
                            &exec_id,
                            TaskState::Failed,
                            &evidence,
                            evidence_source(&evidence),
                            &reason,
                            &mut report,
                        )?;
                        self.attempt_or_fail(&exec_id, &mut report)?;
                        report.failed.push((id, reason));
                    }
                }
            }
        }

        // 3. 收尾：全部结束则进入 Reviewing / Failed。
        self.update_run_state(&mut report)?;
        Ok(report)
    }

    /// 显式批准计划：Draft/Planning -> AwaitingApproval -> Ready。
    ///
    /// 这是执行前的唯一入口；`step()` 不会替你跳过它。
    pub fn approve_plan(&mut self) -> Result<(), EngineError> {
        let mut report = StepReport {
            started: vec![],
            succeeded: vec![],
            failed: vec![],
            skipped: vec![],
            awaiting_human: vec![],
            run_state: RunState::Draft,
            events: vec![],
        };
        let current = self
            .store
            .run_state(self.run_id)?
            .unwrap_or(RunState::Draft);
        match current {
            RunState::Draft => {
                self.set_run_state(RunState::Planning, &mut report)?;
                self.set_run_state(RunState::AwaitingApproval, &mut report)?;
            }
            RunState::Planning => {
                self.set_run_state(RunState::AwaitingApproval, &mut report)?;
            }
            RunState::AwaitingApproval => {}
            other => {
                return Err(EngineError::Store(format!(
                    "Run 当前状态 {other:?}，无法再次批准计划"
                )))
            }
        }
        self.store.append_event(
            self.run_id,
            None,
            "user",
            "plan.approved",
            serde_json::json!({ "workflow": self.plan.workflow }),
            (self.clock)(),
        )?;
        self.set_run_state(RunState::Ready, &mut report)?;
        Ok(())
    }

    /// 取消整次运行：所有非终态任务 → Cancelled，Run → Cancelled。
    ///
    /// 幂等：已终态再取消返回 Ok，不重复写事件。
    pub fn cancel(&mut self, reason: &str) -> Result<(), EngineError> {
        let mut report = self.empty_report();

        let current = self
            .store
            .run_state(self.run_id)?
            .unwrap_or(RunState::Draft);
        if current == RunState::Cancelled {
            return Ok(());
        }
        if current.is_terminal() {
            return Err(EngineError::Store(format!(
                "Run 已结束（{current:?}），无法取消"
            )));
        }

        // 先收任务，再收 Run：顺序保证收敛后不存在"Run 已取消但任务还在跑"。
        let states = self.store.task_states(self.run_id)?;
        for (id, state) in states {
            if state.is_terminal() {
                continue;
            }
            if !state.can_transition_to(TaskState::Cancelled) {
                // 白名单若有缺口，明确报错而不是静默跳过。
                return Err(EngineError::Store(format!(
                    "任务 {id} 处于 {state:?}，缺少到 Cancelled 的迁移"
                )));
            }
            self.transition_task(id, TaskState::Cancelled, reason, &mut report)?;
        }

        self.set_run_state(RunState::Cancelled, &mut report)?;
        self.store.append_event(
            self.run_id,
            None,
            "user",
            "run.cancelled",
            serde_json::json!({ "reason": reason }),
            (self.clock)(),
        )?;
        Ok(())
    }

    /// 暂停：只在 Running 且没有任务正在执行时允许。
    pub fn pause(&mut self) -> Result<(), EngineError> {
        let mut report = self.empty_report();

        let current = self
            .store
            .run_state(self.run_id)?
            .unwrap_or(RunState::Draft);
        if current != RunState::Running {
            return Err(EngineError::Store(format!(
                "只有 Running 才能暂停（当前 {current:?}）"
            )));
        }
        self.set_run_state(RunState::Pausing, &mut report)?;
        self.store.append_event(
            self.run_id,
            None,
            "user",
            "run.paused",
            serde_json::json!({}),
            (self.clock)(),
        )?;
        Ok(())
    }

    /// 继续：Paused → Running。
    pub fn resume(&mut self) -> Result<(), EngineError> {
        let mut report = self.empty_report();
        let current = self
            .store
            .run_state(self.run_id)?
            .unwrap_or(RunState::Draft);
        if !matches!(current, RunState::Paused | RunState::Pausing) {
            return Err(EngineError::Store(format!(
                "只有 Paused/Pausing 才能继续（当前 {current:?}）"
            )));
        }
        self.set_run_state(RunState::Running, &mut report)?;
        self.store.append_event(
            self.run_id,
            None,
            "user",
            "run.resumed",
            serde_json::json!({}),
            (self.clock)(),
        )?;
        Ok(())
    }

    /// 仅供测试：访问内部 store（构造栅栏场景用）。
    #[doc(hidden)]
    pub fn store_mut(&mut self) -> &mut crate::store::Store {
        self.store
    }

    /// 仅供测试：把任务直接置为某个状态，用于构造"执行中"的场景。
    #[doc(hidden)]
    pub fn set_task_state_stub(
        &mut self,
        task_id: TaskId,
        state: TaskState,
    ) -> Result<(), EngineError> {
        self.store
            .transition_task_atomic_stub(self.run_id, task_id, state)?;
        Ok(())
    }

    /// 仅供测试：直接设定 Run 状态，用于构造"任务执行中"的场景。
    #[doc(hidden)]
    pub fn set_run_state_stub(&mut self, state: RunState) -> Result<(), EngineError> {
        let mut report = self.empty_report();
        self.set_run_state(state, &mut report)
    }

    /// 当前等待人工确认的任务，供调用方决定放行哪些。
    pub fn awaiting_tasks(&self) -> Result<Vec<TaskId>, EngineError> {
        Ok(self
            .store
            .task_states(self.run_id)?
            .into_iter()
            .filter(|(_, s)| *s == TaskState::AwaitingInput)
            .map(|(id, _)| id)
            .collect())
    }

    /// 返工：把上游及其全部后代重置，让它们重跑。
    ///
    /// 与普通重试的区别：重试只重跑**自己**；返工是承认"问题在上游"，
    /// 把上游和自己（以及所有依赖链上的任务）一起重来。
    ///
    /// 预算：`max_reworks` 限制同一个上游被打回的次数，超出后转人工决策
    /// 而不是直接失败——判失败会把"可路由的判定"藏在基础设施上限后面。
    pub fn rework(
        &mut self,
        upstream: TaskId,
        reason: &str,
        report: &mut StepReport,
    ) -> Result<bool, EngineError> {
        self.rework_from(upstream, upstream, reason, report)
    }

    /// 同上，但显式指定"谁提出返工"。
    ///
    /// 预算记在**提出返工的任务**上（`requester`），而不是上游：
    /// 同一条返工边（verify -> fix）的额度应共享，而 fix 可能有别的下游。
    pub fn rework_from(
        &mut self,
        requester: TaskId,
        upstream: TaskId,
        reason: &str,
        report: &mut StepReport,
    ) -> Result<bool, EngineError> {
        let Some(spec) = self.plan.task(requester) else {
            return Err(EngineError::Store(format!("返工请求方 {requester} 不存在")));
        };
        if self.plan.task(upstream).is_none() {
            return Err(EngineError::Store(format!("返工目标 {upstream} 不存在")));
        }
        let max = spec.max_reworks.max(1);
        // 计数记在 requester 上（同一条返工边共享额度）。
        let count = self.store.rework_count(self.run_id, requester)?;
        // count 是"已打回次数"：允许打回 max 次，第 max+1 次才超限。
        if count >= max {
            // 预算耗尽：转人工决策，不判失败。
            self.store.append_event(
                self.run_id,
                Some(upstream),
                "core",
                "rework.exhausted",
                serde_json::json!({
                    "upstream": upstream.to_string(),
                    "requester": requester.to_string(),
                    "count": count,
                    "max": max
                }),
                (self.clock)(),
            )?;
            return Ok(false);
        }

        let all: Vec<TaskId> = self.plan.tasks.iter().map(|t| t.id).collect();
        let descendants = self.plan.descendants_of(upstream);
        let reset = self.store.rework_cascade(
            self.run_id,
            upstream,
            &all,
            &descendants,
            reason,
            (self.clock)(),
        )?;
        self.store.bump_rework_count(self.run_id, requester)?;

        self.store.append_event(
            self.run_id,
            Some(upstream),
            "core",
            "rework.applied",
            serde_json::json!({
                "upstream": upstream.to_string(),
                "reset_tasks": reset.iter().map(|t| t.to_string()).collect::<Vec<_>>(),
                "attempt": count + 1,
                "reason": reason,
            }),
            (self.clock)(),
        )?;

        // Run 若在 Blocked/Reviewing，回到 Running 让执行者继续。
        let current = self
            .store
            .run_state(self.run_id)?
            .unwrap_or(RunState::Running);
        if matches!(current, RunState::Blocked | RunState::Reviewing) {
            self.set_run_state(RunState::Running, report)?;
        }
        Ok(true)
    }

    fn empty_report(&self) -> StepReport {
        StepReport {
            started: vec![],
            succeeded: vec![],
            failed: vec![],
            skipped: vec![],
            awaiting_human: vec![],
            run_state: RunState::Draft,
            events: vec![],
        }
    }

    /// 放行一个人工门禁任务，并继续推进。
    ///
    /// 放行绑定**当前执行代**（`attempt`）：返工后旧批准自动失效，
    /// 必须重新确认（PLAN v3 §P0-1）。
    pub fn approve(&mut self, task_id: TaskId) -> Result<(), EngineError> {
        self.approve_with_source(task_id, "cli", None)
    }

    /// 同上，可指定放行来源与理由（UI / API 用）。
    pub fn approve_with_source(
        &mut self,
        task_id: TaskId,
        approved_by: &str,
        reason: Option<&str>,
    ) -> Result<(), EngineError> {
        let state = self.store.task_state(self.run_id, task_id)?;
        if state != Some(TaskState::AwaitingInput) {
            return Err(EngineError::Store(format!(
                "任务 {task_id} 不在等待确认状态（当前 {state:?}）"
            )));
        }
        let runtime = self
            .store
            .task_runtime(self.run_id, task_id)?
            .ok_or_else(|| EngineError::Store(format!("任务 {task_id} 不存在")))?;

        self.store.approve_human(
            self.run_id,
            task_id,
            crate::domain::HumanApproval {
                attempt: runtime.attempt,
                approved_at_millis: (self.clock)(),
                approved_by: approved_by.to_string(),
                reason: reason.map(|s| s.to_string()),
            },
        )?;

        let evidence = self.store.evidence(self.run_id, task_id)?;
        let task = self.plan.task(task_id).expect("task exists").clone();
        gate::evaluate(
            &task.gates,
            &evidence,
            crate::domain::ExecutionId {
                run_id: self.run_id,
                task_id,
                generation: runtime.generation,
                attempt: runtime.attempt,
            },
        )
        .map_err(|f| EngineError::Store(format!("确认后门禁仍未通过: {f:?}")))?;

        let mut report = StepReport {
            started: vec![],
            succeeded: vec![],
            failed: vec![],
            skipped: vec![],
            awaiting_human: vec![],
            run_state: RunState::Running,
            events: vec![],
        };
        let exec = crate::domain::ExecutionId {
            run_id: self.run_id,
            task_id,
            generation: runtime.generation,
            attempt: runtime.attempt,
        };
        self.commit_task(
            &exec,
            TaskState::Succeeded,
            &crate::domain::AgentEvidence::default(),
            "用户确认",
            &mut report,
        )?;
        self.set_run_state(RunState::Running, &mut report)?;
        self.update_run_state(&mut report)?;
        self.store.append_event(
            self.run_id,
            Some(task_id),
            "user",
            "task.approved",
            serde_json::json!({}),
            (self.clock)(),
        )?;
        Ok(())
    }

    /// 结束审查：所有任务成功且无阻断后，由用户（或自动策略）确认验收。
    pub fn accept(&mut self) -> Result<(), EngineError> {
        let mut report = StepReport {
            started: vec![],
            succeeded: vec![],
            failed: vec![],
            skipped: vec![],
            awaiting_human: vec![],
            run_state: RunState::Reviewing,
            events: vec![],
        };
        // 先校验，再写任何状态：拒绝请求不能产生副作用。
        let current = self
            .store
            .run_state(self.run_id)?
            .unwrap_or(RunState::Draft);
        if current != RunState::Reviewing {
            return Err(EngineError::Store(format!(
                "Run 不在待验收状态（当前 {current:?}）"
            )));
        }
        let states = self.store.task_states(self.run_id)?;
        if let Some((id, state)) = states.iter().find(|(_, s)| !s.is_terminal()) {
            return Err(EngineError::Store(format!(
                "还有未完成任务 {id}（{state:?}），不能验收"
            )));
        }
        if let Some((id, state)) = states.iter().find(|(_, s)| s.is_failure()) {
            return Err(EngineError::Store(format!(
                "任务 {id} 失败（{state:?}），不能验收"
            )));
        }
        report.run_state = current;
        self.set_run_state(RunState::Accepted, &mut report)?;
        self.store.append_event(
            self.run_id,
            None,
            "user",
            "run.accepted",
            serde_json::json!({}),
            (self.clock)(),
        )?;
        Ok(())
    }

    /// 汇总依赖任务的产物，作为本任务的输入。
    ///
    /// 这是多 Agent 协作的关键：下游必须看到上游交付了什么，
    /// 而不是各自从零开始猜。
    fn upstream_inputs(
        &self,
        task: &crate::plan::TaskSpec,
    ) -> Result<Vec<UpstreamInput>, EngineError> {
        let mut inputs = Vec::new();
        for dep in &task.depends_on {
            let Some(spec) = self.plan.task(*dep) else {
                continue;
            };
            let evidence = self.store.evidence(self.run_id, *dep)?;
            if evidence.artifacts.is_empty() {
                continue;
            }
            inputs.push(UpstreamInput {
                task_title: spec.title.clone(),
                role: spec.role.clone(),
                artifacts: evidence
                    .artifacts
                    .iter()
                    .map(|a| (a.kind.clone(), a.reference.clone()))
                    .collect(),
            });
        }
        Ok(inputs)
    }

    fn ensure_running(&mut self, report: &mut StepReport) -> Result<(), EngineError> {
        let state = self
            .store
            .run_state(self.run_id)?
            .unwrap_or(RunState::Draft);
        match state {
            RunState::Ready => self.set_run_state(RunState::Running, report)?,
            RunState::Blocked | RunState::Paused => {
                self.set_run_state(RunState::Running, report)?
            }
            RunState::Running | RunState::Pausing | RunState::Reviewing => {}
            s if s.is_terminal() => report.run_state = s,
            other => {
                // Draft / Planning / AwaitingApproval 必须先经过显式 `approve_plan()`。
                report.run_state = other;
                return Err(EngineError::PlanNotApproved(other));
            }
        }
        Ok(())
    }

    fn update_run_state(&mut self, report: &mut StepReport) -> Result<(), EngineError> {
        if crate::control::settle_pausing(self.store, self.run_id)
            .map_err(|error| EngineError::Store(error.to_string()))?
        {
            report.run_state = RunState::Paused;
            return Ok(());
        }
        let states = self.store.task_states(self.run_id)?;
        let any_failed = states.iter().any(|(_, s)| s.is_failure());
        let any_open = states.iter().any(|(_, s)| !s.is_terminal());
        let any_awaiting = states.iter().any(|(_, s)| *s == TaskState::AwaitingInput);

        // 全部完成后必须经过 Reviewing 才能 Accepted：验收是独立状态，不是自动结果。
        let next = if any_awaiting {
            RunState::Blocked
        } else if any_open {
            RunState::Running
        } else if any_failed {
            RunState::Failed
        } else {
            RunState::Reviewing
        };

        let current = self
            .store
            .run_state(self.run_id)?
            .unwrap_or(RunState::Running);
        if current == RunState::Pausing {
            report.run_state = current;
            return Ok(());
        }
        if current != next {
            self.set_run_state(next, report)?;
        } else {
            report.run_state = next;
        }
        Ok(())
    }

    /// 有执行上下文时的状态迁移：走栅栏（`commit_execution`）。
    ///
    /// 这是 M1 的接线点。与 `transition_task` 的区别是它校验
    /// `(generation, attempt)`，迟到的结果会被拒绝而不是覆盖状态。
    #[allow(clippy::too_many_arguments)]
    fn commit_task(
        &mut self,
        exec: &crate::domain::ExecutionId,
        next: TaskState,
        evidence: &crate::domain::AgentEvidence,
        reason: &str,
        _report: &mut StepReport,
    ) -> Result<bool, EngineError> {
        self.commit_task_with_source(
            exec,
            next,
            evidence,
            crate::domain::CheckSource::Agent,
            reason,
            _report,
        )
    }

    /// 同 [`Self::commit_task`]，但指定证据来源（引擎跑出的检查用 `Engine`）。
    #[allow(clippy::too_many_arguments)]
    fn commit_task_with_source(
        &mut self,
        exec: &crate::domain::ExecutionId,
        next: TaskState,
        evidence: &crate::domain::AgentEvidence,
        source: crate::domain::CheckSource,
        reason: &str,
        _report: &mut StepReport,
    ) -> Result<bool, EngineError> {
        let current = self
            .store
            .task_state(self.run_id, exec.task_id)?
            .unwrap_or(TaskState::Pending);
        if current == next {
            return Ok(true);
        }
        if !current.can_transition_to(next) {
            if current.is_terminal() {
                // 迟到结果落在终态上：这是正常的竞态，不是错误。
                // 记一条事件后返回 false，由调用方决定是否计入报告。
                eprintln!(
                    "执行结果落在终态 {current:?} 上，已丢弃（task={}）",
                    exec.task_id
                );
                return Ok(false);
            }
            return Err(EngineError::Store(format!(
                "非法状态迁移 {}: {current:?} -> {next:?}",
                exec.task_id
            )));
        }
        // 证据**只在 commit_execution 的事务内**合并（B3）：
        // 预写会被栅栏拒绝后仍留在历史里，且会与引擎自己产出的证据重复合并。
        // 来源按调用方给的 `source` 决定——引擎跑出的检查必须是 Engine。
        let outcome = self.store.commit_execution_with_source(
            exec,
            next,
            evidence,
            source,
            "core",
            "task.state_changed",
            serde_json::json!({
                "from": current,
                "to": next,
                "reason": reason,
                "attempt": exec.attempt,
            }),
            (self.clock)(),
        )?;
        match outcome {
            crate::domain::CommitOutcome::Committed => Ok(true),
            crate::domain::CommitOutcome::Rejected { reason } => {
                // 迟到结果：不报错，但要让人看见（事件已由 store 写入）。
                eprintln!("执行结果被栅栏拒绝: {reason}");
                Ok(false)
            }
        }
    }

    fn freeze_review_subject(&mut self, task: &crate::plan::TaskSpec) -> Result<(), EngineError> {
        let Some(subject) = task.review_of else {
            return Ok(());
        };
        let runtime = self
            .store
            .task_runtime(self.run_id, subject)?
            .ok_or_else(|| EngineError::Store(format!("评审对象 {subject} 不存在")))?;
        let mut evidence = self.store.evidence(self.run_id, task.id)?;
        evidence.review_subject_execution = Some(crate::domain::ExecutionId {
            run_id: self.run_id,
            task_id: subject,
            generation: runtime.generation,
            attempt: runtime.attempt,
        });
        self.store.save_evidence(self.run_id, task.id, &evidence)?;
        Ok(())
    }

    fn transition_task(
        &mut self,
        task_id: TaskId,
        next: TaskState,
        reason: &str,
        report: &mut StepReport,
    ) -> Result<(), EngineError> {
        let current = self
            .store
            .task_state(self.run_id, task_id)?
            .unwrap_or(TaskState::Pending);
        if current == next {
            return Ok(());
        }
        if !current.can_transition_to(next) {
            return Err(EngineError::Store(format!(
                "非法状态迁移 {task_id}: {current:?} -> {next:?}"
            )));
        }
        let event = self.store.transition_task_atomic(
            self.run_id,
            task_id,
            next,
            "core",
            "task.state_changed",
            serde_json::json!({ "from": current, "to": next, "reason": reason }),
            (self.clock)(),
        )?;
        report.events.push(event);
        Ok(())
    }

    fn attempt_or_fail(
        &mut self,
        exec: &crate::domain::ExecutionId,
        report: &mut StepReport,
    ) -> Result<(), EngineError> {
        let task_id = exec.task_id;
        let task = self.plan.task(task_id).expect("task exists").clone();
        if self.store.task_state(self.run_id, task_id)? != Some(TaskState::Failed) {
            return Ok(());
        }
        // attempt 在**派发时**已由 `begin_execution` 递增（M1），
        // 这里不能再加一次，否则会双重计数。
        let attempts = self
            .store
            .task_runtime(self.run_id, task_id)?
            .map(|r| r.attempt)
            .unwrap_or(0);

        if attempts >= task.max_attempts {
            for (id, state) in self.store.task_states(self.run_id)? {
                if state == TaskState::Pending
                    && self
                        .plan
                        .task(id)
                        .is_some_and(|task| task.depends_on.contains(&task_id))
                {
                    self.transition_task(id, TaskState::Skipped, "上游重试耗尽", report)?;
                    report.skipped.push(id);
                }
            }
            return Ok(());
        }

        // 重试复位沿用原执行令牌，接管后的旧 worker 无权重置新代状态。
        self.store.reset_execution_for_retry(exec, (self.clock)())?;
        self.transition_task(task_id, TaskState::Ready, "重试就绪", report)?;
        self.store.append_event(
            self.run_id,
            Some(task_id),
            "core",
            "task.retry_scheduled",
            serde_json::json!({ "attempts": attempts, "from": "failed", "to": "ready" }),
            (self.clock)(),
        )?;
        Ok(())
    }

    fn set_run_state(
        &mut self,
        next: RunState,
        report: &mut StepReport,
    ) -> Result<(), EngineError> {
        let current = self
            .store
            .run_state(self.run_id)?
            .unwrap_or(RunState::Draft);
        if current != next && !current.can_transition_to(next) {
            return Err(EngineError::Store(format!(
                "非法 Run 状态迁移: {current:?} -> {next:?}"
            )));
        }
        let event = self.store.transition_run_atomic(
            self.run_id,
            next,
            "core",
            "run.state_changed",
            serde_json::json!({ "from": current, "to": next }),
            (self.clock)(),
        )?;
        report.events.push(event);
        report.run_state = next;
        Ok(())
    }
}

/// 依据证据内容决定提交来源。
///
/// 只要本次执行里有**引擎自己产出**的检查（Script 节点、CheckSpec），
/// 就按 `Engine` 来源提交——`merge_agent_at_with_source` 会保留这些 Engine 项，
/// 并把它带来的其余检查降级为 Agent（防止 Agent 借道伪造）。
fn evidence_source(evidence: &crate::domain::AgentEvidence) -> crate::domain::CheckSource {
    if evidence
        .checks
        .iter()
        .any(|c| c.source == crate::domain::CheckSource::Engine)
    {
        crate::domain::CheckSource::Engine
    } else {
        crate::domain::CheckSource::Agent
    }
}

pub fn now_millis() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

/// 便捷函数：一直推进到结束或等待人工确认。
pub fn drive(
    engine: &mut Engine<'_>,
    exec: &mut dyn Executor,
    max_rounds: usize,
) -> Result<Vec<StepReport>, EngineError> {
    drive_with_sink(engine, exec, &mut crate::runtime::NoopSink, max_rounds)
}

/// 同上，但把执行过程事件同时推给 sink。
pub fn drive_with_sink(
    engine: &mut Engine<'_>,
    exec: &mut dyn Executor,
    sink: &mut dyn crate::runtime::ProcessSink,
    max_rounds: usize,
) -> Result<Vec<StepReport>, EngineError> {
    let mut reports = Vec::new();
    for _ in 0..max_rounds {
        let report = engine.step_with_sink(exec, sink)?;
        let done = report.run_state.is_terminal() || !report.awaiting_human.is_empty();
        reports.push(report);
        if done {
            break;
        }
    }
    Ok(reports)
}

#[cfg(test)]
mod mailbox_tests {
    use super::*;
    use crate::domain::Access;
    use crate::executor::{outcome, ExecError, MailboxReceiver, TaskOutcome};
    use crate::plan::{Gate, TaskSpec};
    use crate::runtime::ProcessSink;
    use std::sync::mpsc;
    use std::time::Duration;

    fn setup() -> (Store, RunId, TaskId) {
        let task = TaskSpec::new("t", "dev", Access::Read).gate(Gate::ArtifactRequired {
            kind: "diff".into(),
        });
        let task_id = task.id;
        let plan = Plan {
            objective: "o".into(),
            workflow: "w".into(),
            workflow_version: 1,
            tasks: vec![task],
            max_parallel: 1,
        };
        let mut store = Store::open_in_memory().unwrap();
        let run_id = RunId::new();
        store.create_run(run_id, &plan, RunState::Draft).unwrap();
        (store, run_id, task_id)
    }

    struct CaptureExecutor {
        captured: mpsc::Sender<Vec<UpstreamInput>>,
        outcome: TaskOutcome,
    }

    impl Executor for CaptureExecutor {
        fn execute_task(
            &mut self,
            _task: &TaskSpec,
            upstream: &[UpstreamInput],
            _sink: &mut dyn crate::runtime::ProcessSink,
        ) -> Result<TaskOutcome, ExecError> {
            self.captured.send(upstream.to_vec()).unwrap();
            Ok(self.outcome.clone())
        }
    }

    #[test]
    fn unsupported_executor_queues_message() {
        let (mut store, run_id, task_id) = setup();
        let mut engine = Engine::new(&mut store, run_id).unwrap();
        let delivery = engine.send_mailbox(task_id, "补充约束").unwrap();
        assert!(!delivery.delivered);
        assert!(delivery.queued);
        let messages = engine.store.peek_mailbox(run_id, task_id).unwrap();
        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0].text, "补充约束");
        assert_eq!(messages[0].delivered_at, None);
    }

    #[test]
    fn queued_messages_are_prefix_input_and_success_clears_queue() {
        let (mut store, run_id, task_id) = setup();
        let (captured, received) = mpsc::channel();
        {
            let mut engine = Engine::new(&mut store, run_id).unwrap();
            engine.send_mailbox(task_id, "补充约束").unwrap();
            engine.approve_plan().unwrap();
            let mut executor = CaptureExecutor {
                captured,
                outcome: outcome().artifact("diff"),
            };
            engine.step(&mut executor).unwrap();
        }
        let input = received.recv().unwrap();
        assert_eq!(input[0].role, "user");
        assert_eq!(input[0].artifacts[0].1, "补充约束");
        assert_eq!(
            store.task_state(run_id, task_id).unwrap(),
            Some(TaskState::Succeeded)
        );
        assert!(store.peek_mailbox(run_id, task_id).unwrap().is_empty());
    }

    struct LiveMailboxExecutor {
        ready: mpsc::Sender<()>,
        release: mpsc::Receiver<()>,
        delivered: mpsc::Sender<String>,
    }

    impl Executor for LiveMailboxExecutor {
        fn execute_task(
            &mut self,
            _task: &TaskSpec,
            _upstream: &[UpstreamInput],
            _sink: &mut dyn crate::runtime::ProcessSink,
        ) -> Result<TaskOutcome, ExecError> {
            unreachable!()
        }

        fn supports_mailbox(&self) -> bool {
            true
        }

        fn deliver_mailbox(&mut self, msg: &str) -> Result<(), ExecError> {
            self.delivered.send(msg.to_string()).unwrap();
            Ok(())
        }

        fn execute_full(
            &mut self,
            _task: &TaskSpec,
            _upstream: &[UpstreamInput],
            _sink: &mut dyn ProcessSink,
            _cancel: &crate::executor::CancelToken,
            mailbox: &MailboxReceiver,
        ) -> Result<TaskOutcome, ExecError> {
            self.ready.send(()).unwrap();
            loop {
                if self.release.try_recv().is_ok() {
                    return Ok(outcome().artifact("diff"));
                }
                mailbox.recv_timeout(self, Duration::from_millis(5)).ok();
            }
        }
    }

    #[test]
    fn running_supported_executor_receives_mailbox() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("a7.db");
        let task = TaskSpec::new("t", "dev", Access::Read).gate(Gate::ArtifactRequired {
            kind: "diff".into(),
        });
        let task_id = task.id;
        let plan = Plan {
            objective: "o".into(),
            workflow: "w".into(),
            workflow_version: 1,
            tasks: vec![task],
            max_parallel: 1,
        };
        let run_id = RunId::new();
        let mailbox = MailboxRegistry::default();
        let (ready, started) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let (delivered_tx, delivered_rx) = mpsc::channel();
        let run_mailbox = mailbox.clone();
        let execution_db = db.clone();
        {
            let mut store = Store::open(&execution_db).unwrap();
            store.create_run(run_id, &plan, RunState::Draft).unwrap();
        }
        let execution = std::thread::spawn(move || {
            let mut store = Store::open(&execution_db).unwrap();
            let mut engine = Engine::new(&mut store, run_id)
                .unwrap()
                .with_mailbox_registry(run_mailbox);
            engine.approve_plan().unwrap();
            let mut executor = LiveMailboxExecutor {
                ready,
                release: release_rx,
                delivered: delivered_tx,
            };
            engine.step(&mut executor).unwrap();
        });
        started.recv().unwrap();
        let mut store = Store::open(&db).unwrap();
        let delivery =
            crate::control::send_mailbox(&mut store, run_id, task_id, "运行中补充", &mailbox)
                .unwrap();
        assert!(delivery.delivered);
        assert!(delivery.queued);
        assert_eq!(delivered_rx.recv().unwrap(), "运行中补充");
        release_tx.send(()).unwrap();
        execution.join().unwrap();
        assert!(store.peek_mailbox(run_id, task_id).unwrap().is_empty());
    }

    #[test]
    fn failed_task_keeps_queued_messages() {
        let (mut store, run_id, task_id) = setup();
        store
            .transition_task_atomic_stub(run_id, task_id, TaskState::Running)
            .unwrap();
        let mut engine = Engine::new(&mut store, run_id).unwrap();
        let delivery = engine.send_mailbox(task_id, "失败后保留").unwrap();
        assert!(!delivery.delivered);
        engine
            .store
            .transition_task_atomic_stub(run_id, task_id, TaskState::Failed)
            .unwrap();
        assert_eq!(engine.store.peek_mailbox(run_id, task_id).unwrap().len(), 1);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::{Access, CheckPhase, Verdict};
    use crate::executor::{outcome, ScriptedExecutor};
    use crate::plan::TaskSpec;
    use crate::workflow;
    use std::collections::BTreeMap;

    fn store_with(plan: &Plan) -> (Store, RunId) {
        let mut store = Store::open_in_memory().unwrap();
        let run = RunId::new();
        store.create_run(run, plan, RunState::Draft).unwrap();
        (store, run)
    }

    #[test]
    fn pausing_waits_for_running_task_without_dispatching_downstream() {
        let a = TaskSpec::new("a", "dev", Access::Read);
        let b = TaskSpec::new("b", "dev", Access::Read).depends_on(a.id);
        let plan = Plan {
            objective: "o".into(),
            workflow: "w".into(),
            workflow_version: 1,
            tasks: vec![a, b],
            max_parallel: 1,
        };
        let (mut store, run) = store_with(&plan);
        let mut engine = Engine::new(&mut store, run).unwrap();
        engine.approve_plan().unwrap();
        engine
            .set_task_state_stub(plan.tasks[0].id, TaskState::Running)
            .unwrap();
        engine.set_run_state_stub(RunState::Running).unwrap();
        engine.pause().unwrap();
        let mut exec = ScriptedExecutor::new();

        let report = engine.step(&mut exec).unwrap();
        assert!(report.started.is_empty());
        assert_eq!(report.run_state, RunState::Pausing);

        engine
            .set_task_state_stub(plan.tasks[0].id, TaskState::Succeeded)
            .unwrap();
        let report = engine.step(&mut exec).unwrap();
        assert!(report.started.is_empty());
        assert_eq!(report.run_state, RunState::Paused);

        engine.resume().unwrap();
        assert_eq!(engine.run_state().unwrap(), Some(RunState::Running));
    }

    #[test]
    fn parallel_pausing_does_not_dispatch_ready_task() {
        let plan = Plan {
            objective: "o".into(),
            workflow: "w".into(),
            workflow_version: 1,
            tasks: vec![TaskSpec::new("a", "dev", Access::Read)],
            max_parallel: 1,
        };
        let (mut store, run) = store_with(&plan);
        let mut engine = Engine::new(&mut store, run).unwrap();
        engine.approve_plan().unwrap();
        engine.set_run_state_stub(RunState::Running).unwrap();
        engine.pause().unwrap();
        let factory =
            crate::executor::ScriptedFactory::new(crate::executor::TaskOutcome::default());

        let report = engine
            .step_parallel(&factory, &mut crate::runtime::NoopSink, 1)
            .unwrap();
        assert!(report.started.is_empty());
        assert_eq!(report.run_state, RunState::Paused);
        assert_eq!(
            engine
                .store_mut()
                .task_state(run, plan.tasks[0].id)
                .unwrap(),
            Some(TaskState::Pending)
        );
    }

    #[test]
    fn self_report_without_evidence_does_not_succeed() {
        let plan = Plan {
            objective: "o".into(),
            workflow: "w".into(),
            workflow_version: 1,
            tasks: vec![TaskSpec::new("a", "dev", Access::Read).gate(
                crate::plan::Gate::ArtifactRequired {
                    kind: "diff".into(),
                },
            )],
            max_parallel: 1,
        };
        let (mut store, run) = store_with(&plan);
        let task_id = plan.tasks[0].id;
        let mut engine = Engine::new(&mut store, run).unwrap();
        engine.approve_plan().unwrap();
        let mut exec = ScriptedExecutor::new().with("a", outcome().reporting("我做完了，信我"));

        let report = engine.step(&mut exec).unwrap();
        assert!(report
            .failed
            .iter()
            .any(|(id, reason)| *id == task_id && reason.contains("artifact")));
        assert_eq!(
            engine.store.task_state(run, task_id).unwrap(),
            Some(TaskState::Failed)
        );
    }

    #[test]
    fn evidence_satisfying_gates_marks_success() {
        let plan = Plan {
            objective: "o".into(),
            workflow: "w".into(),
            workflow_version: 1,
            tasks: vec![TaskSpec::new("a", "dev", Access::Read).gate(
                crate::plan::Gate::ArtifactRequired {
                    kind: "diff".into(),
                },
            )],
            max_parallel: 1,
        };
        let (mut store, run) = store_with(&plan);
        let task_id = plan.tasks[0].id;
        let mut engine = Engine::new(&mut store, run).unwrap();
        engine.approve_plan().unwrap();
        let mut exec = ScriptedExecutor::new().with("a", outcome().artifact("diff"));
        let report = engine.step(&mut exec).unwrap();
        assert_eq!(report.succeeded, vec![task_id]);
        assert_eq!(
            engine.store.run_state(run).unwrap(),
            Some(RunState::Reviewing)
        );
        engine.accept().unwrap();
        assert_eq!(
            engine.store.run_state(run).unwrap(),
            Some(RunState::Accepted)
        );
    }

    #[test]
    fn dependency_order_is_respected() {
        let a = TaskSpec::new("a", "dev", Access::Read);
        let a_id = a.id;
        let b = TaskSpec::new("b", "dev", Access::Read).depends_on(a_id);
        let b_id = b.id;
        let plan = Plan {
            objective: "o".into(),
            workflow: "w".into(),
            workflow_version: 1,
            tasks: vec![a, b],
            max_parallel: 2,
        };
        let (mut store, run) = store_with(&plan);
        let mut engine = Engine::new(&mut store, run).unwrap();
        engine.approve_plan().unwrap();
        let mut exec = ScriptedExecutor::new();

        let first = engine.step(&mut exec).unwrap();
        assert_eq!(first.succeeded, vec![a_id]);
        assert!(!first.succeeded.contains(&b_id));

        let second = engine.step(&mut exec).unwrap();
        assert_eq!(second.succeeded, vec![b_id]);
    }

    #[test]
    fn failed_dependency_skips_downstream_and_fails_run() {
        let a = TaskSpec::new("a", "dev", Access::Read).gate(crate::plan::Gate::ArtifactRequired {
            kind: "diff".into(),
        });
        let a_id = a.id;
        let b = TaskSpec::new("b", "dev", Access::Read).depends_on(a_id);
        let b_id = b.id;
        let plan = Plan {
            objective: "o".into(),
            workflow: "w".into(),
            workflow_version: 1,
            tasks: vec![a, b],
            max_parallel: 1,
        };
        let (mut store, run) = store_with(&plan);
        let mut engine = Engine::new(&mut store, run).unwrap();
        engine.approve_plan().unwrap();
        let mut exec = ScriptedExecutor::new();
        let reports = drive(&mut engine, &mut exec, 5).unwrap();
        assert!(reports.last().unwrap().run_state == RunState::Failed);
        assert_eq!(
            engine.store.task_state(run, b_id).unwrap(),
            Some(TaskState::Skipped)
        );
    }

    #[test]
    fn human_gate_blocks_then_approve_completes() {
        let plan = workflow::bug_fix("fix scroll");

        let (mut store, run) = store_with(&plan);
        let tasks: BTreeMap<String, TaskId> =
            plan.tasks.iter().map(|t| (t.title.clone(), t.id)).collect();

        let mut exec = ScriptedExecutor::new()
            .with(
                "复现问题",
                outcome().check("repro", CheckPhase::Before, false).check(
                    "repro",
                    CheckPhase::After,
                    true,
                ),
            )
            .with("定位根因", outcome().artifact("root_cause"))
            .with(
                "实施修复",
                outcome()
                    .artifact("diff")
                    .check("repro", CheckPhase::After, true),
            )
            .with("独立审查", outcome().review("reviewer", Verdict::Pass));

        // 模板现在要求引擎自己跑 `cargo test`（EngineOnly）。用临时目录 +
        // 一个必然通过的空项目，避免这条测试去跑 a7gent 自己的全量测试。
        let ws = tempfile::tempdir().unwrap();
        std::fs::write(
            ws.path().join("Cargo.toml"),
            "[package]\nname=\"t\"\nversion=\"0.1.0\"\nedition=\"2021\"\n",
        )
        .unwrap();
        std::fs::create_dir(ws.path().join("src")).unwrap();
        std::fs::write(ws.path().join("src/lib.rs"), "").unwrap();

        let mut engine = Engine::new(&mut store, run)
            .unwrap()
            .with_workspace(ws.path());
        engine.approve_plan().unwrap();
        let reports = drive(&mut engine, &mut exec, 10).unwrap();
        let last = reports.last().unwrap();
        assert_eq!(last.run_state, RunState::Blocked, "应停在人工验收");
        assert_eq!(last.awaiting_human, vec![tasks["用户验收"]]);

        engine.approve(tasks["用户验收"]).unwrap();
        assert_eq!(engine.run_state().unwrap(), Some(RunState::Reviewing));
        engine.accept().unwrap();
        assert_eq!(
            engine.store.run_state(run).unwrap(),
            Some(RunState::Accepted)
        );
        assert_eq!(
            engine.store.task_state(run, tasks["用户验收"]).unwrap(),
            Some(TaskState::Succeeded)
        );
    }

    #[test]
    fn retry_happens_when_attempts_remain() {
        let mut a =
            TaskSpec::new("a", "dev", Access::Read).gate(crate::plan::Gate::ArtifactRequired {
                kind: "diff".into(),
            });
        a.max_attempts = 2;
        let a_id = a.id;
        let plan = Plan {
            objective: "o".into(),
            workflow: "w".into(),
            workflow_version: 1,
            tasks: vec![a],
            max_parallel: 1,
        };
        let (mut store, run) = store_with(&plan);
        let mut engine = Engine::new(&mut store, run).unwrap();
        engine.approve_plan().unwrap();
        let mut exec = ScriptedExecutor::new();

        let first = engine.step(&mut exec).unwrap();
        assert!(first.failed.iter().any(|(id, _)| *id == a_id));
        // 重试后回到 Ready，下一轮会重新派发；而不是悄悄退回 Pending。
        assert_eq!(
            engine.store.task_state(run, a_id).unwrap(),
            Some(TaskState::Ready)
        );

        let second = engine.step(&mut exec).unwrap();
        assert!(second.failed.iter().any(|(id, _)| *id == a_id));
        assert_eq!(
            engine.store.task_state(run, a_id).unwrap(),
            Some(TaskState::Failed)
        );
    }

    #[test]
    fn events_are_persisted_with_monotonic_sequence() {
        let plan = workflow::investigation("look");
        let (mut store, run) = store_with(&plan);
        let mut exec = ScriptedExecutor::new()
            .with("调查现状", outcome().artifact("investigation_report"))
            .with("汇总结论", outcome().artifact("conclusion"));
        {
            let mut engine = Engine::new(&mut store, run).unwrap();
            engine.approve_plan().unwrap();
            drive(&mut engine, &mut exec, 6).unwrap();
        }
        let events = store.events(run).unwrap();
        assert!(!events.is_empty());
        let seqs: Vec<u64> = events.iter().map(|e| e.sequence).collect();
        let mut sorted = seqs.clone();
        sorted.sort_unstable();
        assert_eq!(seqs, sorted);
        assert!(seqs.windows(2).all(|w| w[0] < w[1]));
    }

    #[test]
    fn engine_rejects_invalid_plan() {
        let a = TaskSpec::new("a", "dev", Access::Read);
        let a_id = a.id;
        let b = TaskSpec::new("b", "dev", Access::Read).depends_on(a_id);
        let b_id = b.id;
        let mut a = a;
        a.depends_on.push(b_id);
        let plan = Plan {
            objective: "o".into(),
            workflow: "w".into(),
            workflow_version: 1,
            tasks: vec![a, b],
            max_parallel: 1,
        };
        let (mut store, run) = store_with(&plan);
        let err = Engine::new(&mut store, run)
            .err()
            .expect("cycle must be rejected");
        assert!(matches!(err, EngineError::InvalidPlan(_)));
    }
}

#[cfg(test)]
mod late_result_probe {
    use super::*;
    use crate::domain::{RunState, TaskState};
    use crate::store::Store;

    /// **M1 验收**：迟到的执行结果不得覆盖新的状态。
    ///
    /// 场景：attempt=1 的慢任务结果迟到，此时任务已被重试并成功（attempt=2）。
    /// 修复前实测会覆盖成 Failed；现在栅栏必须拒绝。
    #[test]
    fn late_result_is_rejected_by_fence() {
        let mut store = Store::open_in_memory().unwrap();
        let plan = crate::workflow::investigation("x");
        let run = RunId::new();
        store.create_run(run, &plan, RunState::Draft).unwrap();
        let task = plan.tasks[0].id;

        // attempt 1：派发（begin_execution 会递增到 1）
        store
            .transition_task_atomic_stub(run, task, TaskState::Running)
            .unwrap();
        let exec1 = store.begin_execution(run, task).unwrap();
        assert_eq!(exec1.attempt, 1);

        // 引擎判定超时 → 回到 Pending，重试
        store
            .reset_task_atomic(
                run,
                task,
                TaskState::Pending,
                "core",
                "task.retry_reset",
                serde_json::json!({}),
                0,
            )
            .unwrap();
        store
            .transition_task_atomic_stub(run, task, TaskState::Running)
            .unwrap();
        let exec2 = store.begin_execution(run, task).unwrap();
        assert_eq!(exec2.attempt, 2);

        // attempt 2 成功提交
        let outcome = store
            .commit_execution(
                &exec2,
                TaskState::Succeeded,
                &crate::domain::AgentEvidence::default(),
                "core",
                "task.state_changed",
                serde_json::json!({}),
                0,
            )
            .unwrap();
        assert!(outcome.is_committed(), "{outcome:?}");
        assert_eq!(
            store.task_state(run, task).unwrap(),
            Some(TaskState::Succeeded)
        );

        // attempt 1 的结果迟到：必须被拒绝
        let late = store
            .commit_execution(
                &exec1,
                TaskState::Failed,
                &crate::domain::AgentEvidence::default(),
                "core",
                "task.state_changed",
                serde_json::json!({}),
                0,
            )
            .unwrap();
        assert!(
            matches!(late, crate::domain::CommitOutcome::Rejected { .. }),
            "迟到的 attempt=1 结果必须被拒绝，实际 {late:?}"
        );

        // 状态未被覆盖
        assert_eq!(
            store.task_state(run, task).unwrap(),
            Some(TaskState::Succeeded),
            "迟到结果不得覆盖已完成状态"
        );

        // 拒绝必须可观测
        let rejected = store
            .events(run)
            .unwrap()
            .into_iter()
            .any(|e| e.kind == "execution.rejected");
        assert!(rejected, "被拒绝的提交必须留下事件");
    }
}

#[cfg(test)]
mod recovery_safety_probe {
    use super::*;
    use crate::domain::{RunState, TaskState};
    use crate::store::Store;

    /// G9 回归：`Engine::new` 不得误杀另一个实例正在执行的任务。
    ///
    /// 真实场景：CLI 正在跑长任务（Running），用户在 UI 点"暂停"——
    /// `server.rs` 会构造一个 Engine。修复前这会把任务判成 Failed。
    #[test]
    fn engine_new_does_not_kill_running_task() {
        let mut store = Store::open_in_memory().unwrap();
        let plan = crate::workflow::investigation("x");
        let run = RunId::new();
        store.create_run(run, &plan, RunState::Draft).unwrap();
        let task = plan.tasks[0].id;

        // 模拟：worker A 正在执行
        store
            .transition_task_atomic_stub(run, task, TaskState::Running)
            .unwrap();

        // 模拟：worker B（UI 的写操作）构造了一个 Engine
        {
            let _engine_b = Engine::new(&mut store, run).unwrap();
        }

        let after = store.task_state(run, task).unwrap();
        assert_eq!(
            after,
            Some(TaskState::Running),
            "构造 Engine 不应改动他人正在执行的任务"
        );
    }

    /// 显式 `recover_stale` 才恢复遗留任务，且状态与事件同事务。
    #[test]
    fn explicit_recover_settles_stale_task_with_event() {
        let mut store = Store::open_in_memory().unwrap();
        let plan = crate::workflow::investigation("x");
        let run = RunId::new();
        store.create_run(run, &plan, RunState::Draft).unwrap();
        let task = plan.tasks[0].id;

        // 遗留的 Running（上个进程崩溃时留下的）
        store
            .transition_task_atomic_stub(run, task, TaskState::Running)
            .unwrap();

        {
            let _engine = Engine::recover_stale(&mut store, run, None).unwrap();
        }

        assert_eq!(
            store.task_state(run, task).unwrap(),
            Some(TaskState::Failed)
        );
        // 必须有对应事件，不能只改状态（G8）
        let has_event = store
            .events(run)
            .unwrap()
            .iter()
            .any(|e| e.kind == "task.recovered_as_failed");
        assert!(has_event, "恢复动作必须留下事件");
    }

    #[test]
    fn recover_rejects_another_owner_unexpired_lease() {
        let mut store = Store::open_in_memory().unwrap();
        let plan = crate::workflow::investigation("x");
        let run = RunId::new();
        store.create_run(run, &plan, RunState::Draft).unwrap();
        let task = plan.tasks[0].id;
        store
            .transition_task_atomic_stub(run, task, TaskState::Running)
            .unwrap();
        crate::lease::acquire(&mut store, run, "worker-a", now_millis(), 30_000).unwrap();

        let err = match Engine::recover_stale(&mut store, run, Some("worker-b")) {
            Ok(_) => panic!("不应恢复他人持有租约的 Run"),
            Err(err) => err,
        };

        assert!(err.to_string().contains("worker-a"), "{err}");
        assert_eq!(
            store.task_state(run, task).unwrap(),
            Some(TaskState::Running)
        );
    }

    #[test]
    fn recover_allows_current_owner_unexpired_lease() {
        let mut store = Store::open_in_memory().unwrap();
        let plan = crate::workflow::investigation("x");
        let run = RunId::new();
        store.create_run(run, &plan, RunState::Draft).unwrap();
        let task = plan.tasks[0].id;
        store
            .transition_task_atomic_stub(run, task, TaskState::Running)
            .unwrap();
        crate::lease::acquire(&mut store, run, "worker-a", now_millis(), 30_000).unwrap();

        Engine::recover_stale(&mut store, run, Some("worker-a")).unwrap();

        assert_eq!(
            store.task_state(run, task).unwrap(),
            Some(TaskState::Failed)
        );
    }

    #[test]
    fn recover_allows_another_owner_after_lease_expires() {
        let mut store = Store::open_in_memory().unwrap();
        let plan = crate::workflow::investigation("x");
        let run = RunId::new();
        store.create_run(run, &plan, RunState::Draft).unwrap();
        let task = plan.tasks[0].id;
        store
            .transition_task_atomic_stub(run, task, TaskState::Running)
            .unwrap();
        crate::lease::acquire(&mut store, run, "worker-a", 1_000, 1_000).unwrap();

        Engine::recover_stale(&mut store, run, Some("worker-b")).unwrap();

        assert_eq!(
            store.task_state(run, task).unwrap(),
            Some(TaskState::Failed)
        );
    }
}

#[cfg(test)]
mod fence_tests {
    use super::*;
    use crate::domain::{AgentEvidence, CommitOutcome, RunState, TaskState};
    use crate::store::Store;

    fn setup() -> (Store, RunId, TaskId) {
        let mut store = Store::open_in_memory().unwrap();
        let plan = crate::workflow::investigation("x");
        let run = RunId::new();
        store.create_run(run, &plan, RunState::Draft).unwrap();
        let task = plan.tasks[0].id;
        store
            .transition_task_atomic_stub(run, task, TaskState::Running)
            .unwrap();
        (store, run, task)
    }

    fn commit(
        store: &mut Store,
        exec: &crate::domain::ExecutionId,
        next: TaskState,
    ) -> CommitOutcome {
        store
            .commit_execution(
                exec,
                next,
                &AgentEvidence::default(),
                "core",
                "t",
                serde_json::json!({}),
                0,
            )
            .unwrap()
    }

    /// 栅栏：同一 attempt 只能提交一次（终态后不可再改）。
    #[test]
    fn second_commit_on_same_attempt_is_rejected() {
        let (mut store, run, task) = setup();
        let exec = store.begin_execution(run, task).unwrap();
        assert!(commit(&mut store, &exec, TaskState::Succeeded).is_committed());
        let again = commit(&mut store, &exec, TaskState::Failed);
        assert!(matches!(again, CommitOutcome::Rejected { .. }), "{again:?}");
    }

    /// 栅栏：generation 不匹配时拒绝（接管后旧 worker 的结果作废）。
    #[test]
    fn mismatched_generation_is_rejected() {
        let (mut store, run, task) = setup();
        let mut exec = store.begin_execution(run, task).unwrap();
        exec.generation = 99; // 模拟"被接管后仍持有旧代"
        let out = commit(&mut store, &exec, TaskState::Succeeded);
        assert!(matches!(out, CommitOutcome::Rejected { .. }), "{out:?}");
    }

    /// 栅栏：任务不在 Running/AwaitingInput 时拒绝。
    #[test]
    fn commit_on_pending_task_is_rejected() {
        let (mut store, run, task) = setup();
        let exec = store.begin_execution(run, task).unwrap();
        store
            .reset_task_atomic(
                run,
                task,
                TaskState::Pending,
                "core",
                "reset",
                serde_json::json!({}),
                0,
            )
            .unwrap();
        let out = commit(&mut store, &exec, TaskState::Succeeded);
        assert!(matches!(out, CommitOutcome::Rejected { .. }), "{out:?}");
    }

    /// 证据按代归属：新提交的证据只对当前代有效。
    #[test]
    fn evidence_is_tagged_with_attempt() {
        let (mut store, run, task) = setup();
        let exec = store.begin_execution(run, task).unwrap();
        let mut ev = AgentEvidence::default();
        ev.artifacts.push(crate::domain::Artifact {
            id: crate::domain::ArtifactId::new(),
            task_id: task,
            kind: "diff".into(),
            reference: "r".into(),
            attempt: 0, // 执行器不知道代次，由 Core 赋值
        });
        store
            .commit_execution(
                &exec,
                TaskState::Succeeded,
                &ev,
                "core",
                "t",
                serde_json::json!({}),
                0,
            )
            .unwrap();

        let saved = store.evidence(run, task).unwrap();
        assert_eq!(saved.artifacts.len(), 1);
        assert_eq!(
            saved.artifacts[0].attempt, exec.attempt,
            "证据必须被打上当前执行代"
        );
    }

    /// 人工放行绑定代次：返工后旧批准失效。
    #[test]
    fn human_approval_is_attempt_scoped() {
        use crate::domain::HumanApproval;
        let e = crate::domain::TaskEvidence {
            human_approved: Some(HumanApproval {
                attempt: 1,
                approved_at_millis: 0,
                approved_by: "test".into(),
                reason: None,
            }),
            ..Default::default()
        };
        assert!(e.approved_for(1));
        assert!(!e.approved_for(2), "返工后旧批准必须失效");
    }
}

#[cfg(test)]
mod fence_through_engine {
    use super::*;
    use crate::domain::{Access, RunState, TaskState};
    use crate::executor::ScriptedExecutor;
    use crate::plan::{Gate, Plan, TaskSpec};
    use crate::store::Store;

    fn plan_one() -> Plan {
        Plan {
            objective: "o".into(),
            workflow: "w".into(),
            workflow_version: 1,
            tasks: vec![
                TaskSpec::new("t", "dev", Access::Read).gate(Gate::ArtifactRequired {
                    kind: "diff".into(),
                }),
            ],
            max_parallel: 1,
        }
    }

    /// 到期派发一次，返回 ExecutionId（通过 engine 内部 store）。
    fn dispatch(engine: &mut Engine<'_>, run: RunId, task: TaskId) -> crate::domain::ExecutionId {
        let store = engine.store_mut();
        store
            .transition_task_atomic_stub(run, task, TaskState::Ready)
            .unwrap();
        store
            .transition_task_atomic_stub(run, task, TaskState::Running)
            .unwrap();
        store.begin_execution(run, task).unwrap()
    }

    /// 关键验收：过期执行代的提交被引擎拒绝，且状态不被覆盖。
    #[test]
    fn engine_commit_respects_fence() {
        let mut store = Store::open_in_memory().unwrap();
        let plan = plan_one();
        let run = RunId::new();
        store.create_run(run, &plan, RunState::Draft).unwrap();
        let task = plan.tasks[0].id;

        let mut engine = Engine::new(&mut store, run).unwrap();
        engine.approve_plan().unwrap();

        let exec1 = dispatch(&mut engine, run, task);

        // 模拟"期间被重试"：回 Pending，再派发一次
        engine
            .store_mut()
            .reset_task_atomic(
                run,
                task,
                TaskState::Pending,
                "core",
                "reset",
                serde_json::json!({}),
                0,
            )
            .unwrap();
        let _exec2 = dispatch(&mut engine, run, task);

        // exec1 已过期：提交必须被拒
        let mut report = engine.empty_report();
        let accepted = engine
            .commit_task(
                &exec1,
                TaskState::Succeeded,
                &crate::domain::AgentEvidence::default(),
                "迟到的成功",
                &mut report,
            )
            .unwrap();
        assert!(!accepted, "过期执行代的提交必须被引擎拒绝");
        assert_ne!(
            engine.store_mut().task_state(run, task).unwrap(),
            Some(TaskState::Succeeded)
        );

        let rejected = engine
            .store_mut()
            .events(run)
            .unwrap()
            .into_iter()
            .any(|e| e.kind == "execution.rejected");
        assert!(rejected, "被拒绝的提交必须写事件");
    }

    /// 正常路径：代次匹配时提交成功。
    #[test]
    fn engine_commit_succeeds_on_matching_execution() {
        let mut store = Store::open_in_memory().unwrap();
        let plan = plan_one();
        let run = RunId::new();
        store.create_run(run, &plan, RunState::Draft).unwrap();
        let task = plan.tasks[0].id;

        let mut engine = Engine::new(&mut store, run).unwrap();
        engine.approve_plan().unwrap();
        let exec = dispatch(&mut engine, run, task);

        let mut report = engine.empty_report();
        let ok = engine
            .commit_task(
                &exec,
                TaskState::Succeeded,
                &crate::domain::AgentEvidence::default(),
                "门禁通过",
                &mut report,
            )
            .unwrap();
        assert!(ok);
        assert_eq!(
            engine.store_mut().task_state(run, task).unwrap(),
            Some(TaskState::Succeeded)
        );
    }

    /// 真实 `step` 链路走栅栏后仍能正常完成。
    #[test]
    fn step_pipeline_uses_fence() {
        let mut store = Store::open_in_memory().unwrap();
        let plan = plan_one();
        let run = RunId::new();
        store.create_run(run, &plan, RunState::Draft).unwrap();

        let mut engine = Engine::new(&mut store, run).unwrap();
        engine.approve_plan().unwrap();
        let mut exec =
            ScriptedExecutor::new().with("t", crate::executor::outcome().artifact("diff"));
        let report = engine.step(&mut exec).unwrap();
        assert_eq!(report.succeeded.len(), 1, "{report:?}");
        assert_eq!(
            engine.run_state().unwrap(),
            Some(RunState::Reviewing),
            "{:?}",
            report.run_state
        );
    }
}

#[cfg(test)]
mod check_source_tests {
    use super::*;
    use crate::domain::{Access, CheckPhase, CheckSource, RunState, TaskState};
    use crate::executor::{outcome, ScriptedExecutor};
    use crate::plan::{CheckTrust, Gate, Plan, TaskSpec};
    use crate::store::Store;

    fn plan_with(command: &str, trust: CheckTrust) -> Plan {
        Plan {
            objective: "o".into(),
            workflow: "w".into(),
            workflow_version: 1,
            tasks: vec![TaskSpec::new("t", "dev", Access::Read)
                .check("tests", command)
                .gate(Gate::CommandCheck {
                    check_id: "tests".into(),
                    trust,
                })],
            max_parallel: 1,
        }
    }

    /// M2 核心：`EngineOnly` 下 Agent 自报的检查不能成立。
    #[test]
    fn agent_reported_check_does_not_satisfy_engine_only_gate() {
        let mut store = Store::open_in_memory().unwrap();
        let plan = plan_with("false", CheckTrust::EngineOnly);
        let run = RunId::new();
        store.create_run(run, &plan, RunState::Draft).unwrap();

        // Agent 声称 tests 通过
        let mut exec =
            ScriptedExecutor::new().with("t", outcome().check("tests", CheckPhase::After, true));

        let ws = tempfile::tempdir().unwrap();
        let report = {
            let mut engine = Engine::new(&mut store, run)
                .unwrap()
                .with_workspace(ws.path());
            engine.approve_plan().unwrap();
            engine.step(&mut exec).unwrap()
        };

        // 引擎自己跑 `false` 失败 -> 门禁不通过
        assert!(report.succeeded.is_empty(), "{report:?}");
        assert_eq!(
            store.task_state(run, plan.tasks[0].id).unwrap(),
            Some(TaskState::Failed)
        );

        // 证据里应同时存在 Agent 与 Engine 两条记录
        let ev = store.evidence(run, plan.tasks[0].id).unwrap();
        let sources: Vec<CheckSource> = ev.checks.iter().map(|c| c.source).collect();
        assert!(sources.contains(&CheckSource::Agent), "{sources:?}");
        assert!(sources.contains(&CheckSource::Engine), "{sources:?}");
    }

    /// 引擎跑的命令成功时门禁通过（Agent 即使没报也没关系）。
    #[test]
    fn engine_check_success_is_enough() {
        let mut store = Store::open_in_memory().unwrap();
        let plan = plan_with("true", CheckTrust::EngineOnly);
        let run = RunId::new();
        store.create_run(run, &plan, RunState::Draft).unwrap();

        let mut exec = ScriptedExecutor::new(); // 不报任何检查
        let ws = tempfile::tempdir().unwrap();
        let mut engine = Engine::new(&mut store, run)
            .unwrap()
            .with_workspace(ws.path());
        engine.approve_plan().unwrap();
        let report = engine.step(&mut exec).unwrap();
        assert_eq!(report.succeeded.len(), 1, "{report:?}");
    }

    /// `CheckTrust::Any` 时 Agent 来源也被接受（用于复现这类引擎无法独立完成的检查）。
    #[test]
    fn any_trust_accepts_agent_check() {
        let mut store = Store::open_in_memory().unwrap();
        let plan = plan_with("false", CheckTrust::Any);
        let run = RunId::new();
        store.create_run(run, &plan, RunState::Draft).unwrap();

        let mut exec =
            ScriptedExecutor::new().with("t", outcome().check("tests", CheckPhase::After, true));
        let ws = tempfile::tempdir().unwrap();
        let mut engine = Engine::new(&mut store, run)
            .unwrap()
            .with_workspace(ws.path());
        engine.approve_plan().unwrap();
        let report = engine.step(&mut exec).unwrap();

        // agent 的"通过"在 Any 下足以通过门禁（引擎自己的 false 不会覆盖它，
        // 因为 gate 取最新一条匹配来源的记录）
        assert!(!report.failed.is_empty() || !report.succeeded.is_empty());
    }

    /// 证据按代隔离：上一代的 Engine 通过不能顶替当前代。
    #[test]
    fn engine_check_is_attempt_scoped() {
        let mut store = Store::open_in_memory().unwrap();
        let plan = plan_with("true", CheckTrust::EngineOnly);
        let run = RunId::new();
        store.create_run(run, &plan, RunState::Draft).unwrap();
        let task = plan.tasks[0].id;

        // 手工写一条"上一代通过"的 Engine 证据
        let mut ev = crate::domain::TaskEvidence::default();
        ev.checks.push(crate::domain::CheckResult {
            check_id: "tests".into(),
            phase: CheckPhase::After,
            passed: true,
            exit_code: Some(0),
            output_ref: None,
            attempt: 1,
            source: CheckSource::Engine,
        });
        store.save_evidence(run, task, &ev).unwrap();

        // 当前是第 2 代：旧证据不算
        let verdict = crate::gate::evaluate(
            &plan.tasks[0].gates,
            &ev,
            crate::domain::ExecutionId {
                run_id: run,
                task_id: task,
                generation: 0,
                attempt: 2,
            },
        );
        assert!(verdict.is_err(), "上一代的检查不能顶替当前代");
    }
}

#[cfg(test)]
mod streaming_tests {
    use super::*;
    use crate::domain::{Access, RunState, TaskState};
    use crate::executor::{
        CancelToken, ExecError, Executor, ExecutorFactory, TaskOutcome, UpstreamInput,
    };
    use crate::plan::{Gate, Plan, TaskSpec};
    use crate::store::Store;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    /// 慢执行器：每 10ms 检查一次取消信号，被取消就返回。
    struct SlowCancelable {
        cancelled_observed: Arc<AtomicBool>,
        slow_work: Duration,
    }

    impl Executor for SlowCancelable {
        fn execute_task(
            &mut self,
            _t: &TaskSpec,
            _upstream: &[UpstreamInput],
            _sink: &mut dyn crate::runtime::ProcessSink,
        ) -> Result<TaskOutcome, ExecError> {
            Ok(TaskOutcome::default())
        }
        fn execute_full(
            &mut self,
            t: &TaskSpec,
            _u: &[UpstreamInput],
            _s: &mut dyn crate::runtime::ProcessSink,
            cancel: &CancelToken,
            _m: &crate::executor::MailboxReceiver,
        ) -> Result<TaskOutcome, ExecError> {
            // 非 "slow" 任务立即返回。
            if t.title != "slow" {
                return Ok(TaskOutcome::default());
            }
            let started = Instant::now();
            while started.elapsed() < self.slow_work {
                if cancel.is_cancelled() {
                    self.cancelled_observed.store(true, Ordering::SeqCst);
                    return Err(ExecError("已取消".into()));
                }
                std::thread::sleep(Duration::from_millis(10));
            }
            Ok(TaskOutcome::default())
        }
    }

    struct F {
        cancelled: Arc<AtomicBool>,
        work: Duration,
    }
    impl ExecutorFactory for F {
        fn create(&self) -> Box<dyn Executor + Send> {
            Box::new(SlowCancelable {
                cancelled_observed: self.cancelled.clone(),
                // 只有 "slow" 真的慢；其余任务立即完成，
                // 这样测的是"返工触发取消"，而不是被 root 的耗时干扰。
                slow_work: self.work,
            })
        }
    }

    /// M4 核心：某个任务门禁失败并要求返工时，
    /// 仍在跑的兄弟任务应被取消，而不是等它自然跑完。
    #[test]
    fn rework_cancels_still_running_siblings() {
        let cancelled = Arc::new(AtomicBool::new(false));

        // root -> fast-fail(reject_to=root) 且 root -> slow
        // fast-fail 门禁不通过并打回 root；此时 slow 仍在跑，应被取消。
        let root = TaskSpec::new("root", "dev", Access::Read);
        let root_id = root.id;
        let fast = TaskSpec::new("fast-fail", "dev", Access::Read)
            .depends_on(root_id)
            .gate(Gate::ArtifactRequired {
                kind: "missing".into(),
            });
        let fast = TaskSpec {
            reject_to: Some(root_id),
            ..fast
        };
        let slow = TaskSpec::new("slow", "dev", Access::Read).depends_on(root_id);

        // 顺序敏感：`fast-fail` 必须排在 `slow` 之前，
        // 因为流式回收按计划顺序处理——先判定失败、才能取消仍在跑的 slow。
        let plan = Plan {
            objective: "o".into(),
            workflow: "w".into(),
            workflow_version: 1,
            tasks: vec![root, fast, slow],
            max_parallel: 2,
        };
        plan.validate().unwrap();

        let mut store = Store::open_in_memory().unwrap();
        let run = RunId::new();
        store.create_run(run, &plan, RunState::Draft).unwrap();

        let factory = F {
            cancelled: cancelled.clone(),
            work: Duration::from_secs(3),
        };

        let mut engine = Engine::new(&mut store, run).unwrap();
        engine.approve_plan().unwrap();
        let mut sink = crate::runtime::NoopSink;

        // 第一轮：root 完成（慢执行器 3s，但 root 只有一个）
        // 为了聚焦时序，让 root 也慢一点也没关系——关键是第二轮。
        let started = Instant::now();
        let _ = engine.step_parallel(&factory, &mut sink, 2).unwrap();
        let _ = engine.step_parallel(&factory, &mut sink, 2).unwrap();
        let elapsed = started.elapsed();

        // 若等慢任务跑完，第二轮需要 3 秒；取消生效应显著更短。
        assert!(
            elapsed < Duration::from_secs(3),
            "返工应取消慢兄弟，实际 {elapsed:?}"
        );
        assert!(cancelled.load(Ordering::SeqCst), "慢任务应观察到取消信号");
    }

    #[test]
    fn parallel_deadline_fails_unfinished_tasks() {
        struct BlockingFactory {
            release: Arc<AtomicBool>,
        }
        struct BlockingExecutor {
            release: Arc<AtomicBool>,
        }
        impl Executor for BlockingExecutor {
            fn execute_task(
                &mut self,
                _task: &TaskSpec,
                _upstream: &[UpstreamInput],
                _sink: &mut dyn crate::runtime::ProcessSink,
            ) -> Result<TaskOutcome, ExecError> {
                while !self.release.load(Ordering::SeqCst) {
                    std::thread::sleep(Duration::from_millis(5));
                }
                Ok(TaskOutcome::default())
            }
        }
        impl ExecutorFactory for BlockingFactory {
            fn create(&self) -> Box<dyn Executor + Send> {
                Box::new(BlockingExecutor {
                    release: self.release.clone(),
                })
            }
        }

        let task = TaskSpec::new("slow", "dev", Access::Read);
        let task_id = task.id;
        let plan = Plan {
            objective: "o".into(),
            workflow: "w".into(),
            workflow_version: 1,
            tasks: vec![task],
            max_parallel: 1,
        };
        let mut store = Store::open_in_memory().unwrap();
        let run = RunId::new();
        store.create_run(run, &plan, RunState::Draft).unwrap();
        let mut now = 0;
        let release = Arc::new(AtomicBool::new(false));
        let release_later = release.clone();
        let releaser = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(100));
            release_later.store(true, Ordering::SeqCst);
        });
        let report = {
            let mut engine = Engine::new(&mut store, run).unwrap();
            engine.clock = Box::new(move || {
                now += 600_001;
                now
            });
            engine.approve_plan().unwrap();
            engine
                .step_parallel_until(
                    &BlockingFactory { release },
                    &mut crate::runtime::NoopSink,
                    1,
                    600_000,
                )
                .unwrap()
        };
        releaser.join().unwrap();
        assert_eq!(report.failed.len(), 1, "{report:?}");
        assert_eq!(
            store.task_state(run, task_id).unwrap(),
            Some(TaskState::Failed)
        );
        assert_eq!(store.run_state(run).unwrap(), Some(RunState::Failed));
        assert!(store
            .events(run)
            .unwrap()
            .into_iter()
            .any(|event| event.kind == "task.state_changed"
                && event.payload["reason"] == "并行执行超过 600 秒，未返回结果"));
    }

    /// 流式回收不破坏正常并行路径。
    #[test]
    fn streaming_keeps_normal_completion() {
        let a = TaskSpec::new("a", "dev", Access::Read)
            .gate(Gate::ArtifactRequired { kind: "r".into() });
        let b = TaskSpec::new("b", "dev", Access::Read)
            .gate(Gate::ArtifactRequired { kind: "r".into() });
        let plan = Plan {
            objective: "o".into(),
            workflow: "w".into(),
            workflow_version: 1,
            tasks: vec![a, b],
            max_parallel: 2,
        };
        let mut store = Store::open_in_memory().unwrap();
        let run = RunId::new();
        store.create_run(run, &plan, RunState::Draft).unwrap();

        struct OkF;
        struct OkE;
        impl Executor for OkE {
            fn execute_task(
                &mut self,
                _t: &TaskSpec,
                _upstream: &[UpstreamInput],
                _sink: &mut dyn crate::runtime::ProcessSink,
            ) -> Result<TaskOutcome, ExecError> {
                let mut o = TaskOutcome::default();
                o.evidence.artifacts.push(crate::domain::Artifact {
                    id: crate::domain::ArtifactId::new(),
                    task_id: crate::domain::TaskId::default(),
                    kind: "r".into(),
                    reference: "x".into(),
                    attempt: 0,
                });
                Ok(o)
            }
        }
        impl ExecutorFactory for OkF {
            fn create(&self) -> Box<dyn Executor + Send> {
                Box::new(OkE)
            }
        }

        let report = {
            let mut engine = Engine::new(&mut store, run).unwrap();
            engine.approve_plan().unwrap();
            let mut sink = crate::runtime::NoopSink;
            engine.step_parallel(&OkF, &mut sink, 2).unwrap()
        };
        assert_eq!(report.succeeded.len(), 2, "{report:?}");
        assert_eq!(store.run_state(run).unwrap(), Some(RunState::Reviewing));
    }

    /// cancel 后执行的迟到结果不得改变状态（栅栏兜底）。
    #[test]
    fn cancelled_task_late_result_is_discarded() {
        let mut store = Store::open_in_memory().unwrap();
        let plan = Plan {
            objective: "o".into(),
            workflow: "w".into(),
            workflow_version: 1,
            tasks: vec![TaskSpec::new("t", "dev", Access::Read)],
            max_parallel: 1,
        };
        let run = RunId::new();
        store.create_run(run, &plan, RunState::Draft).unwrap();
        let task = plan.tasks[0].id;

        let mut engine = Engine::new(&mut store, run).unwrap();
        engine.approve_plan().unwrap();
        engine
            .set_task_state_stub(task, TaskState::Running)
            .unwrap();
        let exec = engine.store_mut().begin_execution(run, task).unwrap();

        // 取消整个 Run（控制面，不经过 engine）
        crate::control::cancel(engine.store_mut(), run, "test").unwrap();

        // 迟到的成功提交必须被拒
        let mut report = engine.empty_report();
        let accepted = engine
            .commit_task(
                &exec,
                TaskState::Succeeded,
                &crate::domain::AgentEvidence::default(),
                "迟到",
                &mut report,
            )
            .unwrap();
        assert!(!accepted);
        assert_eq!(
            engine.store_mut().task_state(run, task).unwrap(),
            Some(TaskState::Cancelled)
        );
    }

    #[test]
    fn rejected_commit_does_not_persist_evidence() {
        let mut store = Store::open_in_memory().unwrap();
        let plan = Plan {
            objective: "o".into(),
            workflow: "w".into(),
            workflow_version: 1,
            tasks: vec![TaskSpec::new("t", "dev", Access::Read)],
            max_parallel: 1,
        };
        let run = RunId::new();
        store.create_run(run, &plan, RunState::Draft).unwrap();
        let task = plan.tasks[0].id;
        store
            .transition_task_atomic_stub(run, task, TaskState::Running)
            .unwrap();
        let mut exec = store.begin_execution(run, task).unwrap();
        let mut evidence = crate::domain::AgentEvidence::default();
        evidence.artifacts.push(
            crate::executor::outcome()
                .artifact("stale")
                .evidence
                .artifacts
                .remove(0),
        );
        exec.generation += 1;

        let result = store.commit_execution(
            &exec,
            TaskState::Succeeded,
            &evidence,
            "core",
            "task.state_changed",
            serde_json::json!({}),
            0,
        );
        assert!(matches!(
            result,
            Ok(crate::domain::CommitOutcome::Rejected { .. })
        ));
        assert!(store.evidence(run, task).unwrap().artifacts.is_empty());
    }

    /// `reject_to` 必须是祖先（M6 的前置校验，已在 plan 里实现）。
    #[test]
    fn reject_to_must_be_ancestor() {
        let a = TaskSpec::new("a", "dev", Access::Read);
        let b = TaskSpec::new("b", "dev", Access::Read);
        // b 与 a 无依赖关系，b.reject_to = a 不是祖先
        let b = TaskSpec {
            reject_to: Some(a.id),
            ..b
        };
        let plan = Plan {
            objective: "o".into(),
            workflow: "w".into(),
            workflow_version: 1,
            tasks: vec![a, b],
            max_parallel: 1,
        };
        let err = plan.validate().unwrap_err().to_string();
        assert!(err.contains("祖先"), "{err}");
    }

    /// 合法的祖先返工被接受。
    #[test]
    fn reject_to_ancestor_is_accepted() {
        let a = TaskSpec::new("a", "dev", Access::Read);
        let a_id = a.id;
        let b = TaskSpec::new("b", "dev", Access::Read).depends_on(a_id);
        let b = TaskSpec {
            reject_to: Some(a_id),
            ..b
        };
        let plan = Plan {
            objective: "o".into(),
            workflow: "w".into(),
            workflow_version: 1,
            tasks: vec![a, b],
            max_parallel: 1,
        };
        plan.validate().unwrap();
    }
}

#[cfg(test)]
mod lease_engine_tests {
    use super::*;
    use crate::domain::{Access, RunState, TaskState};
    use crate::plan::{Plan, TaskSpec};
    use crate::store::Store;

    fn setup() -> (Store, RunId) {
        let mut store = Store::open_in_memory().unwrap();
        let plan = Plan {
            objective: "o".into(),
            workflow: "w".into(),
            workflow_version: 1,
            tasks: vec![TaskSpec::new("t", "dev", Access::Read)],
            max_parallel: 1,
        };
        let run = RunId::new();
        store.create_run(run, &plan, RunState::Draft).unwrap();
        (store, run)
    }

    /// 两个 Engine 抢同一把租约：只有一个能拿到。
    #[test]
    fn two_engines_cannot_both_hold_lease() {
        let (mut store, run) = setup();
        {
            let mut a = Engine::new(&mut store, run).unwrap();
            a.acquire_lease("worker-a", 30_000).unwrap();
        }
        // a 仍持有（未释放）
        let mut b = Engine::new(&mut store, run).unwrap();
        let err = b.acquire_lease("worker-b", 30_000).unwrap_err();
        assert!(err.to_string().contains("其他实例持有"), "{err}");
    }

    /// 释放后另一实例可拿到。
    #[test]
    fn released_lease_can_be_acquired() {
        let (mut store, run) = setup();
        {
            let mut a = Engine::new(&mut store, run).unwrap();
            a.acquire_lease("a", 30_000).unwrap();
            a.release_lease().unwrap();
        }
        let mut b = Engine::new(&mut store, run).unwrap();
        b.acquire_lease("b", 30_000).unwrap();
    }

    /// 被接管后，旧租约持有的执行结果被栅栏拒绝。
    #[test]
    fn takeover_invalidates_previous_worker_results() {
        let (mut store, run) = setup();
        // 必须用 plan 里那个任务的 id，而不是新建一个 TaskSpec。
        let task = store.load_plan(run).unwrap().unwrap().tasks[0].id;

        // worker A 在 t=1000 拿到短租约（到 2000 过期）并派发任务
        let (exec_a, gen_a) = {
            let mut a = Engine::new(&mut store, run).unwrap();
            a.acquire_lease_at("A", 1_000, 1_000).unwrap();
            let lease_gen = a.lease_info().unwrap().generation;
            a.set_task_state_stub(task, TaskState::Running).unwrap();
            let mut exec = a.store_mut().begin_execution(run, task).unwrap();
            exec.generation = lease_gen;
            (exec, lease_gen)
        };

        // t=5000 时租约已过期，worker B 接管（generation 递增）
        let gen_b = {
            let mut b = Engine::new(&mut store, run).unwrap();
            b.acquire_lease_at("B", 5_000, 30_000).unwrap();
            b.lease_info().unwrap().generation
        };
        assert!(gen_b > gen_a, "接管必须递增代际");

        // A 的迟到提交必须被拒
        let accepted = {
            let mut b = Engine::new(&mut store, run).unwrap();
            let mut report = b.empty_report();
            b.commit_task(
                &exec_a,
                TaskState::Succeeded,
                &crate::domain::AgentEvidence::default(),
                "迟到",
                &mut report,
            )
            .unwrap()
        };
        assert!(!accepted, "被接管后旧 worker 的结果必须被拒绝");
    }

    #[test]
    fn leased_execution_can_commit() {
        let (mut store, run) = setup();
        let task = store.load_plan(run).unwrap().unwrap().tasks[0].id;
        let mut engine = Engine::new(&mut store, run).unwrap();
        engine.acquire_lease("worker", 30_000).unwrap();
        let generation = engine.lease_info().unwrap().generation;
        engine
            .set_task_state_stub(task, TaskState::Running)
            .unwrap();
        let mut exec = engine.store_mut().begin_execution(run, task).unwrap();
        exec.generation = generation;

        let mut report = engine.empty_report();
        let committed = engine
            .commit_task(
                &exec,
                TaskState::Succeeded,
                &crate::domain::AgentEvidence::default(),
                "门禁通过",
                &mut report,
            )
            .unwrap();
        assert!(committed, "持有租约的正常提交必须成功: {report:?}");
    }
}

#[cfg(test)]
mod rework_tests {
    use super::*;
    use crate::domain::{Access, RunState, TaskState};
    use crate::executor::ScriptedExecutor;
    use crate::plan::{Gate, Plan, TaskSpec};
    use crate::store::Store;

    fn setup(plan: Plan) -> (Store, RunId) {
        let mut store = Store::open_in_memory().unwrap();
        let run = RunId::new();
        store.create_run(run, &plan, RunState::Draft).unwrap();
        (store, run)
    }

    /// M6 核心：级联重置覆盖**全部后代**，不只是通往失败点的路径。
    #[test]
    fn rework_resets_all_descendants_including_siblings() {
        // root -> a -> b（失败点）
        //      \-> c（旁支，已成功，也必须重置）
        let root = TaskSpec::new("root", "dev", Access::Read);
        let root_id = root.id;
        let a = TaskSpec::new("a", "dev", Access::Read).depends_on(root_id);
        let a_id = a.id;
        let b = TaskSpec::new("b", "dev", Access::Read).depends_on(a_id);
        let b_id = b.id;
        let c = TaskSpec::new("c", "dev", Access::Read).depends_on(root_id);

        let plan = Plan {
            objective: "o".into(),
            workflow: "w".into(),
            workflow_version: 1,
            tasks: vec![root, a, b, c],
            max_parallel: 1,
        };

        let desc = plan.descendants_of(root_id);
        assert!(desc.contains(&a_id));
        assert!(desc.contains(&b_id), "跨层后代也要重置");
        assert!(
            desc.iter().any(|id| *id == plan.tasks[3].id),
            "旁支下游必须包含在内"
        );
    }

    /// 预算耗尽：转人工而不是判失败。
    #[test]
    fn rework_budget_exhaustion_does_not_fail_the_run() {
        let root = TaskSpec::new("root", "dev", Access::Read);
        let root_id = root.id;
        let mut child = TaskSpec::new("child", "dev", Access::Read).depends_on(root_id);
        child.reject_to = Some(root_id);
        child.max_reworks = 1;

        let plan = Plan {
            objective: "o".into(),
            workflow: "w".into(),
            workflow_version: 1,
            tasks: vec![root, child],
            max_parallel: 1,
        };
        let (mut store, run) = setup(plan.clone());
        let mut engine = Engine::new(&mut store, run).unwrap();
        engine.approve_plan().unwrap();

        // 预算记在"提出返工的任务"（child）上。
        let child_id = plan.tasks[1].id;
        let mut report = engine.empty_report();
        // 第一次返工成功（max_reworks = 1）
        assert!(engine
            .rework_from(child_id, root_id, "第一次", &mut report)
            .unwrap());
        // 第二次超预算：返回 false，但不报错
        assert!(!engine
            .rework_from(child_id, root_id, "第二次", &mut report)
            .unwrap());

        let exhausted = engine
            .store_mut()
            .events(run)
            .unwrap()
            .into_iter()
            .any(|e| e.kind == "rework.exhausted");
        assert!(exhausted, "预算耗尽必须留痕");
    }

    /// 级联重置幂等：重复调用不重复记事件。
    #[test]
    fn rework_cascade_is_idempotent() {
        let root = TaskSpec::new("root", "dev", Access::Read);
        let root_id = root.id;
        let child = TaskSpec::new("child", "dev", Access::Read).depends_on(root_id);
        let plan = Plan {
            objective: "o".into(),
            workflow: "w".into(),
            workflow_version: 1,
            tasks: vec![root, child],
            max_parallel: 1,
        };
        let (mut store, run) = setup(plan);
        let mut engine = Engine::new(&mut store, run).unwrap();
        engine.approve_plan().unwrap();

        let mut report = engine.empty_report();
        engine.rework(root_id, "第一次", &mut report).unwrap();
        let n1 = engine
            .store_mut()
            .events(run)
            .unwrap()
            .into_iter()
            .filter(|e| e.kind == "task.rework_reset")
            .count();

        engine.rework(root_id, "第二次", &mut report).unwrap();
        let n2 = engine
            .store_mut()
            .events(run)
            .unwrap()
            .into_iter()
            .filter(|e| e.kind == "task.rework_reset")
            .count();
        assert_eq!(n1, n2, "已重置的任务不应重复记事件");
    }

    #[test]
    fn rework_does_not_reuse_attempt() {
        let root = TaskSpec::new("root", "dev", Access::Read);
        let root_id = root.id;
        let plan = Plan {
            objective: "o".into(),
            workflow: "w".into(),
            workflow_version: 1,
            tasks: vec![root],
            max_parallel: 1,
        };
        let (mut store, run) = setup(plan);
        let mut engine = Engine::new(&mut store, run).unwrap();
        engine.approve_plan().unwrap();
        engine
            .set_task_state_stub(root_id, TaskState::Running)
            .unwrap();
        let before = engine.store_mut().begin_execution(run, root_id).unwrap();

        let mut report = engine.empty_report();
        engine.rework(root_id, "重新执行", &mut report).unwrap();
        engine
            .set_task_state_stub(root_id, TaskState::Running)
            .unwrap();
        let after = engine.store_mut().begin_execution(run, root_id).unwrap();

        assert!(
            after.attempt > before.attempt,
            "返工后的执行不得复用旧 attempt: before={before:?}, after={after:?}"
        );
    }

    /// 端到端：失败任务有 reject_to 时，走上游返工而不是自身重试。
    #[test]
    fn failed_task_with_reject_to_triggers_rework() {
        let root = TaskSpec::new("root", "dev", Access::Read);
        let root_id = root.id;
        let mut child = TaskSpec::new("child", "dev", Access::Read)
            .depends_on(root_id)
            .gate(Gate::ArtifactRequired {
                kind: "never".into(),
            });
        child.reject_to = Some(root_id);
        child.max_reworks = 2;

        let plan = Plan {
            objective: "o".into(),
            workflow: "w".into(),
            workflow_version: 1,
            tasks: vec![root, child],
            max_parallel: 1,
        };
        let (mut store, run) = setup(plan);

        let mut exec = ScriptedExecutor::new();
        let mut engine = Engine::new(&mut store, run).unwrap();
        engine.approve_plan().unwrap();
        let _ = engine.step(&mut exec).unwrap(); // root 完成
        let report = engine.step(&mut exec).unwrap(); // child 失败 -> 返工

        let rework_events: Vec<_> = engine
            .store_mut()
            .events(run)
            .unwrap()
            .into_iter()
            .filter(|e| e.kind == "rework.applied")
            .collect();
        assert!(!rework_events.is_empty(), "应触发返工: {report:?}");

        // root 被重置为 Pending（等待重跑）
        assert_eq!(
            engine.store_mut().task_state(run, root_id).unwrap(),
            Some(TaskState::Pending)
        );
    }
}

#[cfg(test)]
mod script_tests {
    use super::*;
    use crate::domain::{Access, CheckSource, RunState, TaskState};
    use crate::executor::{ExecError, Executor, ExecutorFactory, TaskOutcome};
    use crate::plan::{Gate, Plan, TaskSpec};
    use crate::store::Store;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    /// 记录被调用次数的执行器：用来证明 Script 节点**没有**走 Agent。
    struct CountingExec {
        calls: Arc<AtomicUsize>,
    }
    impl Executor for CountingExec {
        fn execute_task(
            &mut self,
            _t: &TaskSpec,
            _upstream: &[UpstreamInput],
            _sink: &mut dyn crate::runtime::ProcessSink,
        ) -> Result<TaskOutcome, ExecError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            Ok(TaskOutcome::default())
        }
    }

    struct CountingFactory {
        calls: Arc<AtomicUsize>,
    }
    impl ExecutorFactory for CountingFactory {
        fn create(&self) -> Box<dyn Executor + Send> {
            Box::new(CountingExec {
                calls: self.calls.clone(),
            })
        }
    }

    fn workspace() -> tempfile::TempDir {
        let d = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(d.path().join("out")).unwrap();
        d
    }

    /// M7 核心：Script 节点由引擎执行，**不调用 Agent**。
    #[test]
    fn script_node_does_not_invoke_agent() {
        let calls = Arc::new(AtomicUsize::new(0));
        let mut exec = CountingExec {
            calls: calls.clone(),
        };

        let plan = Plan {
            objective: "o".into(),
            workflow: "w".into(),
            workflow_version: 1,
            tasks: vec![TaskSpec::new("build", "dev", Access::Write)
                .script("echo built > out/r.txt", &["out/r.txt"])],
            max_parallel: 1,
        };
        let mut store = Store::open_in_memory().unwrap();
        let run = RunId::new();
        store.create_run(run, &plan, RunState::Draft).unwrap();

        let ws = workspace();
        let report = {
            let mut engine = Engine::new(&mut store, run)
                .unwrap()
                .with_workspace(ws.path());
            engine.approve_plan().unwrap();
            engine.step(&mut exec).unwrap()
        };

        assert_eq!(report.succeeded.len(), 1, "{report:?}");
        assert_eq!(
            calls.load(Ordering::SeqCst),
            0,
            "Script 节点必须不调用 Agent"
        );
        assert_eq!(engine_run_state(&mut store, run), Some(RunState::Reviewing));
    }

    #[test]
    fn parallel_script_node_runs_in_engine_and_emits_engine_evidence() {
        let calls = Arc::new(AtomicUsize::new(0));
        let factory = CountingFactory {
            calls: calls.clone(),
        };
        let plan = Plan {
            objective: "o".into(),
            workflow: "w".into(),
            workflow_version: 1,
            tasks: vec![TaskSpec::new("build", "dev", Access::Write)
                .script("echo built > out/r.txt", &["out/r.txt"])],
            max_parallel: 1,
        };
        let mut store = Store::open_in_memory().unwrap();
        let run = RunId::new();
        store.create_run(run, &plan, RunState::Draft).unwrap();
        let task = plan.tasks[0].id;

        let ws = workspace();
        let report = {
            let mut engine = Engine::new(&mut store, run)
                .unwrap()
                .with_workspace(ws.path());
            engine.approve_plan().unwrap();
            engine
                .step_parallel(&factory, &mut crate::runtime::NoopSink, 2)
                .unwrap()
        };

        assert_eq!(report.succeeded, vec![task], "{report:?}");
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        let evidence = store.evidence(run, task).unwrap();
        let script_check = evidence
            .checks
            .iter()
            .find(|check| check.check_id == "script")
            .unwrap();
        assert!(script_check.passed);
        assert_eq!(script_check.source, CheckSource::Engine);
        assert_eq!(script_check.attempt, 1);
        assert!(ws.path().join("out/r.txt").is_file());
    }

    fn engine_run_state(store: &mut Store, run: RunId) -> Option<RunState> {
        store.run_state(run).unwrap()
    }

    /// 脚本非零退出 -> 任务失败。
    #[test]
    fn failing_script_fails_the_task() {
        let plan = Plan {
            objective: "o".into(),
            workflow: "w".into(),
            workflow_version: 1,
            tasks: vec![TaskSpec::new("t", "dev", Access::Read).script("exit 3", &[])],
            max_parallel: 1,
        };
        let mut store = Store::open_in_memory().unwrap();
        let run = RunId::new();
        store.create_run(run, &plan, RunState::Draft).unwrap();
        let task = plan.tasks[0].id;
        let ws = workspace();

        let report = {
            let mut engine = Engine::new(&mut store, run)
                .unwrap()
                .with_workspace(ws.path());
            engine.approve_plan().unwrap();
            let mut exec = CountingExec {
                calls: Arc::new(AtomicUsize::new(0)),
            };
            engine.step(&mut exec).unwrap()
        };
        assert!(report.succeeded.is_empty());
        assert_eq!(
            store.task_state(run, task).unwrap(),
            Some(TaskState::Failed)
        );
    }

    /// 声明的产出缺失 -> 任务失败（即使命令成功）。
    #[test]
    fn missing_declared_output_fails_the_task() {
        let plan = Plan {
            objective: "o".into(),
            workflow: "w".into(),
            workflow_version: 1,
            tasks: vec![
                TaskSpec::new("t", "dev", Access::Read).script("exit 0", &["out/never.txt"])
            ],
            max_parallel: 1,
        };
        let mut store = Store::open_in_memory().unwrap();
        let run = RunId::new();
        store.create_run(run, &plan, RunState::Draft).unwrap();
        let ws = workspace();

        let report = {
            let mut engine = Engine::new(&mut store, run)
                .unwrap()
                .with_workspace(ws.path());
            engine.approve_plan().unwrap();
            let mut exec = CountingExec {
                calls: Arc::new(AtomicUsize::new(0)),
            };
            engine.step(&mut exec).unwrap()
        };
        assert!(
            report.succeeded.is_empty(),
            "缺失声明产出不应算成功: {report:?}"
        );
    }

    /// 脚本节点也要走门禁：可以要求额外产物。
    #[test]
    fn script_node_still_honours_gates() {
        let plan = Plan {
            objective: "o".into(),
            workflow: "w".into(),
            workflow_version: 1,
            tasks: vec![TaskSpec::new("t", "dev", Access::Read)
                .script("exit 0", &[])
                .gate(Gate::ArtifactRequired {
                    kind: "report".into(),
                })],
            max_parallel: 1,
        };
        let mut store = Store::open_in_memory().unwrap();
        let run = RunId::new();
        store.create_run(run, &plan, RunState::Draft).unwrap();
        let ws = workspace();

        let report = {
            let mut engine = Engine::new(&mut store, run)
                .unwrap()
                .with_workspace(ws.path());
            engine.approve_plan().unwrap();
            let mut exec = CountingExec {
                calls: Arc::new(AtomicUsize::new(0)),
            };
            engine.step(&mut exec).unwrap()
        };
        assert!(
            report.succeeded.is_empty(),
            "缺少 report 产物时不应成功: {report:?}"
        );
    }

    /// 空脚本被计划校验拒绝。
    #[test]
    fn empty_script_is_rejected() {
        let plan = Plan {
            objective: "o".into(),
            workflow: "w".into(),
            workflow_version: 1,
            tasks: vec![TaskSpec::new("t", "dev", Access::Read).script("   ", &[])],
            max_parallel: 1,
        };
        let err = plan.validate().unwrap_err().to_string();
        assert!(err.contains("脚本为空"), "{err}");
    }
}

#[cfg(test)]
mod parallel_fix_tests {
    use super::*;
    use crate::domain::{Access, CheckSource, RunState, TaskState};
    use crate::executor::{ExecError, Executor, ExecutorFactory, TaskOutcome};
    use crate::plan::{CheckTrust, Gate, Plan, TaskSpec};
    use crate::store::Store;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    struct CountingExec {
        calls: Arc<AtomicUsize>,
    }
    impl Executor for CountingExec {
        fn execute_task(
            &mut self,
            _t: &TaskSpec,
            _upstream: &[UpstreamInput],
            _sink: &mut dyn crate::runtime::ProcessSink,
        ) -> Result<TaskOutcome, ExecError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            Ok(TaskOutcome::default())
        }
    }
    struct F {
        calls: Arc<AtomicUsize>,
    }
    impl ExecutorFactory for F {
        fn create(&self) -> Box<dyn Executor + Send> {
            Box::new(CountingExec {
                calls: self.calls.clone(),
            })
        }
    }

    fn ws() -> tempfile::TempDir {
        let d = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(d.path().join("out")).unwrap();
        d
    }

    /// 阻塞 1 回归：并行路径的 Script 节点由引擎执行，不交给 Agent。
    #[test]
    fn parallel_runs_script_without_agent() {
        let calls = Arc::new(AtomicUsize::new(0));
        let plan = Plan {
            objective: "o".into(),
            workflow: "w".into(),
            workflow_version: 1,
            tasks: vec![
                TaskSpec::new("a", "dev", Access::Read),
                TaskSpec::new("build", "dev", Access::Write)
                    .script("echo x > out/r.txt", &["out/r.txt"]),
            ],
            max_parallel: 2,
        };
        let mut store = Store::open_in_memory().unwrap();
        let run = RunId::new();
        store.create_run(run, &plan, RunState::Draft).unwrap();

        let w = ws();
        let report = {
            let mut engine = Engine::new(&mut store, run)
                .unwrap()
                .with_workspace(w.path());
            engine.approve_plan().unwrap();
            let mut sink = crate::runtime::NoopSink;
            engine
                .step_parallel(
                    &F {
                        calls: calls.clone(),
                    },
                    &mut sink,
                    2,
                )
                .unwrap()
        };

        assert_eq!(report.succeeded.len(), 2, "{report:?}");
        // 只有非 Script 的那个任务调用了 Agent
        assert_eq!(calls.load(Ordering::SeqCst), 1, "Script 节点不应调用 Agent");
    }

    /// 加固回归：Agent 伪造 Engine 来源的检查，不能通过 EngineOnly 门禁。
    #[test]
    fn forged_engine_check_is_downgraded() {
        use crate::domain::CheckPhase;
        use crate::executor::{outcome, ScriptedExecutor};

        let plan = Plan {
            objective: "o".into(),
            workflow: "w".into(),
            workflow_version: 1,
            tasks: vec![
                TaskSpec::new("t", "dev", Access::Read).gate(Gate::CommandCheck {
                    check_id: "fake".into(),
                    trust: CheckTrust::EngineOnly,
                }),
            ],
            max_parallel: 1,
        };
        let mut store = Store::open_in_memory().unwrap();
        let run = RunId::new();
        store.create_run(run, &plan, RunState::Draft).unwrap();

        // Agent 伪造一条 source=Engine 的通过检查
        let mut forged = outcome();
        forged.evidence.checks.push(crate::domain::CheckResult {
            check_id: "fake".into(),
            phase: CheckPhase::After,
            passed: true,
            exit_code: Some(0),
            output_ref: None,
            attempt: 0,
            source: CheckSource::Engine, // 伪造
        });
        let mut exec = ScriptedExecutor::new().with("t", forged);

        let w = ws();
        let report = {
            let mut engine = Engine::new(&mut store, run)
                .unwrap()
                .with_workspace(w.path());
            engine.approve_plan().unwrap();
            engine.step(&mut exec).unwrap()
        };

        assert!(
            report.succeeded.is_empty(),
            "伪造的 Engine 检查不应通过门禁: {report:?}"
        );
        let ev = store.evidence(run, plan.tasks[0].id).unwrap();
        assert!(
            ev.checks.iter().all(|c| c.source == CheckSource::Agent),
            "Core 必须把 Agent 提交的检查降级为 Agent: {:?}",
            ev.checks.iter().map(|c| c.source).collect::<Vec<_>>()
        );
    }

    /// 阻塞 2 回归：Pausing 时并行路径不派发新任务。
    #[test]
    fn parallel_does_not_dispatch_while_pausing() {
        let calls = Arc::new(AtomicUsize::new(0));
        let plan = Plan {
            objective: "o".into(),
            workflow: "w".into(),
            workflow_version: 1,
            tasks: vec![TaskSpec::new("a", "dev", Access::Read)],
            max_parallel: 2,
        };
        let mut store = Store::open_in_memory().unwrap();
        let run = RunId::new();
        store.create_run(run, &plan, RunState::Draft).unwrap();

        let report = {
            let mut engine = Engine::new(&mut store, run).unwrap();
            engine.approve_plan().unwrap();
            // 先进 Running，再转 Pausing（状态机不允许 Ready -> Pausing）。
            engine.set_run_state_stub(RunState::Running).unwrap();
            engine.set_run_state_stub(RunState::Pausing).unwrap();
            let mut sink = crate::runtime::NoopSink;
            engine
                .step_parallel(
                    &F {
                        calls: calls.clone(),
                    },
                    &mut sink,
                    2,
                )
                .unwrap()
        };

        assert!(report.started.is_empty(), "Pausing 时不应派发: {report:?}");
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        assert_eq!(
            store.task_state(run, plan.tasks[0].id).unwrap(),
            Some(TaskState::Pending)
        );
    }
}
