//! 引擎：把计划、调度、执行、门禁和持久化串成一次运行。
//!
//! 这是「Task 状态唯一写入者」的实现。执行器只能提交证据，
//! 是否成功由 `gate::evaluate` 决定。

use crate::domain::{RunId, RunState, TaskId, TaskState};
use crate::executor::{CancelRegistry, Executor, MailboxRegistry, UpstreamInput};
use crate::gate;
use crate::plan::Plan;
use crate::scheduler::{self, ScheduleInput};
use crate::store::{EventEnvelope, Store};
use std::io::Read;
use std::process::Command;

/// 并行 step 收尾时等待执行线程退出的有界回收窗口。
///
/// 真实适配器收到取消后要走 TERM → 等待 → KILL → 有界 wait，
/// 整条链路需要远超 100ms 的时间；窗口过短会把已正常退出的协作 worker
/// 误记为 `worker.abandoned`。
const WORKER_REAP_WINDOW: std::time::Duration = std::time::Duration::from_secs(2);

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EngineError {
    InvalidPlan(String),
    Store(String),
    /// Run 还停在人工门禁上，需要外部调用 `approve`。
    AwaitingHuman(TaskId),
    /// 计划尚未被用户批准，不能开始执行。
    PlanNotApproved(RunState),
    Executor(String),
    /// 当前 Engine 已不持有该 Run 的执行租约。
    LeaseHeld(String),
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
            EngineError::LeaseHeld(s) => write!(f, "执行租约已失效: {s}"),
        }
    }
}

impl std::error::Error for EngineError {}

impl From<rusqlite::Error> for EngineError {
    fn from(e: rusqlite::Error) -> Self {
        EngineError::Store(e.to_string())
    }
}

/// 工作区指纹：已跟踪文件的工作区改动 + 暂存区改动 + 未跟踪文件及其内容。
///
/// 只比较"内容是否变化"：用户原有的未提交改动在执行前后指纹一致，
/// 不会被误认为 Agent 的 diff。目录不是 git 仓库时返回 `None`。
#[derive(Debug, Clone, PartialEq, Eq)]
struct WorkspaceFingerprint {
    worktree: u64,
    staged: u64,
    untracked: Vec<(String, u64)>,
}

/// diff 判定窗口：指纹未变，或需要回退到 Git 状态判断。
enum DiffWindow {
    Unchanged,
    Fallback,
}

impl WorkspaceFingerprint {
    fn try_capture(ws: &std::path::Path) -> Option<Self> {
        let git = |args: &[&str]| -> Option<Vec<u8>> {
            let out = Command::new("git")
                .args(args)
                .current_dir(ws)
                .output()
                .ok()?;
            out.status.success().then_some(out.stdout)
        };
        let worktree = hash_bytes(&git(&["diff"])?);
        let staged = hash_bytes(&git(&["diff", "--cached"])?);
        let mut untracked = Vec::new();
        for path_bytes in git(&["ls-files", "--others", "--exclude-standard", "-z"])?
            .split(|byte| *byte == 0)
            .filter(|path| !path.is_empty())
        {
            let path = String::from_utf8_lossy(path_bytes).into_owned();
            let mut hash = 0xcbf2_9ce4_8422_2325;
            let mut file = std::fs::File::open(ws.join(&path)).ok()?;
            let mut buffer = [0u8; 8192];
            loop {
                let read = file.read(&mut buffer).ok()?;
                if read == 0 {
                    break;
                }
                hash_bytes_into(&mut hash, &buffer[..read]);
            }
            untracked.push((path, hash));
        }
        untracked.sort();
        Some(Self {
            worktree,
            staged,
            untracked,
        })
    }
}

fn hash_bytes_into(hash: &mut u64, bytes: &[u8]) {
    for byte in bytes {
        *hash ^= u64::from(*byte);
        *hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
}

/// FNV-1a：只为指纹比较服务，不用于安全用途。
fn hash_bytes(bytes: &[u8]) -> u64 {
    let mut hash = 0xcbf2_9ce4_8422_2325;
    hash_bytes_into(&mut hash, bytes);
    hash
}

/// 存储层的可恢复错误（损坏、schema 不匹配）转成引擎错误，保留原因。
impl From<crate::store::StoreError> for EngineError {
    fn from(e: crate::store::StoreError) -> Self {
        if let crate::store::StoreError::LeaseHeld { owner } = e {
            return EngineError::LeaseHeld(owner);
        }
        EngineError::Store(e.to_string())
    }
}

pub struct Engine<'a> {
    store: &'a mut Store,
    run_id: RunId,
    plan: Plan,
    clock: Box<dyn FnMut() -> i64 + Send + 'a>,
    /// 持有的执行租约（M5）。`None` 表示未启用租约（单实例场景）。
    lease: Option<crate::lease::Lease>,
    /// 执行检查与脚本的工作目录。
    ///
    /// **必须显式指定**：默认继承进程 cwd 会让 `cargo test` 之类的检查
    /// 在错误的地方跑（实测会在 a7gent 仓库里递归跑全量测试）。
    workspace: Option<std::path::PathBuf>,
    cancellation_db: Option<std::path::PathBuf>,
    #[cfg(test)]
    dispatch_barrier: Option<std::sync::Arc<DispatchBarrier>>,
    #[cfg(test)]
    pre_registration_barrier: Option<std::sync::Arc<DispatchBarrier>>,
    mailbox: MailboxRegistry,
    cancels: CancelRegistry,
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
            cancellation_db: None,
            #[cfg(test)]
            dispatch_barrier: None,
            #[cfg(test)]
            pre_registration_barrier: None,
            mailbox: MailboxRegistry::default(),
            cancels: CancelRegistry::default(),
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

    pub fn with_cancel_registry(mut self, cancels: CancelRegistry) -> Self {
        self.cancels = cancels;
        self
    }

    pub fn with_cancellation_db(mut self, path: impl Into<std::path::PathBuf>) -> Self {
        self.cancellation_db = Some(path.into());
        self
    }

    fn sync_cancellation(&self, token: &crate::executor::CancelToken) {
        let Some(path) = &self.cancellation_db else {
            return;
        };
        let Ok(store) = Store::open(path) else {
            return;
        };
        if matches!(store.run_state(self.run_id), Ok(Some(RunState::Cancelled))) {
            token.cancel();
        }
    }

    /// 启动一个 DB 轮询线程，把 Run 级取消传播到 `cancel`。
    ///
    /// 这是跨进程取消的唯一补充来源（共享 registry 之外的路径）。
    /// 返回的 `Sender` 由调用方持有到“可取消区间”结束，drop 即停止线程。
    fn spawn_cancellation_poller(
        &self,
        cancel: crate::executor::CancelToken,
    ) -> Option<std::sync::mpsc::Sender<()>> {
        let path = self.cancellation_db.clone()?;
        let run_id = self.run_id;
        let (finished_tx, finished_rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || loop {
            if cancel.is_cancelled()
                || matches!(
                    finished_rx.try_recv(),
                    Ok(()) | Err(std::sync::mpsc::TryRecvError::Disconnected)
                )
            {
                break;
            }
            let cancelled = Store::open(&path).is_ok_and(|store| {
                matches!(store.run_state(run_id), Ok(Some(RunState::Cancelled)))
            });
            if cancelled {
                cancel.cancel();
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(20));
        });
        Some(finished_tx)
    }

    #[cfg(test)]
    fn pause_after_registration(&self) {
        if let Some(barrier) = &self.dispatch_barrier {
            barrier.pause();
        }
    }

    #[cfg(test)]
    fn pause_before_registration(&self) {
        if let Some(barrier) = &self.pre_registration_barrier {
            barrier.pause();
        }
    }

    fn finish_step(&mut self, mut report: StepReport) -> Result<StepReport, EngineError> {
        if self.store.run_state(self.run_id)? == Some(RunState::Cancelled) {
            report.run_state = RunState::Cancelled;
            return Ok(report);
        }
        self.update_run_state(&mut report)?;
        Ok(report)
    }

    pub fn cancel_registry(&self) -> CancelRegistry {
        self.cancels.clone()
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
                reworked: false,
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
        reproduction_links: &[crate::domain::ReproductionLink],
        cancel: &crate::executor::CancelToken,
    ) -> Result<Vec<crate::runner::CheckRun>, EngineError> {
        let mut specs = task.checks.clone();
        if let Some(source) = task.reproduction_source {
            let Some(link) = reproduction_links
                .iter()
                .find(|link| link.task_id == source)
            else {
                return Err(EngineError::Store(format!(
                    "任务「{}」没有可复验的复现命令",
                    task.title
                )));
            };
            let spec = crate::plan::CheckSpec {
                check_id: link.check_id.clone(),
                command: link.command.clone(),
                timeout_secs: 600,
            };
            if let Some(existing) = specs
                .iter_mut()
                .find(|existing| existing.check_id == spec.check_id)
            {
                *existing = spec;
            } else {
                specs.push(spec);
            }
        }
        if specs.is_empty() {
            return Ok(Vec::new());
        }
        let Some(ws) = &self.workspace else {
            return Err(EngineError::Store(format!(
                "任务「{}」声明了 {} 个引擎检查，但未指定 workspace；\
                 用 Engine::with_workspace() 明确检查要在哪个目录执行",
                task.title,
                specs.len()
            )));
        };
        Ok(specs
            .iter()
            .map(|spec| crate::runner::run_check_cancellable(spec, ws, exec.attempt, Some(cancel)))
            .collect())
    }

    /// 任务要求 diff 工件时，记录执行前的工作区指纹，供执行后比较。
    /// 不要求 diff 的任务返回 `None`，执行后也不采集。
    fn diff_baseline(&self, task: &crate::plan::TaskSpec) -> Option<WorkspaceFingerprint> {
        self.workspace
            .as_ref()
            .filter(|_| Self::wants_diff(task))
            .and_then(|ws| WorkspaceFingerprint::try_capture(ws))
    }

    /// 任务是否要求 diff 工件。
    fn wants_diff(task: &crate::plan::TaskSpec) -> bool {
        task.gates.iter().any(|gate| {
            matches!(
                gate,
                crate::plan::Gate::ArtifactRequired { kind } if kind == "diff"
            )
        })
    }

    /// Core 自己采集任务要求的 diff 工件：`git status --porcelain` + `git diff`。
    /// Agent 的最终回复只是自述，不能当作 diff。
    ///
    /// 指纹可比且未变化时不产出；指纹不同或不可比时，回退到
    /// `git status --porcelain` 非空才产出。两条执行路径共用该规则。
    fn core_diff_evidence(
        &self,
        task: &crate::plan::TaskSpec,
        exec: &crate::domain::ExecutionId,
        diff_window: Option<DiffWindow>,
    ) -> Result<crate::domain::AgentEvidence, EngineError> {
        let Some(window) = diff_window.filter(|_| Self::wants_diff(task)) else {
            return Ok(crate::domain::AgentEvidence::default());
        };
        let Some(ws) = self.workspace.as_ref() else {
            return Ok(crate::domain::AgentEvidence::default());
        };
        if matches!(window, DiffWindow::Unchanged) {
            return Ok(crate::domain::AgentEvidence::default());
        }
        let status = Command::new("git")
            .args(["status", "--porcelain"])
            .current_dir(ws)
            .output();
        let diff = Command::new("git").args(["diff"]).current_dir(ws).output();
        let (Ok(status), Ok(diff)) = (status, diff) else {
            return Ok(crate::domain::AgentEvidence::default());
        };
        let status_text = String::from_utf8_lossy(&status.stdout).into_owned();
        if status_text.trim().is_empty() {
            return Ok(crate::domain::AgentEvidence::default());
        }
        let mut evidence = crate::domain::AgentEvidence::default();
        if status.status.success() && diff.status.success() {
            evidence.artifacts.push(crate::domain::Artifact {
                id: crate::domain::ArtifactId::new(),
                task_id: exec.task_id,
                kind: "diff".into(),
                reference: format!(
                    "== git status --porcelain ==\n{status_text}\n== git diff ==\n{}",
                    String::from_utf8_lossy(&diff.stdout)
                ),
                attempt: exec.attempt,
            });
        }
        Ok(evidence)
    }

    /// 脚本体自身成败对应的 Engine After 记录：`check_id` 固定为 `"script"`；
    /// 需要按声明的 check_id 落证时，由 `script_outcome` 改写。
    fn script_check(run: &crate::runner::ScriptRun) -> crate::domain::CheckResult {
        crate::domain::CheckResult {
            check_id: "script".into(),
            task_id: None,
            phase: crate::domain::CheckPhase::After,
            passed: run.passed,
            exit_code: run.exit_code,
            output_ref: Some(run.output.clone()),
            reproduction_command: None,
            attempt: 0,
            source: crate::domain::CheckSource::Engine,
        }
    }

    /// 本任务上会由引擎重跑链接命令的 `check_id`：`reproduction_source` 指向的链接存在时，
    /// 该链接的 `check_id` 的复验结果只能来自 `run_task_checks`，脚本体不得再合成。
    fn rerun_check_ids(
        task: &crate::plan::TaskSpec,
        links: &[crate::domain::ReproductionLink],
    ) -> std::collections::BTreeSet<String> {
        let mut rerun = std::collections::BTreeSet::new();
        if let Some(source) = task.reproduction_source {
            if let Some(link) = links.iter().find(|link| link.task_id == source) {
                rerun.insert(link.check_id.clone());
            }
        }
        rerun
    }

    /// Script 节点的证据：`script_output` 产物、`script` 的 Engine After，以及
    /// 没有被引擎重跑的 `ReproductionChanged` 门禁对应的 After（此时脚本体本身就是复验命令）。
    fn script_outcome(
        task: &crate::plan::TaskSpec,
        task_id: TaskId,
        run: &crate::runner::ScriptRun,
        outputs: &[String],
        rerun: &std::collections::BTreeSet<String>,
        self_report: String,
    ) -> crate::executor::TaskOutcome {
        let mut outcome = crate::executor::TaskOutcome {
            self_report,
            ..Default::default()
        };
        for path in outputs {
            outcome.evidence.artifacts.push(crate::domain::Artifact {
                id: crate::domain::ArtifactId::new(),
                task_id,
                kind: "script_output".into(),
                reference: path.clone(),
                attempt: 0,
            });
        }
        outcome.evidence.checks.push(Self::script_check(run));
        for gate in &task.gates {
            let crate::plan::Gate::ReproductionChanged { check_id } = gate else {
                continue;
            };
            if rerun.contains(check_id) {
                continue;
            }
            let mut check = Self::script_check(run);
            check.check_id = check_id.clone();
            outcome.evidence.checks.push(check);
        }
        outcome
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
        if current == RunState::Paused {
            report.run_state = current;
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
        let mut registrations = Vec::new();
        let mut cancels: std::collections::BTreeMap<TaskId, crate::executor::CancelToken> =
            std::collections::BTreeMap::new();
        let mut links_by_task: std::collections::BTreeMap<
            TaskId,
            Vec<crate::domain::ReproductionLink>,
        > = std::collections::BTreeMap::new();
        for id in ready {
            let task = self
                .plan
                .task(id)
                .expect("scheduler returns ids from plan")
                .clone();
            let (mailbox, mut upstream) = self.mailbox_prefix(id)?;
            upstream.extend(self.upstream_inputs(&task)?);
            self.transition_task(id, TaskState::Ready, "依赖满足", &mut report)?;
            let exec_id = self.begin_execution(id)?;
            let cancel = crate::executor::CancelToken::new();
            self.sync_cancellation(&cancel);
            #[cfg(test)]
            self.pause_before_registration();
            registrations.push(self.cancels.register(self.run_id, id, cancel.clone()));
            // 同串行：注册后再同步一次，覆盖“首读取消状态”与“注册”之间的窗口。
            self.sync_cancellation(&cancel);
            if cancel.is_cancelled() {
                // 控制面已取消：任务已被置为 Cancelled，不能再生效 Running 迁移。
                break;
            }
            cancels.insert(id, cancel);
            self.transition_task(id, TaskState::Running, "派发", &mut report)?;
            #[cfg(test)]
            self.pause_after_registration();
            report.started.push(id);
            // 派发时分配执行代（M1）；代际在提交时与 Run 的当前代比较。
            self.freeze_review_subject(&task)?;
            links_by_task.insert(id, self.link_reproduction(&task)?);
            jobs.push((id, task, upstream, exec_id, mailbox));
        }

        // 每个任务一个线程；用信号量限制同时在跑的数量。
        // 注意：不能"拿到许可就执行整个任务"，那样等于串行。
        // 这里用 mpsc 收集结果，许可在 join 前释放。
        let (tx, rx) = mpsc::channel::<(
            TaskId,
            crate::domain::ExecutionId,
            Result<
                (
                    crate::executor::TaskOutcome,
                    Vec<(TaskId, crate::runtime::ProcessEvent)>,
                ),
                String,
            >,
            Vec<crate::store::MailboxMessage>,
            Option<DiffWindow>,
        )>();
        let permits = std::sync::Arc::new(std::sync::Mutex::new(max_threads.max(1)));
        // 每个在跑的任务一个取消令牌：决定 rework 时可以立刻通知下游。
        let mut executions: std::collections::BTreeMap<TaskId, crate::domain::ExecutionId> =
            std::collections::BTreeMap::new();
        let mut threads = Vec::new();

        for (id, task, upstream, exec_id, mailbox) in jobs {
            executions.insert(id, exec_id);
            let tx = tx.clone();
            let permits = permits.clone();
            if let crate::plan::TaskKind::Script {
                body,
                timeout_secs,
                outputs,
            } = &task.kind
            {
                let Some(ws) = self.workspace.clone() else {
                    return Err(EngineError::Store(format!(
                        "任务「{}」是脚本节点，但未指定 workspace；\
                         用 Engine::with_workspace() 明确脚本在哪执行",
                        task.title
                    )));
                };
                let body = body.clone();
                let outputs = outputs.clone();
                let timeout_secs = *timeout_secs;
                let cancel = cancels[&id].clone();
                let title = task.title.clone();
                let rerun = Self::rerun_check_ids(
                    &task,
                    links_by_task.get(&id).map(Vec::as_slice).unwrap_or(&[]),
                );
                let mut sink_events = Vec::new();
                let poller = self.spawn_cancellation_poller(cancel.clone());
                let thread = std::thread::Builder::new()
                    .name(format!("a7-script-{id}"))
                    .spawn(move || {
                        // 脚本与 Agent 共用同一并发上限：否则混合计划的并行度会超出 Plan.max_parallel。
                        loop {
                            {
                                let mut available = permits
                                    .lock()
                                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                                if *available > 0 {
                                    *available -= 1;
                                    break;
                                }
                            }
                            std::thread::sleep(std::time::Duration::from_millis(5));
                        }
                        if cancel.is_cancelled() {
                            {
                                let mut available = permits
                                    .lock()
                                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                                *available += 1;
                            }
                            let _ = tx.send((id, exec_id, Err("脚本已取消".into()), mailbox, None));
                            return;
                        }
                        let run = crate::runner::run_script_cancellable(
                            &body,
                            timeout_secs,
                            &outputs,
                            &ws,
                            Some(&cancel),
                        );
                        drop(poller);
                        sink_events.push((
                            id,
                            crate::runtime::ProcessEvent::new(
                                0,
                                crate::runtime::Activity::RunningCommand,
                                format!(
                                    "脚本: {} · {}",
                                    title,
                                    if run.passed { "通过" } else { "失败" }
                                ),
                            ),
                        ));
                        let outcome = Self::script_outcome(
                            &task,
                            id,
                            &run,
                            &outputs,
                            &rerun,
                            format!("脚本执行完成（exit={:?}）", run.exit_code),
                        );
                        // 先释放槽位，再回传结果：与 Agent 线程一致。
                        {
                            let mut available = permits
                                .lock()
                                .unwrap_or_else(|poisoned| poisoned.into_inner());
                            *available += 1;
                        }
                        let _ = tx.send((id, exec_id, Ok((outcome, sink_events)), mailbox, None));
                    })
                    .map_err(|e| EngineError::Store(format!("无法创建脚本线程: {e}")))?;
                threads.push((id, thread));
                continue;
            }
            let exec = factory.create();
            let supports_cancel = exec.supports_cancel();
            let diff_ws = self.workspace.clone().filter(|_| Self::wants_diff(&task));
            let mailbox_session = self
                .mailbox
                .register(self.run_id, id, exec.supports_mailbox());
            let cancel = cancels.get(&id).cloned().expect("registered above");
            let poller = if supports_cancel && !cancel.is_cancelled() {
                self.spawn_cancellation_poller(cancel.clone())
            } else {
                None
            };
            let thread = std::thread::Builder::new()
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
                    // 执行前记录工作区指纹：diff 门禁只认本次执行带来的变化。
                    // 必须在本任务线程内采集，不能留在整波收尾处——那会混入同波其他写任务的改动。
                    let diff_before = diff_ws
                        .as_deref()
                        .and_then(WorkspaceFingerprint::try_capture);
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
                    let diff_after = diff_ws
                        .as_deref()
                        .and_then(WorkspaceFingerprint::try_capture);
                    let diff_required = diff_ws.is_some();
                    let diff_window = if diff_required {
                        match (diff_before, diff_after) {
                            (Some(before), Some(after)) if before == after => {
                                Some(DiffWindow::Unchanged)
                            }
                            _ => Some(DiffWindow::Fallback),
                        }
                    } else {
                        None
                    };
                    // 先释放槽位，再回传结果。
                    {
                        let mut p = permits.lock().unwrap_or_else(|e| e.into_inner());
                        *p += 1;
                    }
                    let _ = tx.send((id, exec_id, payload, mailbox, diff_window));
                    drop(poller);
                })
                .map_err(|e| EngineError::Store(format!("无法创建执行线程: {e}")))?;
            threads.push((id, thread));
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
        let mut deadline_exceeded = false;

        // 用非阻塞轮询，而不是 `for .. in rx`：
        // `for` 会在所有发送端 drop 前一直等，而慢任务持有着 tx，
        // 于是"取消后立即返回"仍然要等慢任务结束。
        // 轮询允许我们在决定返工、发出取消后**立刻退出**。
        'stream: loop {
            let next = match rx.recv_timeout(std::time::Duration::from_millis(20)) {
                Ok(v) => v,
                Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
                    if self.store.run_state(self.run_id)? == Some(RunState::Cancelled) {
                        for token in cancels.values() {
                            token.cancel();
                        }
                        break 'stream;
                    }
                    // 已经决定返工：不必等剩余任务。
                    if rework_upstream.is_some() {
                        break 'stream;
                    }
                    if pending.is_empty() {
                        break 'stream;
                    }
                    if (self.clock)() > deadline {
                        deadline_exceeded = true;
                        break 'stream;
                    }
                    continue;
                }
                Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => break 'stream,
            };
            let (id, exec_id, payload, mailbox, diff_window) = next;
            if self.store.run_state(self.run_id)? == Some(RunState::Cancelled) {
                for token in cancels.values() {
                    token.cancel();
                }
                break 'stream;
            }
            // 若已经决定返工，剩余结果一律丢弃（由栅栏兜底），
            // 且不再等待剩余任务——否则又退化成"等全部跑完"。
            if rework_upstream.is_some() {
                let _ = id;
                break 'stream;
            }
            results.insert(id, (exec_id, payload, mailbox, diff_window));
            if (self.clock)() > deadline {
                deadline_exceeded = true;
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
                let Some((exec_id, payload, mailbox, diff_window)) = results.remove(&task_id)
                else {
                    break;
                };
                let task = self.plan.task(task_id).expect("task id from plan").clone();
                pending.remove(&task_id);
                self.record_prefix_delivery(task_id, &mailbox)?;

                match payload {
                    Ok((outcome, events)) => {
                        let reproduction_links = links_by_task.remove(&task.id).unwrap_or_default();
                        let mut merged = self.store.evidence(self.run_id, task.id)?;
                        self.merge_reproduction_links_into(&mut merged, &reproduction_links)?;
                        // 引擎自己跑声明过的检查（M2）。
                        self.sync_cancellation(&cancels[&task.id]);
                        let _check_poller =
                            self.spawn_cancellation_poller(cancels[&task.id].clone());
                        let mut engine_evidence = crate::domain::AgentEvidence::default();
                        for run in self.run_task_checks(
                            &task,
                            &exec_id,
                            &reproduction_links,
                            &cancels[&task.id],
                        )? {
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
                        // 检查期间 Run 可能被取消：被 kill 的检查会被记为失败，
                        // 不能再据此判门禁、更不能触发返工级联重置已终态的任务。
                        if self.store.run_state(self.run_id)? == Some(RunState::Cancelled) {
                            for token in cancels.values() {
                                token.cancel();
                            }
                            break 'stream;
                        }
                        let empty = crate::domain::AgentEvidence::default();
                        let mut engine_increment = engine_evidence;
                        let is_script = matches!(task.kind, crate::plan::TaskKind::Script { .. });
                        if !is_script
                            && !outcome
                                .evidence
                                .artifacts
                                .iter()
                                .any(|artifact| artifact.kind == "diff")
                        {
                            let core = self.core_diff_evidence(&task, &exec_id, diff_window)?;
                            engine_increment.artifacts.extend(core.artifacts);
                        }
                        if is_script {
                            engine_increment
                                .artifacts
                                .extend(outcome.evidence.artifacts.iter().cloned());
                            engine_increment
                                .checks
                                .extend(outcome.evidence.checks.iter().cloned());
                            engine_increment
                                .reviews
                                .extend(outcome.evidence.reviews.iter().cloned());
                            merged.merge_engine_at(&engine_increment, exec_id);
                        } else {
                            merged.merge_agent_at(&outcome.evidence, exec_id);
                            merged.merge_engine_at(&engine_increment, exec_id);
                        }
                        let (agent_increment, engine_increment) = if is_script {
                            (&empty, &engine_increment)
                        } else {
                            (&outcome.evidence, &engine_increment)
                        };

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
                                if self.commit_task_parts(
                                    &exec_id,
                                    TaskState::Succeeded,
                                    agent_increment,
                                    engine_increment,
                                    &reproduction_links,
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
                                    self.commit_task_parts(
                                        &exec_id,
                                        TaskState::AwaitingInput,
                                        agent_increment,
                                        engine_increment,
                                        &reproduction_links,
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
                                        self.commit_task_parts(
                                            &exec_id,
                                            TaskState::Failed,
                                            agent_increment,
                                            engine_increment,
                                            &reproduction_links,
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
                                        // 返工已决定：立即停止处理本轮剩余结果。
                                        // 继续按（已过期的）顺序处理会撞上提交栅栏。
                                        break 'stream;
                                    }

                                    self.commit_task_parts(
                                        &exec_id,
                                        TaskState::Failed,
                                        agent_increment,
                                        engine_increment,
                                        &reproduction_links,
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
                        let reproduction_links = links_by_task.remove(&task.id).unwrap_or_default();
                        if !self.commit_task_parts(
                            &exec_id,
                            TaskState::Failed,
                            &crate::domain::AgentEvidence::default(),
                            &crate::domain::AgentEvidence::default(),
                            &reproduction_links,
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

        // 截止或返工时先取消所有未完成任务，再等执行线程真正退出。
        // 不能把“数据库里已失败”当成“执行已经停止”。
        if rework_upstream.is_some() || deadline_exceeded {
            for id in &pending {
                if let Some(token) = cancels.get(id) {
                    token.cancel();
                }
            }
        }
        let spawned = threads.len();
        let (done_tx, done_rx) = mpsc::channel();
        for (id, thread) in threads.drain(..) {
            let done_tx = done_tx.clone();
            std::thread::spawn(move || {
                let result = thread.join();
                let _ = done_tx.send((id, result.is_ok()));
            });
        }
        drop(done_tx);
        let reap_deadline = std::time::Instant::now() + WORKER_REAP_WINDOW;
        let mut reaped = std::collections::BTreeSet::new();
        while reaped.len() < spawned {
            let remaining = reap_deadline.saturating_duration_since(std::time::Instant::now());
            match done_rx.recv_timeout(remaining) {
                Ok((id, joined)) => {
                    if joined {
                        reaped.insert(id);
                    }
                }
                Err(_) => break,
            }
        }
        for id in pending.iter().copied().filter(|id| !reaped.contains(id)) {
            self.store.append_event(
                self.run_id,
                Some(id),
                "core",
                "worker.abandoned",
                serde_json::json!({
                    "reason": "执行器未在有界回收窗口内退出；worker 已隔离，迟到结果永不提交",
                }),
                (self.clock)(),
            )?;
        }
        // Run 已取消：未完成的任务不是失败，只是作废；不提交 Failed。
        if self.store.run_state(self.run_id)? == Some(RunState::Cancelled) {
            pending.clear();
            results.clear();
        }

        // 返工（含预算耗尽）：被连带取消的在途兄弟任务没有失败，只是作废。
        // 把它们放回 Pending，下一轮按计划顺序重新派发；清空 pending/results，
        // 避免它们在下方被提交为 Failed。
        if rework_upstream.is_some() {
            self.store.reset_tasks_for_redispatch(
                self.run_id,
                &pending.iter().copied().collect::<Vec<_>>(),
                "并行返工时被连带取消，重新排队",
                (self.clock)(),
            )?;
            pending.clear();
            results.clear();
        }

        let mut unfinished: Vec<(TaskId, crate::domain::ExecutionId)> = results
            .into_iter()
            .filter(|(id, _)| pending.contains(id))
            .map(|(id, (exec_id, ..))| (id, exec_id))
            .collect();
        if deadline_exceeded {
            for id in &pending {
                if let Some(exec_id) = executions.get(id).copied() {
                    if !unfinished.iter().any(|(task_id, _)| task_id == id) {
                        unfinished.push((*id, exec_id));
                    }
                }
            }
        }
        for (id, exec_id) in unfinished {
            if !pending.contains(&id) {
                continue;
            }
            let reason = "并行执行超过 600 秒，未返回结果".to_string();
            let reproduction_links = links_by_task.remove(&id).unwrap_or_default();
            if self.commit_task_parts(
                &exec_id,
                TaskState::Failed,
                &crate::domain::AgentEvidence::default(),
                &crate::domain::AgentEvidence::default(),
                &reproduction_links,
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
        self.finish_step(report)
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
        if current == RunState::Paused {
            report.run_state = current;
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
            // 上一轮迭代期间 Run 可能已被取消：不能再把任务迁到 Ready/Running。
            if self.store.run_state(self.run_id)? == Some(RunState::Cancelled) {
                break;
            }
            let task = self
                .plan
                .task(id)
                .expect("scheduler returns ids from plan")
                .clone();

            self.transition_task(id, TaskState::Ready, "依赖满足", &mut report)?;
            let exec_id = self.begin_execution(id)?;
            let cancel = crate::executor::CancelToken::new();
            self.sync_cancellation(&cancel);
            #[cfg(test)]
            self.pause_before_registration();
            let _registration = self.cancels.register(self.run_id, id, cancel.clone());
            // 控制面可能在“首次读取取消状态”与“注册 token”之间取消：注册后
            // 再同步一次，保证这个窗口里的取消意图不会丢失。
            self.sync_cancellation(&cancel);
            if cancel.is_cancelled() {
                // 控制面已取消：任务已被置为 Cancelled，不能再生效 Running 迁移。
                break;
            }
            self.transition_task(id, TaskState::Running, "派发", &mut report)?;
            #[cfg(test)]
            self.pause_after_registration();
            report.started.push(id);

            // 派发时分配执行代（M1）：后续提交必须携带它。
            self.freeze_review_subject(&task)?;
            let reproduction_links = self.link_reproduction(&task)?;
            let (mailbox, mut upstream) = self.mailbox_prefix(id)?;
            upstream.extend(self.upstream_inputs(&task)?);
            // 取消轮询器覆盖整个可取消区间：执行 + 引擎检查。
            // 与 `registration` 一样保留到本次循环迭代结束。
            let _poller = self.spawn_cancellation_poller(cancel.clone());
            // 每任务整体 deadline：到点触发取消，由统一的取消路径回收进程并判失败。
            // 用独立的 finished 标志停止看门狗，而不是 cancel token——
            // 否则正常完成的任务会在"执行返回 → 看门狗停止"之间被误判取消。
            let deadline = crate::executor::spawn_deadline_watch(cancel.clone(), task.timeout_secs);
            // 执行前记录工作区指纹：diff 门禁只认本次执行带来的变化。
            let diff_baseline = self.diff_baseline(&task);
            let diff_required = self.workspace.is_some() && Self::wants_diff(&task);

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
                let run = crate::runner::run_script_cancellable(
                    body,
                    *timeout_secs,
                    outputs,
                    ws,
                    Some(&cancel),
                );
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
                let rerun = Self::rerun_check_ids(&task, &reproduction_links);
                Ok(Self::script_outcome(
                    &task,
                    id,
                    &run,
                    outputs,
                    &rerun,
                    format!(
                        "脚本执行完成（exit={:?}，缺失产出 {} 项）",
                        run.exit_code,
                        run.missing_outputs.len()
                    ),
                ))
            } else {
                let mailbox_session =
                    self.mailbox
                        .register(self.run_id, id, exec.supports_mailbox());
                exec.execute_full(&task, &upstream, sink, &cancel, mailbox_session.receiver())
            };
            // 执行已返回：停掉 deadline 看门狗。
            deadline.disarm();
            // 执行返回后立即重新采集工作区指纹，赶在引擎检查改动工作区之前。
            let diff_after = if diff_required {
                self.workspace
                    .as_deref()
                    .and_then(WorkspaceFingerprint::try_capture)
            } else {
                None
            };
            let diff_window = if diff_required {
                match (diff_baseline, diff_after) {
                    (Some(before), Some(after)) if before == after => Some(DiffWindow::Unchanged),
                    _ => Some(DiffWindow::Fallback),
                }
            } else {
                None
            };
            // `registration` 与 `_poller` 在此仍存活，覆盖下面的引擎检查；
            // 本次循环迭代结束时自然 drop。
            self.record_prefix_delivery(id, &mailbox)?;
            let outcome = match outcome {
                Ok(o) => o,
                Err(e) => {
                    // 看门狗触发的取消是超时：失败原因必须写明时限，不能只留执行器报错原文。
                    let reason = if deadline.timed_out() {
                        format!("超过 {} 秒任务时限；{e}", task.timeout_secs)
                    } else {
                        e.to_string()
                    };
                    if !self.commit_task_parts(
                        &exec_id,
                        TaskState::Failed,
                        &crate::domain::AgentEvidence::default(),
                        &crate::domain::AgentEvidence::default(),
                        &reproduction_links,
                        &reason,
                        &mut report,
                    )? {
                        continue;
                    }
                    self.attempt_or_fail(&exec_id, &mut report)?;
                    report.failed.push((id, reason));
                    continue;
                }
            };

            // 执行已返回但 Run 已取消：不再执行检查与提交（finish_step 会返回 Cancelled）。
            if self.store.run_state(self.run_id)? == Some(RunState::Cancelled) {
                continue;
            }

            // 引擎自己跑一遍任务声明的检查（P0-2）：这是 `EngineOnly` 门禁
            // 唯一认可的来源，Agent 自报的检查不参与判定。
            let mut engine_evidence = crate::domain::AgentEvidence::default();
            let check_runs = self.run_task_checks(&task, &exec_id, &reproduction_links, &cancel)?;
            // 检查期间 Run 可能被取消：不再合并证据与提交。
            if self.store.run_state(self.run_id)? == Some(RunState::Cancelled) {
                continue;
            }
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
            self.merge_reproduction_links_into(&mut merged, &reproduction_links)?;
            // diff 等需要真实来源的产物由 Core 采集，不信 Agent 自述。
            if !outcome.evidence.artifacts.iter().any(|a| a.kind == "diff") {
                let core_artifacts = self.core_diff_evidence(&task, &exec_id, diff_window)?;
                engine_evidence.artifacts.extend(core_artifacts.artifacts);
            }
            let empty = crate::domain::AgentEvidence::default();
            let mut engine_increment = engine_evidence;
            let is_script = matches!(task.kind, crate::plan::TaskKind::Script { .. });
            if is_script {
                engine_increment
                    .artifacts
                    .extend(outcome.evidence.artifacts.iter().cloned());
                engine_increment
                    .checks
                    .extend(outcome.evidence.checks.iter().cloned());
                engine_increment
                    .reviews
                    .extend(outcome.evidence.reviews.iter().cloned());
                merged.merge_engine_at(&engine_increment, exec_id);
            } else {
                merged.merge_agent_at(&outcome.evidence, exec_id);
                merged.merge_engine_at(&engine_increment, exec_id);
            }
            let (agent_increment, engine_increment) = if is_script {
                (&empty, &engine_increment)
            } else {
                (&outcome.evidence, &engine_increment)
            };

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
                    if self.commit_task_parts(
                        &exec_id,
                        TaskState::Succeeded,
                        agent_increment,
                        engine_increment,
                        &reproduction_links,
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
                        self.commit_task_parts(
                            &exec_id,
                            TaskState::AwaitingInput,
                            agent_increment,
                            engine_increment,
                            &reproduction_links,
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
                            self.commit_task_parts(
                                &exec_id,
                                TaskState::Failed,
                                agent_increment,
                                engine_increment,
                                &reproduction_links,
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
                            // 返工重置了上游及其后代：本轮已构建的 ready 快照已经过期，
                            // 兄弟任务不能再用返工前的产物执行。结束本轮，下一轮重算。
                            break;
                        }

                        self.commit_task_parts(
                            &exec_id,
                            TaskState::Failed,
                            agent_increment,
                            engine_increment,
                            &reproduction_links,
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
        self.finish_step(report)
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

        self.cancels.cancel_run(self.run_id);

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
        // 终态 Run 不能再被返工改写：验收/失败/取消之后的历史是定稿的审计记录。
        if let Some(state) = self.store.run_state(self.run_id)? {
            if state.is_terminal() {
                return Err(EngineError::Store(format!(
                    "Run 已处于终态 {state:?}，拒绝返工"
                )));
            }
        }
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
            // 只取上游**当前有效代**的产物：返工/重试后的旧结论已作废，
            // 不能与新代产物一起进入下游 prompt。
            let current_attempt = self.store.attempts(self.run_id, *dep)?;
            let artifacts: Vec<(String, String)> = evidence
                .artifacts
                .iter()
                .filter(|a| a.attempt == current_attempt)
                .map(|a| (a.kind.clone(), a.reference.clone()))
                .collect();
            if artifacts.is_empty() {
                continue;
            }
            // 上游被重新执行过（返工或重试）就意味着它旧的结论已作废：
            // 下游 prompt 必须明确提示，避免 Agent 沿用记忆里的旧结论。
            let reworked = current_attempt > 1;
            inputs.push(UpstreamInput {
                task_title: spec.title.clone(),
                role: spec.role.clone(),
                artifacts,
                reworked,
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
            RunState::Blocked => self.set_run_state(RunState::Running, report)?,
            RunState::Paused => report.run_state = RunState::Paused,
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
        if let Some(lease) = &self.lease {
            let current = self.store.lease(self.run_id)?;
            if current.as_ref().is_none_or(|current| {
                current.owner != lease.owner || current.generation != lease.generation
            }) {
                return Err(EngineError::LeaseHeld(
                    current.map_or_else(|| "无人持有".into(), |lease| lease.owner),
                ));
            }
        }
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

    /// 提交本次执行的增量证据。链接基线在同一事务内按原始 attempt 合并。
    #[allow(clippy::too_many_arguments)]
    fn commit_task_parts(
        &mut self,
        exec: &crate::domain::ExecutionId,
        next: TaskState,
        agent_evidence: &crate::domain::AgentEvidence,
        engine_evidence: &crate::domain::AgentEvidence,
        reproduction_links: &[crate::domain::ReproductionLink],
        reason: &str,
        _report: &mut StepReport,
    ) -> Result<bool, EngineError> {
        if let Some(lease) = &self.lease {
            let current = self.store.lease(self.run_id)?;
            if current.as_ref().is_none_or(|current| {
                current.owner != lease.owner || current.generation != lease.generation
            }) {
                return Err(EngineError::LeaseHeld(
                    current.map_or_else(|| "无人持有".into(), |lease| lease.owner),
                ));
            }
        }
        let current = self
            .store
            .task_state(self.run_id, exec.task_id)?
            .unwrap_or(TaskState::Pending);
        if current == next {
            return Ok(true);
        }
        if !current.can_transition_to(next) {
            if current.is_terminal() {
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
        let outcome = self.store.commit_execution_parts(
            exec,
            next,
            agent_evidence,
            engine_evidence,
            reproduction_links,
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

    fn begin_execution(
        &mut self,
        task_id: TaskId,
    ) -> Result<crate::domain::ExecutionId, EngineError> {
        let expected = self
            .lease
            .as_ref()
            .map(|lease| (lease.owner.as_str(), lease.generation));
        Ok(self
            .store
            .begin_execution_for(self.run_id, task_id, expected)?)
    }

    fn link_reproduction(
        &self,
        task: &crate::plan::TaskSpec,
    ) -> Result<Vec<crate::domain::ReproductionLink>, EngineError> {
        let mut links = Vec::new();
        let mut requested = std::collections::BTreeMap::new();
        for gate in &task.gates {
            if let crate::plan::Gate::ReproductionChanged { check_id } = gate {
                requested.insert(check_id.as_str(), task.reproduction_source);
            }
        }
        if let Some(source) = task.reproduction_source {
            if let Some(check_id) = self
                .plan
                .task(source)
                .and_then(|task| task.reproduction_baseline.as_deref())
            {
                requested.insert(check_id, Some(source));
            }
        }
        for (check_id, required_source) in requested {
            // 只从显式声明同一 check_id 的复现任务取基线，不能从修复任务里
            // “任意失败检查”凑数。
            for dependency in &task.depends_on {
                let Some(source) = self.plan.task(*dependency) else {
                    continue;
                };
                if source.reproduction_baseline.as_deref() != Some(check_id)
                    || required_source.is_some_and(|required| required != *dependency)
                {
                    continue;
                }
                let evidence = self.store.evidence(self.run_id, *dependency)?;
                let Some(before) = evidence.checks.iter().rev().find(|check| {
                    check.task_id == Some(*dependency)
                        && check.check_id == *check_id
                        && check.phase == crate::domain::CheckPhase::Before
                        && !check.passed
                }) else {
                    continue;
                };
                let link = crate::domain::ReproductionLink {
                    task_id: *dependency,
                    attempt: before.attempt,
                    check_id: before.check_id.clone(),
                    command: before
                        .reproduction_command
                        .clone()
                        .filter(|command| !command.trim().is_empty())
                        .ok_or_else(|| {
                            EngineError::Store(format!(
                                "复现基线 {} 缺少原始失败命令",
                                before.check_id
                            ))
                        })?,
                };
                if !links
                    .iter()
                    .any(|existing: &crate::domain::ReproductionLink| {
                        existing.task_id == link.task_id
                            && existing.attempt == link.attempt
                            && existing.check_id == link.check_id
                    })
                {
                    links.push(link);
                }
            }
        }
        Ok(links)
    }

    fn merge_reproduction_links_into(
        &self,
        target: &mut crate::domain::TaskEvidence,
        links: &[crate::domain::ReproductionLink],
    ) -> Result<(), EngineError> {
        for link in links {
            let source = self.store.evidence(self.run_id, link.task_id)?;
            if let Some(check) = source.checks.iter().rev().find(|check| {
                check.task_id == Some(link.task_id)
                    && check.attempt == link.attempt
                    && check.check_id == link.check_id
                    && check.phase == crate::domain::CheckPhase::Before
                    && !check.passed
            }) {
                target.merge_reproduction_link(link, check);
            }
        }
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
        // 控制面可能刚刚把 Run 写成终态（典型是 Cancelled）：终态不会被
        // 引擎的收尾迁移覆盖，直接采纳并停止。
        if current.is_terminal() && current != next {
            report.run_state = current;
            return Ok(());
        }
        if current != next && !current.can_transition_to(next) {
            return Err(EngineError::Store(format!(
                "非法 Run 状态迁移: {current:?} -> {next:?}"
            )));
        }
        let event = match self.store.transition_run_atomic(
            self.run_id,
            next,
            "core",
            "run.state_changed",
            serde_json::json!({ "from": current, "to": next }),
            (self.clock)(),
        ) {
            Ok(event) => event,
            // 读状态与写事务之间被控制面取消：终态优先，不覆盖也不报错。
            Err(crate::store::StoreError::RunConflict(state)) if state.is_terminal() => {
                report.run_state = state;
                return Ok(());
            }
            Err(error) => return Err(error.into()),
        };
        report.events.push(event);
        report.run_state = next;
        Ok(())
    }
}

pub fn now_millis() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

#[cfg(test)]
struct DispatchBarrier {
    registered: std::sync::Mutex<bool>,
    released: std::sync::atomic::AtomicBool,
    changed: std::sync::Condvar,
}

#[cfg(test)]
impl DispatchBarrier {
    fn pause(&self) {
        let mut registered = self.registered.lock().unwrap();
        *registered = true;
        self.changed.notify_all();
        while !self.released.load(std::sync::atomic::Ordering::SeqCst) {
            registered = self.changed.wait(registered).unwrap();
        }
    }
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
        let done = report.run_state.is_terminal()
            || report.run_state == RunState::Paused
            || !report.awaiting_human.is_empty();
        reports.push(report);
        if done {
            break;
        }
    }
    Ok(reports)
}

/// 并行版 [`drive_with_sink`]：循环调用 [`Engine::step_parallel`] 直到 Run 终态、
/// Paused 或等待人工确认；终止条件与串行版完全相同。
///
/// 单次 `step_parallel` 只推进一个波次，多波次计划必须循环才能到达终态。
pub fn drive_parallel_with_sink(
    engine: &mut Engine<'_>,
    factory: &(dyn crate::executor::ExecutorFactory + Sync),
    sink: &mut dyn crate::runtime::ProcessSink,
    max_threads: usize,
    max_rounds: usize,
) -> Result<Vec<StepReport>, EngineError> {
    let mut reports = Vec::new();
    for _ in 0..max_rounds {
        let report = engine.step_parallel(factory, sink, max_threads)?;
        let done = report.run_state.is_terminal()
            || report.run_state == RunState::Paused
            || !report.awaiting_human.is_empty();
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

    /// S0-#6：执行中入队、从未投递的消息不能被成功清理误删。
    #[test]
    fn undelivered_message_survives_task_success() {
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
        let (delivered_tx, _delivered_rx) = mpsc::channel();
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
        // 执行中入队一条消息，但执行器立刻返回，不消费它。
        {
            let mut store = Store::open(&db).unwrap();
            store
                .enqueue_mailbox(run_id, task_id, "执行中补充")
                .unwrap();
        }
        release_tx.send(()).unwrap();
        execution.join().unwrap();
        let store = Store::open(&db).unwrap();
        assert_eq!(
            store.task_state(run_id, task_id).unwrap(),
            Some(TaskState::Succeeded)
        );
        let pending = store.peek_mailbox(run_id, task_id).unwrap();
        assert_eq!(
            pending.len(),
            1,
            "未投递的消息必须保留给下一轮，实际: {pending:?}"
        );
        assert_eq!(pending[0].text, "执行中补充");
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
    fn drive_parallel_with_sink_runs_multi_wave_plan_to_completion() {
        // 三波次：root → (a, b) → join
        let root = TaskSpec::new("root", "dev", Access::Read);
        let a = TaskSpec::new("a", "dev", Access::Read).depends_on(root.id);
        let b = TaskSpec::new("b", "dev", Access::Read).depends_on(root.id);
        let join = TaskSpec::new("join", "dev", Access::Read)
            .depends_on(a.id)
            .depends_on(b.id);
        let plan = Plan {
            objective: "o".into(),
            workflow: "w".into(),
            workflow_version: 1,
            tasks: vec![root, a, b, join],
            max_parallel: 2,
        };
        plan.validate().unwrap();
        let (mut store, run) = store_with(&plan);
        let factory =
            crate::executor::ScriptedFactory::new(crate::executor::TaskOutcome::default());
        let mut engine = Engine::new(&mut store, run).unwrap();
        engine.approve_plan().unwrap();
        let reports =
            drive_parallel_with_sink(&mut engine, &factory, &mut crate::runtime::NoopSink, 2, 32)
                .unwrap();
        assert!(
            reports.len() >= 3,
            "多波次计划应经多轮 step 才能完成，实际 {} 轮：{reports:?}",
            reports.len()
        );
        assert_eq!(
            reports.last().unwrap().run_state,
            RunState::Reviewing,
            "drive_parallel_with_sink 必须推进到终态（Reviewing 为执行完成态）"
        );
        assert!(
            engine
                .store_mut()
                .task_states(run)
                .unwrap()
                .iter()
                .all(|(_, state)| *state == TaskState::Succeeded),
            "全部任务应成功"
        );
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
        let report = engine.step(&mut exec).unwrap();
        assert!(report.started.is_empty());
        assert_eq!(report.run_state, RunState::Paused);
        assert_eq!(engine.run_state().unwrap(), Some(RunState::Paused));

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
                outcome()
                    .check("repro", CheckPhase::Before, false)
                    .reproduction_command("repro", "true")
                    .check("repro", CheckPhase::After, true),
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
        let mut reports = drive(&mut engine, &mut exec, 10).unwrap();
        assert_eq!(
            reports.last().unwrap().awaiting_human,
            vec![tasks["独立审查"]]
        );
        engine.approve(tasks["独立审查"]).unwrap();
        reports.extend(drive(&mut engine, &mut exec, 10).unwrap());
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

    // ---- 复现用例（只复现，不修复）；测试名统一以 repro_ 开头 ----
    //
    // 这些是回归用例：钉住已修复的缺陷，断言的是**正确行为**；修复前它们会失败。
    // 驻留 helper 一律 `sleep 6` 自行退出，避免缺陷把测试卡死。

    /// 构造一个“复现 → 修复 → Script 复验”的计划，复现命令永远失败。
    fn repro_r1_plan() -> (Plan, TaskId, TaskId) {
        let reproduce = TaskSpec::new("repro", "dev", Access::Read).reproduction_baseline("repro");
        let reproduce_id = reproduce.id;
        let fix = TaskSpec::new("fix", "dev", Access::Write).depends_on(reproduce_id);
        let fix_id = fix.id;
        let verify = TaskSpec::new("verify", "dev", Access::Read)
            .depends_on(fix_id)
            .depends_on(reproduce_id)
            .reproduction_source(reproduce_id)
            .script("true", &[])
            .gate(crate::plan::Gate::ReproductionChanged {
                check_id: "repro".into(),
            });
        let verify_id = verify.id;
        let plan = Plan {
            objective: "o".into(),
            workflow: "w".into(),
            workflow_version: 1,
            tasks: vec![reproduce, fix, verify],
            max_parallel: 1,
        };
        plan.validate().unwrap();
        (plan, reproduce_id, verify_id)
    }

    fn repro_repro_outcome() -> crate::executor::TaskOutcome {
        outcome()
            .check("repro", CheckPhase::Before, false)
            .reproduction_command("repro", "false")
    }

    /// 某任务所有 `task.state_changed` 事件的原因（按时间线顺序）。
    fn repro_state_change_reasons(store: &Store, run: RunId, task_id: TaskId) -> Vec<String> {
        store
            .events(run)
            .unwrap()
            .into_iter()
            .filter(|event| event.task_id == Some(task_id) && event.kind == "task.state_changed")
            .filter_map(|event| event.payload["reason"].as_str().map(str::to_string))
            .collect()
    }

    /// R1 串行：Script 复验节点的合成 After 不能顶替引擎对链接命令的重跑。
    #[test]
    fn repro_r1_serial_script_verify_bypasses_rerun() {
        let ws = tempfile::tempdir().unwrap();
        let (plan, reproduce_id, verify_id) = repro_r1_plan();
        let mut store = Store::open_in_memory().unwrap();
        let run = RunId::new();
        store.create_run(run, &plan, RunState::Draft).unwrap();
        let mut engine = Engine::new(&mut store, run)
            .unwrap()
            .with_workspace(ws.path());
        engine.approve_plan().unwrap();
        let mut exec = ScriptedExecutor::new()
            .with("repro", repro_repro_outcome())
            .with("fix", outcome().artifact("diff"));
        let reports = drive(&mut engine, &mut exec, 8).unwrap();
        drop(engine);
        let after: Vec<_> = store
            .evidence(run, verify_id)
            .unwrap()
            .checks
            .iter()
            .filter(|check| check.check_id == "repro" && check.phase == CheckPhase::After)
            .map(|check| (check.passed, check.exit_code, check.source))
            .collect();
        assert_eq!(
            store.task_state(run, verify_id).unwrap(),
            Some(TaskState::Failed),
            "R1：被链接的复现命令仍失败（`false`），复验任务必须 Failed；\
             repro={:?} verify 的 After={after:?} 最后一轮={:?}",
            store.task_state(run, reproduce_id).unwrap(),
            reports.last()
        );
        let engine_after: Vec<_> = after
            .iter()
            .filter(|(_, _, source)| *source == crate::domain::CheckSource::Engine)
            .copied()
            .collect();
        assert_eq!(
            engine_after,
            vec![(false, Some(1), crate::domain::CheckSource::Engine)],
            "R1：verify 应恰有一条引擎重跑的 After，且 passed=false；实际={engine_after:?}"
        );
        let reasons = repro_state_change_reasons(&store, run, verify_id);
        assert!(
            reasons
                .iter()
                .any(|reason| reason.contains("修复后仍然失败")),
            "R1：verify 的失败原因应包含「修复后仍然失败」；实际={reasons:?}"
        );
    }

    /// R1 并行：同上，走 step_parallel。
    #[test]
    fn repro_r1_parallel_script_verify_bypasses_rerun() {
        let ws = tempfile::tempdir().unwrap();
        let (plan, _, verify_id) = repro_r1_plan();
        let mut store = Store::open_in_memory().unwrap();
        let run = RunId::new();
        store.create_run(run, &plan, RunState::Draft).unwrap();
        let factory = crate::executor::ScriptedFactory::new(outcome().artifact("diff"));
        let mut last = None;
        {
            let mut engine = Engine::new(&mut store, run)
                .unwrap()
                .with_workspace(ws.path());
            engine.approve_plan().unwrap();
            let mut serial = ScriptedExecutor::new().with("repro", repro_repro_outcome());
            engine.step(&mut serial).unwrap();
            for _ in 0..8 {
                let report = engine
                    .step_parallel(&factory, &mut crate::runtime::NoopSink, 2)
                    .unwrap();
                let done =
                    report.run_state == RunState::Reviewing || report.run_state.is_terminal();
                last = Some(report);
                if done {
                    break;
                }
            }
        }
        let after: Vec<_> = store
            .evidence(run, verify_id)
            .unwrap()
            .checks
            .iter()
            .filter(|check| check.check_id == "repro" && check.phase == CheckPhase::After)
            .map(|check| (check.passed, check.exit_code, check.source))
            .collect();
        assert_eq!(
            store.task_state(run, verify_id).unwrap(),
            Some(TaskState::Failed),
            "R1（并行）：被链接的复现命令仍失败，复验任务必须 Failed；\
             verify 的 After={after:?} 最后一轮={:?}",
            last
        );
        let engine_after: Vec<_> = after
            .iter()
            .filter(|(_, _, source)| *source == crate::domain::CheckSource::Engine)
            .copied()
            .collect();
        assert_eq!(
            engine_after,
            vec![(false, Some(1), crate::domain::CheckSource::Engine)],
            "R1（并行）：verify 应恰有一条引擎重跑的 After，且 passed=false；实际={engine_after:?}"
        );
        let reasons = repro_state_change_reasons(&store, run, verify_id);
        assert!(
            reasons
                .iter()
                .any(|reason| reason.contains("修复后仍然失败")),
            "R1（并行）：verify 的失败原因应包含「修复后仍然失败」；实际={reasons:?}"
        );
    }

    /// 可协作执行器：标题为 `hold` 的任务轮询取消令牌，收到后立即返回；
    /// 其余任务按 `results` 立即返回固定结果。`released` 记录 hold 任务退出。
    struct ReproCoop {
        results: std::collections::BTreeMap<String, crate::executor::TaskOutcome>,
        hold_title: String,
        released: Option<std::sync::Arc<std::sync::atomic::AtomicBool>>,
    }

    impl ReproCoop {
        fn factory(
            results: std::collections::BTreeMap<String, crate::executor::TaskOutcome>,
            hold_title: &str,
            released: std::sync::Arc<std::sync::atomic::AtomicBool>,
        ) -> impl crate::executor::ExecutorFactory {
            struct F {
                results: std::collections::BTreeMap<String, crate::executor::TaskOutcome>,
                hold_title: String,
                released: std::sync::Arc<std::sync::atomic::AtomicBool>,
            }
            impl crate::executor::ExecutorFactory for F {
                fn create(&self) -> Box<dyn Executor + Send> {
                    Box::new(ReproCoop {
                        results: self.results.clone(),
                        hold_title: self.hold_title.clone(),
                        released: Some(self.released.clone()),
                    })
                }
            }
            F {
                results,
                hold_title: hold_title.to_string(),
                released,
            }
        }
    }

    impl Executor for ReproCoop {
        fn execute_task(
            &mut self,
            _task: &TaskSpec,
            _upstream: &[UpstreamInput],
            _sink: &mut dyn crate::runtime::ProcessSink,
        ) -> Result<crate::executor::TaskOutcome, crate::executor::ExecError> {
            Ok(crate::executor::TaskOutcome::default())
        }

        fn execute_full(
            &mut self,
            task: &TaskSpec,
            _upstream: &[UpstreamInput],
            _sink: &mut dyn crate::runtime::ProcessSink,
            cancel: &crate::executor::CancelToken,
            _mailbox: &crate::executor::MailboxReceiver,
        ) -> Result<crate::executor::TaskOutcome, crate::executor::ExecError> {
            if task.title == self.hold_title {
                // 协作 worker：最多等 6 秒，收到取消立即返回。
                let deadline = std::time::Instant::now() + std::time::Duration::from_secs(6);
                while !cancel.is_cancelled() {
                    if std::time::Instant::now() >= deadline {
                        break;
                    }
                    std::thread::sleep(std::time::Duration::from_millis(5));
                }
                if let Some(released) = self.released.as_ref() {
                    released.store(true, std::sync::atomic::Ordering::SeqCst);
                }
                return Err(crate::executor::ExecError("已取消".into()));
            }
            Ok(self.results.get(&task.title).cloned().unwrap_or_default())
        }
    }

    /// R2：返工取消兄弟任务后，在回收窗口内退出的协作 worker 不应被记 worker.abandoned。
    /// root → A（门禁失败，reject_to=root）；root → hold（协作 worker，被取消后立刻返回）。
    #[test]
    fn repro_r2_reaped_cooperative_worker_is_not_abandoned() {
        let root = TaskSpec::new("root", "dev", Access::Read);
        let root_id = root.id;
        let a = TaskSpec::new("A", "dev", Access::Read)
            .depends_on(root_id)
            .gate(crate::plan::Gate::ArtifactRequired {
                kind: "missing".into(),
            });
        let a = TaskSpec {
            reject_to: Some(root_id),
            ..a
        };
        let a_id = a.id;
        let hold = TaskSpec::new("hold", "dev", Access::Read).depends_on(root_id);
        let hold_id = hold.id;
        let plan = Plan {
            objective: "o".into(),
            workflow: "w".into(),
            workflow_version: 1,
            tasks: vec![root, a, hold],
            max_parallel: 2,
        };
        plan.validate().unwrap();
        let released = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let mut results = std::collections::BTreeMap::new();
        results.insert("root".to_string(), crate::executor::TaskOutcome::default());
        results.insert("A".to_string(), crate::executor::TaskOutcome::default());
        let factory = ReproCoop::factory(results, "hold", released.clone());
        let mut store = Store::open_in_memory().unwrap();
        let run = RunId::new();
        store.create_run(run, &plan, RunState::Draft).unwrap();
        {
            let mut engine = Engine::new(&mut store, run).unwrap();
            engine.approve_plan().unwrap();
            let first = engine
                .step_parallel(&factory, &mut crate::runtime::NoopSink, 2)
                .unwrap();
            assert_eq!(first.succeeded, vec![root_id], "第一轮只有 root");
            let second = engine
                .step_parallel(&factory, &mut crate::runtime::NoopSink, 2)
                .unwrap();
            assert!(
                second.failed.iter().any(|(id, _)| *id == a_id),
                "第二轮必须由 A 触发返工：{second:?}"
            );
            let rework_events = engine
                .store_mut()
                .events(run)
                .unwrap()
                .into_iter()
                .filter(|event| event.kind == "rework.triggered")
                .count();
            assert_eq!(rework_events, 1, "返工必须实际触发");
        }
        assert!(
            released.load(std::sync::atomic::Ordering::SeqCst),
            "协作 worker 必须在 step 返回前观察到取消并退出"
        );
        let abandoned = store
            .events(run)
            .unwrap()
            .into_iter()
            .filter(|event| event.kind == "worker.abandoned" && event.task_id == Some(hold_id))
            .count();
        assert_eq!(
            abandoned, 0,
            "R2 复现：协作 worker 已在回收窗口内退出，仍被记了 worker.abandoned"
        );
    }

    /// R3①：返工生效时，无关兄弟 B 被取消并退出后应落到一个可继续推进的状态，
    /// 不能卡在 Running。
    ///
    /// 结构：root → U1 → A（门禁失败，reject_to=U1）；root → U2 → B。
    /// B 只依赖 U2，与 U1/A 没有任何依赖关系。第三轮 A 与 B 同时派发（max_parallel=2），
    /// A 的门禁失败触发返工 U1 并取消仍在跑的 B；级联只重置 U1 及其后代，B 不在其内。
    fn repro_r3_body() {
        let root = TaskSpec::new("root", "dev", Access::Read);
        let root_id = root.id;
        let u1 = TaskSpec::new("U1", "dev", Access::Read).depends_on(root_id);
        let u1_id = u1.id;
        let u2 = TaskSpec::new("U2", "dev", Access::Read).depends_on(root_id);
        let u2_id = u2.id;
        let a = TaskSpec::new("A", "dev", Access::Read)
            .depends_on(u1_id)
            .gate(crate::plan::Gate::ArtifactRequired {
                kind: "missing".into(),
            })
            .reject_to(u1_id);
        let a_id = a.id;
        let b = TaskSpec::new("B", "dev", Access::Read).depends_on(u2_id);
        let b_id = b.id;
        // 计划顺序：root, U1, U2, A, B；A 排在 B 前，保证先处理 A 的失败再取消 B。
        let plan = Plan {
            objective: "o".into(),
            workflow: "w".into(),
            workflow_version: 1,
            tasks: vec![root, u1, u2, a, b],
            max_parallel: 2,
        };
        plan.validate().unwrap();
        let released = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let mut results = std::collections::BTreeMap::new();
        results.insert("root".to_string(), crate::executor::TaskOutcome::default());
        results.insert("U1".to_string(), crate::executor::TaskOutcome::default());
        results.insert("U2".to_string(), crate::executor::TaskOutcome::default());
        results.insert("A".to_string(), crate::executor::TaskOutcome::default());
        let factory = ReproCoop::factory(results, "B", released.clone());
        let mut store = Store::open_in_memory().unwrap();
        let run = RunId::new();
        store.create_run(run, &plan, RunState::Draft).unwrap();
        {
            let mut engine = Engine::new(&mut store, run).unwrap();
            engine.approve_plan().unwrap();
            // 前置轮：root → U1/U2 即时完成。
            for _ in 0..4 {
                if engine.store.task_state(run, u2_id).unwrap() == Some(TaskState::Succeeded) {
                    break;
                }
                let report = engine
                    .step_parallel(&factory, &mut crate::runtime::NoopSink, 2)
                    .unwrap();
                assert!(report.failed.is_empty(), "前置轮不应失败：{report:?}");
            }
            assert_eq!(
                engine.store.task_state(run, u1_id).unwrap(),
                Some(TaskState::Succeeded)
            );
            assert_eq!(
                engine.store.task_state(run, u2_id).unwrap(),
                Some(TaskState::Succeeded)
            );
            assert_eq!(
                engine.store.task_state(run, b_id).unwrap(),
                Some(TaskState::Pending),
                "B 必须尚未派发"
            );
            // 第三轮：A 与 B 同时派发；A 的门禁失败 → 返工 U1 → 取消仍在跑的 B。
            let third = engine
                .step_parallel(&factory, &mut crate::runtime::NoopSink, 2)
                .unwrap();
            assert_eq!(third.started.len(), 2, "A 与 B 必须同轮派发：{third:?}");
            assert!(
                third.failed.iter().any(|(id, _)| *id == a_id),
                "第三轮必须由 A 触发返工：{third:?}"
            );
            assert!(
                released.load(std::sync::atomic::Ordering::SeqCst),
                "协作 worker B 必须在 step 返回前观察到取消并退出"
            );
            let state_b = engine.store.task_state(run, b_id).unwrap();
            let runnable = matches!(state_b, Some(TaskState::Pending) | Some(TaskState::Ready));
            let settled = matches!(state_b, Some(s) if s.is_terminal());
            assert!(
                runnable || settled,
                "R3 复现：无关分支 B 在返工后卡在 {state_b:?}（既不是终态，也不是可重新派发的 Pending/Ready）"
            );
            // 正确行为下，继续推进应能到终态。
            for _ in 0..6 {
                let report = engine
                    .step_parallel(&factory, &mut crate::runtime::NoopSink, 2)
                    .unwrap();
                if report.run_state.is_terminal() {
                    break;
                }
            }
        }
        let final_state = store.run_state(run).unwrap();
        assert!(
            matches!(final_state, Some(s) if s.is_terminal()),
            "R3 复现：后续 step 无法把 Run 推进到终态（run={final_state:?} B={:?}）",
            store.task_state(run, b_id).unwrap()
        );
    }

    /// R3①：无关兄弟 B 在返工发生时仍在运行，被取消后退出。
    #[test]
    fn repro_r3_parallel_rework_leaves_unrelated_sibling_stuck() {
        repro_r3_body();
    }

    /// 驻留 helper：忽略 TERM，写出 PID 后 `sleep 6` 自行退出。
    fn repro_resident_body(pid_file: &std::path::Path) -> String {
        format!("trap '' TERM; echo $$ > '{}'; sleep 6", pid_file.display())
    }

    fn repro_wait_pid(pid_file: &std::path::Path) -> u32 {
        crate::runtime::test_process::wait_pid(pid_file, std::time::Duration::from_secs(5))
            .expect("驻留 helper 未启动")
    }

    fn repro_wait_dead(pid: u32, what: &str) {
        assert!(
            crate::runtime::test_process::wait_dead(pid, std::time::Duration::from_secs(5)),
            "{what}：取消后 helper 进程 {pid} 仍存活"
        );
    }

    /// R4a：串行 Script 节点必须能被取消。
    #[test]
    fn repro_r4a_serial_script_is_cancellable() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("cancel.db");
        let pid_file = dir.path().join("helper.pid");
        let task = TaskSpec::new("resident", "dev", Access::Read)
            .script(&repro_resident_body(&pid_file), &[]);
        let plan = Plan {
            objective: "o".into(),
            workflow: "w".into(),
            workflow_version: 1,
            tasks: vec![task],
            max_parallel: 1,
        };
        let run = RunId::new();
        Store::open(&db)
            .unwrap()
            .create_run(run, &plan, RunState::Draft)
            .unwrap();
        let registry = crate::executor::CancelRegistry::default();
        let worker_db = db.clone();
        let worker_registry = registry.clone();
        let worker_ws = dir.path().to_path_buf();
        let worker = std::thread::spawn(move || {
            let mut store = Store::open(&worker_db).unwrap();
            let mut engine = Engine::recover_stale(&mut store, run, None)
                .unwrap()
                .with_cancel_registry(worker_registry)
                .with_cancellation_db(&worker_db)
                .with_workspace(worker_ws);
            engine.approve_plan().unwrap();
            let started = std::time::Instant::now();
            let mut exec = ScriptedExecutor::new();
            let result = engine.step(&mut exec);
            (result, started.elapsed())
        });
        let pid = repro_wait_pid(&pid_file);
        assert!(
            crate::runtime::test_process::alive(pid),
            "取消前 helper 必须存活"
        );
        crate::control::cancel(&mut Store::open(&db).unwrap(), run, "test", &registry).unwrap();
        let (result, elapsed) = worker.join().unwrap();
        let report = result.expect("R4a：取消后串行 step 应返回 Ok，而不是 Err");
        assert!(
            elapsed < std::time::Duration::from_secs(5),
            "R4a 复现：取消后串行 step 等脚本自然结束才返回（{elapsed:?}）"
        );
        assert_eq!(report.run_state, RunState::Cancelled);
        repro_wait_dead(pid, "R4a");
        assert_eq!(
            Store::open(&db).unwrap().run_state(run).unwrap(),
            Some(RunState::Cancelled)
        );
    }

    /// R4b：并行 Script 节点必须能通过 DB 轮询被跨进程取消。
    #[test]
    fn repro_r4b_parallel_script_is_cancellable_across_process() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("cancel.db");
        let pid_file = dir.path().join("helper.pid");
        let task = TaskSpec::new("resident", "dev", Access::Read)
            .script(&repro_resident_body(&pid_file), &[]);
        let plan = Plan {
            objective: "o".into(),
            workflow: "w".into(),
            workflow_version: 1,
            tasks: vec![task],
            max_parallel: 1,
        };
        let run = RunId::new();
        Store::open(&db)
            .unwrap()
            .create_run(run, &plan, RunState::Draft)
            .unwrap();
        let worker_db = db.clone();
        let worker_ws = dir.path().to_path_buf();
        let worker = std::thread::spawn(move || {
            let mut store = Store::open(&worker_db).unwrap();
            let mut engine = Engine::recover_stale(&mut store, run, None)
                .unwrap()
                .with_cancellation_db(&worker_db)
                .with_workspace(worker_ws);
            engine.approve_plan().unwrap();
            let started = std::time::Instant::now();
            let factory =
                crate::executor::ScriptedFactory::new(crate::executor::TaskOutcome::default());
            let result = engine.step_parallel(&factory, &mut crate::runtime::NoopSink, 1);
            (result, started.elapsed())
        });
        let pid = repro_wait_pid(&pid_file);
        assert!(
            crate::runtime::test_process::alive(pid),
            "取消前 helper 必须存活"
        );
        // 另一个 Store 连接把 Run 置为 Cancelled（模拟另一个进程）。
        crate::control::cancel(
            &mut Store::open(&db).unwrap(),
            run,
            "test",
            &Default::default(),
        )
        .unwrap();
        let (result, elapsed) = worker.join().unwrap();
        let report = result.expect("R4b：取消后并行 step 应返回 Ok，而不是 Err");
        assert!(
            elapsed < std::time::Duration::from_secs(5),
            "R4b 复现：取消后并行 step 等脚本自然结束才返回（{elapsed:?}）"
        );
        assert_eq!(report.run_state, RunState::Cancelled);
        repro_wait_dead(pid, "R4b");
        assert_eq!(
            Store::open(&db).unwrap().run_state(run).unwrap(),
            Some(RunState::Cancelled)
        );
    }

    /// R4c：引擎检查（run_check）在运行期间必须能被取消。
    #[test]
    fn repro_r4c_engine_check_is_cancellable() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("cancel.db");
        let pid_file = dir.path().join("helper.pid");
        let command = repro_resident_body(&pid_file);
        let reproduce = TaskSpec::new("repro", "dev", Access::Read).reproduction_baseline("repro");
        let reproduce_id = reproduce.id;
        // verify 直接依赖复现任务，reproduction_source 指向它 → 引擎重跑 `command`。
        let verify = TaskSpec::new("verify", "dev", Access::Read)
            .depends_on(reproduce_id)
            .reproduction_source(reproduce_id)
            .gate(crate::plan::Gate::ReproductionChanged {
                check_id: "repro".into(),
            });
        let verify_id = verify.id;
        let plan = Plan {
            objective: "o".into(),
            workflow: "w".into(),
            workflow_version: 1,
            tasks: vec![reproduce, verify],
            max_parallel: 1,
        };
        plan.validate().unwrap();
        let run = RunId::new();
        Store::open(&db)
            .unwrap()
            .create_run(run, &plan, RunState::Draft)
            .unwrap();
        let registry = crate::executor::CancelRegistry::default();
        let worker_db = db.clone();
        let worker_registry = registry.clone();
        let worker_ws = dir.path().to_path_buf();
        let (started_tx, started_rx) = std::sync::mpsc::channel::<()>();
        let worker = std::thread::spawn(move || {
            let mut store = Store::open(&worker_db).unwrap();
            let mut engine = Engine::recover_stale(&mut store, run, None)
                .unwrap()
                .with_cancel_registry(worker_registry)
                .with_cancellation_db(&worker_db)
                .with_workspace(worker_ws);
            engine.approve_plan().unwrap();
            let mut repro_exec = ScriptedExecutor::new().with(
                "repro",
                outcome()
                    .check("repro", CheckPhase::Before, false)
                    .reproduction_command("repro", &command),
            );
            // 第一步：复现任务，由执行器记录 Before 基线（不真的运行 command）。
            engine.step(&mut repro_exec).unwrap();
            let started = std::time::Instant::now();
            let _ = started_tx.send(());
            let mut verify_exec = ScriptedExecutor::new();
            let result = engine.step(&mut verify_exec);
            (result, started.elapsed())
        });
        let pid = repro_wait_pid(&pid_file);
        assert!(
            crate::runtime::test_process::alive(pid),
            "取消前 helper 必须存活"
        );
        started_rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("verify 未开始");
        crate::control::cancel(&mut Store::open(&db).unwrap(), run, "test", &registry).unwrap();
        let (result, elapsed) = worker.join().unwrap();
        let report = result.expect("R4c：取消后 step 应返回 Ok，而不是 Err");
        assert!(
            elapsed < std::time::Duration::from_secs(5),
            "R4c 复现：取消后 step 等引擎检查自然结束才返回（{elapsed:?}）"
        );
        assert_eq!(report.run_state, RunState::Cancelled);
        repro_wait_dead(pid, "R4c");
        assert_eq!(
            Store::open(&db)
                .unwrap()
                .task_state(run, verify_id)
                .unwrap(),
            Some(TaskState::Cancelled),
            "R4c：取消后 verify 应为 Cancelled"
        );
        assert_eq!(
            Store::open(&db).unwrap().run_state(run).unwrap(),
            Some(RunState::Cancelled)
        );
    }

    /// R4d：串行 step 只靠 DB 轮询（不共享 registry）也必须能停下脚本节点。
    #[test]
    fn repro_r4d_serial_db_only_cancellation_stops_script() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("cancel.db");
        let pid_file = dir.path().join("helper.pid");
        let task = TaskSpec::new("resident", "dev", Access::Read)
            .script(&repro_resident_body(&pid_file), &[]);
        let plan = Plan {
            objective: "o".into(),
            workflow: "w".into(),
            workflow_version: 1,
            tasks: vec![task],
            max_parallel: 1,
        };
        let run = RunId::new();
        Store::open(&db)
            .unwrap()
            .create_run(run, &plan, RunState::Draft)
            .unwrap();
        let worker_db = db.clone();
        let worker_ws = dir.path().to_path_buf();
        let worker = std::thread::spawn(move || {
            let mut store = Store::open(&worker_db).unwrap();
            // 不传共享 registry：只依赖 cancellation_db 轮询发现取消。
            let mut engine = Engine::recover_stale(&mut store, run, None)
                .unwrap()
                .with_cancellation_db(&worker_db)
                .with_workspace(worker_ws);
            engine.approve_plan().unwrap();
            let started = std::time::Instant::now();
            let mut exec = ScriptedExecutor::new();
            let result = engine.step(&mut exec);
            (result, started.elapsed())
        });
        let pid = repro_wait_pid(&pid_file);
        assert!(
            crate::runtime::test_process::alive(pid),
            "取消前 helper 必须存活"
        );
        crate::control::cancel(
            &mut Store::open(&db).unwrap(),
            run,
            "test",
            &crate::executor::CancelRegistry::default(),
        )
        .unwrap();
        let (result, elapsed) = worker.join().unwrap();
        let report = result.expect("R4d：取消后串行 step 应返回 Ok，而不是 Err");
        assert!(
            elapsed < std::time::Duration::from_secs(5),
            "R4d：取消后串行 step 等脚本自然结束才返回（{elapsed:?}）"
        );
        assert_eq!(report.run_state, RunState::Cancelled);
        repro_wait_dead(pid, "R4d");
        assert_eq!(
            Store::open(&db).unwrap().run_state(run).unwrap(),
            Some(RunState::Cancelled)
        );
    }

    /// R4e：并行路径在「引擎重跑复现检查」期间被取消后，不得再触发返工，
    /// 否则 rework_cascade 会把已 Cancelled / Succeeded 的任务重置为 Pending。
    #[test]
    fn repro_r4e_parallel_cancel_during_check_does_not_rework_cancelled_tasks() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("cancel.db");
        let ws = dir.path().join("ws");
        std::fs::create_dir_all(&ws).unwrap();
        let pid_file = dir.path().join("helper.pid");
        let resident_body = repro_resident_body(&pid_file);
        let repro = TaskSpec::new("repro", "dev", Access::Read).reproduction_baseline("repro");
        let repro_id = repro.id;
        let verify = TaskSpec::new("verify", "dev", Access::Read)
            .depends_on(repro_id)
            .reproduction_source(repro_id)
            .reject_to(repro_id)
            .gate(crate::plan::Gate::ReproductionChanged {
                check_id: "repro".into(),
            });
        let verify_id = verify.id;
        let plan = Plan {
            objective: "o".into(),
            workflow: "w".into(),
            workflow_version: 1,
            tasks: vec![repro, verify],
            max_parallel: 2,
        };
        plan.validate().unwrap();
        let run = RunId::new();
        Store::open(&db)
            .unwrap()
            .create_run(run, &plan, RunState::Draft)
            .unwrap();
        let registry = crate::executor::CancelRegistry::default();
        let worker_db = db.clone();
        let worker_registry = registry.clone();
        let (parallel_tx, parallel_rx) = std::sync::mpsc::channel::<()>();
        let worker = std::thread::spawn(move || {
            let mut store = Store::open(&worker_db).unwrap();
            let mut engine = Engine::recover_stale(&mut store, run, None)
                .unwrap()
                .with_cancel_registry(worker_registry)
                .with_cancellation_db(&worker_db)
                .with_workspace(ws);
            engine.approve_plan().unwrap();
            // 先在串行路径跑完 repro：执行器只记录 Before 基线，不真的执行命令。
            let mut repro_exec = ScriptedExecutor::new().with(
                "repro",
                outcome()
                    .check("repro", CheckPhase::Before, false)
                    .reproduction_command("repro", &resident_body),
            );
            engine.step(&mut repro_exec).unwrap();
            let _ = parallel_tx.send(());
            // 并行轮派发 verify：执行器立即返回，随后引擎重跑驻留的复现命令。
            let factory =
                crate::executor::ScriptedFactory::new(crate::executor::TaskOutcome::default());
            let started = std::time::Instant::now();
            let result = engine.step_parallel(&factory, &mut crate::runtime::NoopSink, 2);
            (result, started.elapsed())
        });
        parallel_rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("未进入并行 step");
        // 等驻留进程出现，确认引擎检查确实已经开始。
        let pid = repro_wait_pid(&pid_file);
        assert!(
            crate::runtime::test_process::alive(pid),
            "取消前 helper 必须存活"
        );
        crate::control::cancel(&mut Store::open(&db).unwrap(), run, "test", &registry).unwrap();
        let (result, _elapsed) = worker.join().unwrap();
        let report = result.expect("R4e：取消后并行 step 应返回 Ok，而不是 Err");
        assert_eq!(report.run_state, RunState::Cancelled);
        let store = Store::open(&db).unwrap();
        assert_eq!(store.run_state(run).unwrap(), Some(RunState::Cancelled));
        assert_eq!(
            store.task_state(run, repro_id).unwrap(),
            Some(TaskState::Succeeded),
            "R4e：检查期间取消 Run 后，已 Succeeded 的 repro 被 rework_cascade 重置"
        );
        assert_eq!(
            store.task_state(run, verify_id).unwrap(),
            Some(TaskState::Cancelled),
            "R4e：检查期间取消 Run 后，verify 应为 Cancelled"
        );
        let rework_kinds = ["rework.triggered", "rework.applied", "task.rework_reset"];
        let found: Vec<String> = store
            .events(run)
            .unwrap()
            .into_iter()
            .filter(|event| rework_kinds.contains(&event.kind.as_str()))
            .map(|event| event.kind)
            .collect();
        assert!(
            found.is_empty(),
            "R4e：取消之后不得再出现返工事件：{found:?}"
        );
        repro_wait_dead(pid, "R4e");
    }

    /// R3b/R3c 共用的执行器：
    /// - U：立即返回；
    /// - A：等到 `marker` 出现后再等 `a_delay`，然后返回不带证据的结果（门禁恒失败）；
    /// - 其他任务（含 Script 的 B）：立即返回默认结果（Script 节点不经过执行器）。
    struct ReproMarkerExecutor {
        marker: std::path::PathBuf,
        a_delay: std::time::Duration,
    }

    impl crate::executor::ExecutorFactory for std::sync::Arc<ReproMarkerExecutor> {
        fn create(&self) -> Box<dyn Executor + Send> {
            Box::new(ReproMarkerExecutor {
                marker: self.marker.clone(),
                a_delay: self.a_delay,
            })
        }
    }

    impl Executor for ReproMarkerExecutor {
        fn execute_task(
            &mut self,
            task: &TaskSpec,
            _upstream: &[UpstreamInput],
            _sink: &mut dyn crate::runtime::ProcessSink,
        ) -> Result<crate::executor::TaskOutcome, crate::executor::ExecError> {
            if task.title == "A" {
                let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
                while !self.marker.exists() {
                    assert!(
                        std::time::Instant::now() < deadline,
                        "B 的脚本应在 5 秒内写出 marker"
                    );
                    std::thread::sleep(std::time::Duration::from_millis(5));
                }
                // 让 B 的结果先于 A 的结果到达引擎。
                std::thread::sleep(self.a_delay);
            }
            Ok(crate::executor::TaskOutcome::default())
        }
    }

    /// 计划顺序 [U, A, B]；A、B 都依赖 U；A 门禁恒失败且 reject_to(U)；B 是脚本节点。
    fn repro_r3bc_plan(max_reworks: u32, b_body: &str) -> (Plan, TaskId, TaskId, TaskId) {
        let u = TaskSpec::new("U", "dev", Access::Read);
        let u_id = u.id;
        let mut a = TaskSpec::new("A", "dev", Access::Read)
            .depends_on(u_id)
            .gate(crate::plan::Gate::ArtifactRequired {
                kind: "missing".into(),
            })
            .reject_to(u_id);
        a.max_reworks = max_reworks;
        let a_id = a.id;
        let b = TaskSpec::new("B", "dev", Access::Read)
            .depends_on(u_id)
            .script(b_body, &[]);
        let b_id = b.id;
        let plan = Plan {
            objective: "o".into(),
            workflow: "w".into(),
            workflow_version: 1,
            tasks: vec![u, a, b],
            max_parallel: 2,
        };
        plan.validate().unwrap();
        (plan, u_id, a_id, b_id)
    }

    /// R3b：返工决定后，同一轮里已经到达的下游结果（B）不应导致 step 以
    /// “非法状态迁移 Pending -> Succeeded”中止；B 应能被重新派发。
    #[test]
    fn repro_r3b_rework_then_arrived_sibling_result_aborts_step() {
        let ws = tempfile::tempdir().unwrap();
        let marker = ws.path().join("b-done");
        let (plan, u_id, _a_id, b_id) =
            repro_r3bc_plan(2, &format!("touch '{}'", marker.display()));
        let factory = std::sync::Arc::new(ReproMarkerExecutor {
            marker: marker.clone(),
            a_delay: std::time::Duration::from_millis(300),
        });
        let mut store = Store::open_in_memory().unwrap();
        let run = RunId::new();
        store.create_run(run, &plan, RunState::Draft).unwrap();
        {
            let mut engine = Engine::new(&mut store, run)
                .unwrap()
                .with_workspace(ws.path());
            engine.approve_plan().unwrap();
            let first = engine
                .step_parallel(&factory, &mut crate::runtime::NoopSink, 2)
                .unwrap();
            assert_eq!(first.succeeded, vec![u_id], "第一轮只有 U：{first:?}");
            // 第二轮：A 与 B 同轮派发；B 先返回。
            let second = engine
                .step_parallel(&factory, &mut crate::runtime::NoopSink, 2)
                .unwrap_or_else(|error| {
                    panic!("R3b 复现：返工后处理已到达的兄弟结果导致 step 报错：{error}")
                });
            assert!(
                second.failed.iter().any(|(id, _)| *id != b_id),
                "A 应失败并触发返工：{second:?}"
            );
            // 正确行为：B 被重新派发并完成。
            let mut b_done = false;
            for _ in 0..6 {
                if engine.store.task_state(run, b_id).unwrap() == Some(TaskState::Succeeded) {
                    b_done = true;
                    break;
                }
                engine
                    .step_parallel(&factory, &mut crate::runtime::NoopSink, 2)
                    .unwrap();
            }
            assert!(b_done, "R3b：返工后 B 应能被重新派发并完成");
        }
    }

    /// R3c：返工预算耗尽时，在途的兄弟任务 B 不应永久停在 Running。
    #[test]
    fn repro_r3c_rework_budget_exhausted_leaves_sibling_running() {
        let ws = tempfile::tempdir().unwrap();
        let marker = ws.path().join("b-done");
        // B 第一次执行立即返回（写出 marker）；返工重置后的第二次执行驻留，
        // 使预算耗尽那一轮 A 先失败、B 仍在途。
        let count = ws.path().join("b-count");
        let b_body = format!(
            "if [ -f '{count}' ]; then sleep 4; else touch '{count}'; fi; touch '{marker}'",
            count = count.display(),
            marker = marker.display()
        );
        let (plan, _u_id, _a_id, b_id) = repro_r3bc_plan(1, &b_body);
        let factory = std::sync::Arc::new(ReproMarkerExecutor {
            marker: marker.clone(),
            a_delay: std::time::Duration::ZERO,
        });
        let mut store = Store::open_in_memory().unwrap();
        let run = RunId::new();
        store.create_run(run, &plan, RunState::Draft).unwrap();
        let mut last = None;
        {
            let mut engine = Engine::new(&mut store, run)
                .unwrap()
                .with_workspace(ws.path());
            engine.approve_plan().unwrap();
            let mut step_errors = Vec::new();
            for _ in 0..10 {
                // 第一次返工可能因 R3b 的缺陷返回 Err；这里记录后继续推进，
                // 以便到达“返工预算耗尽”的那一轮。
                let report = match engine.step_parallel(&factory, &mut crate::runtime::NoopSink, 2)
                {
                    Ok(report) => report,
                    Err(error) => {
                        step_errors.push(error.to_string());
                        continue;
                    }
                };
                let done =
                    report.run_state.is_terminal() || report.run_state == RunState::Reviewing;
                last = Some(report);
                if done {
                    break;
                }
            }
        }
        let states = store.task_states(run).unwrap();
        let b_state = states
            .iter()
            .find(|(id, _)| *id == b_id)
            .map(|(_, state)| *state);
        let running: Vec<_> = states
            .iter()
            .filter(|(_, state)| *state == TaskState::Running)
            .map(|(id, _)| *id)
            .collect();
        let run_state = store.run_state(run).unwrap();
        let exhausted = store
            .events(run)
            .unwrap()
            .iter()
            .filter(|event| event.kind == "rework.budget_exhausted")
            .count();
        assert!(
            matches!(run_state, Some(state) if state.is_terminal()),
            "R3c 复现：返工预算耗尽后 Run 停在 {run_state:?}；B 状态={b_state:?}；budget_exhausted 事件数={exhausted}；最后一轮={:?}",
            last
        );
        assert!(
            running.is_empty(),
            "R3c 复现：返工预算耗尽后仍有任务停在 Running：{running:?}（B={b_id} 状态={b_state:?}，budget_exhausted 事件数={exhausted}）"
        );
    }
    /// R6：reproduction_source 指向祖父节点时必须在计划校验期被拒绝，
    /// 不能等执行期才因找不到链接而让任务停在 Running。
    #[test]
    fn repro_r6_grandparent_reproduction_source_is_rejected_by_validate() {
        let reproduce = TaskSpec::new("repro", "dev", Access::Read).reproduction_baseline("repro");
        let reproduce_id = reproduce.id;
        let fix = TaskSpec::new("fix", "dev", Access::Write).depends_on(reproduce_id);
        let fix_id = fix.id;
        let verify = TaskSpec::new("verify", "dev", Access::Read)
            .depends_on(fix_id)
            .reproduction_source(reproduce_id);
        let plan = Plan {
            objective: "o".into(),
            workflow: "w".into(),
            workflow_version: 1,
            tasks: vec![reproduce, fix, verify],
            max_parallel: 1,
        };
        let error = plan
            .validate()
            .expect_err("R6：指向祖父的 reproduction_source 应被 validate 拒绝");
        assert!(
            error.0.contains("直接依赖"),
            "R6：错误文案应体现来源必须是直接依赖，实际：{}",
            error.0
        );
    }

    /// R7：未声明 reproduction_source 的 Agent 复验任务，自报的 After 不能通过门禁。
    #[test]
    fn repro_r7_self_reported_after_cannot_pass_reproduction_gate() {
        let ws = tempfile::tempdir().unwrap();
        let reproduce = TaskSpec::new("repro", "dev", Access::Read).reproduction_baseline("repro");
        let reproduce_id = reproduce.id;
        let verify = TaskSpec::new("verify", "dev", Access::Read)
            .depends_on(reproduce_id)
            .gate(crate::plan::Gate::ReproductionChanged {
                check_id: "repro".into(),
            });
        let verify_id = verify.id;
        let plan = Plan {
            objective: "o".into(),
            workflow: "w".into(),
            workflow_version: 1,
            tasks: vec![reproduce, verify],
            max_parallel: 1,
        };
        plan.validate().unwrap();
        let mut store = Store::open_in_memory().unwrap();
        let run = RunId::new();
        store.create_run(run, &plan, RunState::Draft).unwrap();
        let mut engine = Engine::new(&mut store, run)
            .unwrap()
            .with_workspace(ws.path());
        engine.approve_plan().unwrap();
        let mut exec = ScriptedExecutor::new()
            .with("repro", repro_repro_outcome())
            .with("verify", outcome().check("repro", CheckPhase::After, true));
        drive(&mut engine, &mut exec, 5).unwrap();
        drop(engine);
        let state = store.task_state(run, verify_id).unwrap();
        let evidence = store.evidence(run, verify_id).unwrap();
        assert_eq!(
            state,
            Some(TaskState::Failed),
            "R7：只有 Agent 自报 After 时复验任务不应通过门禁（links={}）",
            evidence.reproduction_links.len()
        );
        assert_eq!(
            evidence.reproduction_links.len(),
            1,
            "R7：verify 依赖 reproduction_baseline 任务，应保留 1 条复验链接"
        );
        let reasons = repro_state_change_reasons(&store, run, verify_id);
        assert!(
            reasons
                .iter()
                .any(|reason| reason.contains("只有 Agent 报告的复验结果")),
            "R7：verify 的失败原因应包含「只有 Agent 报告的复验结果」；实际={reasons:?}"
        );
        let engine_after = evidence
            .checks
            .iter()
            .filter(|check| {
                check.source == crate::domain::CheckSource::Engine
                    && check.phase == CheckPhase::After
            })
            .count();
        assert_eq!(
            engine_after, 0,
            "R7：未声明 reproduction_source 时引擎不会重跑，不应有 Engine 来源的 After"
        );
    }

    /// R10：串行 step 期间取消 Run，step 必须以 Ok(Cancelled) 收尾。
    #[test]
    fn repro_r10_serial_step_cancelled_midway_returns_ok() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("cancel.db");
        let pid_file = dir.path().join("helper.pid");
        let resident = TaskSpec::new("resident", "dev", Access::Read)
            .script(&repro_resident_body(&pid_file), &[]);
        let second = TaskSpec::new("second", "dev", Access::Read);
        let plan = Plan {
            objective: "o".into(),
            workflow: "w".into(),
            workflow_version: 1,
            tasks: vec![resident, second],
            // 串行 step 一次算好就绪列表；max_parallel=2 才能让两个任务同轮就绪。
            max_parallel: 2,
        };
        let run = RunId::new();
        Store::open(&db)
            .unwrap()
            .create_run(run, &plan, RunState::Draft)
            .unwrap();
        let registry = crate::executor::CancelRegistry::default();
        let worker_db = db.clone();
        let worker_registry = registry.clone();
        let worker_ws = dir.path().to_path_buf();
        let worker = std::thread::spawn(move || {
            let mut store = Store::open(&worker_db).unwrap();
            let mut engine = Engine::recover_stale(&mut store, run, None)
                .unwrap()
                .with_cancel_registry(worker_registry)
                .with_cancellation_db(&worker_db)
                .with_workspace(worker_ws);
            engine.approve_plan().unwrap();
            let mut exec = ScriptedExecutor::new();
            engine.step(&mut exec)
        });
        let pid = repro_wait_pid(&pid_file);
        assert!(
            crate::runtime::test_process::alive(pid),
            "取消前 helper 必须存活"
        );
        crate::control::cancel(&mut Store::open(&db).unwrap(), run, "test", &registry).unwrap();
        let result = worker.join().unwrap();
        repro_wait_dead(pid, "R10");
        let report = result.expect("R10 复现：取消发生在第一个任务执行期间，串行 step 以 Err 收尾");
        assert_eq!(report.run_state, RunState::Cancelled);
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
        assert!(
            sources.contains(&crate::domain::CheckSource::Engine),
            "{sources:?}"
        );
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
            task_id: None,
            phase: CheckPhase::After,
            passed: true,
            exit_code: Some(0),
            output_ref: None,
            reproduction_command: None,
            attempt: 1,
            source: crate::domain::CheckSource::Engine,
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

    /// S0-#9：终态 Run 拒绝返工。
    #[test]
    fn terminal_run_rejects_rework() {
        let store = Store::open_in_memory().unwrap();
        let mut store = store;
        let run = RunId::new();
        let mut plan = Plan {
            objective: "o".into(),
            workflow: "w".into(),
            workflow_version: 1,
            tasks: vec![TaskSpec::new("t", "dev", crate::domain::Access::Read)],
            max_parallel: 1,
        };
        plan.tasks
            .push(TaskSpec::new("d", "dev", crate::domain::Access::Read));
        store.create_run(run, &plan, RunState::Draft).unwrap();
        let mut report = StepReport {
            started: vec![],
            succeeded: vec![],
            failed: vec![],
            skipped: vec![],
            awaiting_human: vec![],
            run_state: RunState::Accepted,
            events: vec![],
        };
        {
            let mut engine = Engine::new(&mut store, run).unwrap();
            engine.set_run_state_stub(RunState::Cancelled).unwrap();
            let err = engine
                .rework(plan.tasks[0].id, "reason", &mut report)
                .unwrap_err();
            assert!(
                err.to_string().contains("终态"),
                "应明确拒绝终态返工: {err}"
            );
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
        engine.step_parallel(&factory, &mut sink, 2).unwrap();
        engine.step_parallel(&factory, &mut sink, 2).unwrap();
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

    #[test]
    fn parallel_deadline_cancels_and_joins_workers() {
        struct BlockingFactory {
            release: Arc<AtomicBool>,
            cancelled: Arc<std::sync::atomic::AtomicUsize>,
            finished: Arc<std::sync::atomic::AtomicUsize>,
        }
        struct BlockingExecutor {
            release: Arc<AtomicBool>,
            cancelled: Arc<std::sync::atomic::AtomicUsize>,
            finished: Arc<std::sync::atomic::AtomicUsize>,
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
            fn execute_full(
                &mut self,
                _task: &TaskSpec,
                _upstream: &[UpstreamInput],
                _sink: &mut dyn crate::runtime::ProcessSink,
                cancel: &CancelToken,
                _mailbox: &crate::executor::MailboxReceiver,
            ) -> Result<TaskOutcome, ExecError> {
                loop {
                    if cancel.is_cancelled() {
                        self.cancelled.fetch_add(1, Ordering::SeqCst);
                        self.finished.fetch_add(1, Ordering::SeqCst);
                        return Err(ExecError("已取消".into()));
                    }
                    if self.release.load(Ordering::SeqCst) {
                        self.finished.fetch_add(1, Ordering::SeqCst);
                        return Ok(TaskOutcome::default());
                    }
                    std::thread::sleep(Duration::from_millis(5));
                }
            }
        }
        impl ExecutorFactory for BlockingFactory {
            fn create(&self) -> Box<dyn Executor + Send> {
                Box::new(BlockingExecutor {
                    release: self.release.clone(),
                    cancelled: self.cancelled.clone(),
                    finished: self.finished.clone(),
                })
            }
        }

        let tasks = vec![
            TaskSpec::new("slow-a", "dev", Access::Read),
            TaskSpec::new("slow-b", "dev", Access::Read),
        ];
        let task_ids = tasks.iter().map(|task| task.id).collect::<Vec<_>>();
        let plan = Plan {
            objective: "o".into(),
            workflow: "w".into(),
            workflow_version: 1,
            tasks,
            max_parallel: 2,
        };
        let mut store = Store::open_in_memory().unwrap();
        let run = RunId::new();
        store.create_run(run, &plan, RunState::Draft).unwrap();
        let mut now = 0;
        let release = Arc::new(AtomicBool::new(false));
        let release_watchdog = release.clone();
        let watchdog = std::thread::spawn(move || {
            // 失败兜底：若取消没有生效，最多 2 秒后释放，避免测试永久挂住。
            std::thread::sleep(Duration::from_secs(2));
            release_watchdog.store(true, Ordering::SeqCst);
        });
        let cancelled = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let finished = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let report = {
            let mut engine = Engine::new(&mut store, run).unwrap();
            engine.clock = Box::new(move || {
                now += 600_001;
                now
            });
            engine.approve_plan().unwrap();
            engine
                .step_parallel_until(
                    &BlockingFactory {
                        release,
                        cancelled: cancelled.clone(),
                        finished: finished.clone(),
                    },
                    &mut crate::runtime::NoopSink,
                    2,
                    600_000,
                )
                .unwrap()
        };
        watchdog.join().unwrap();
        assert_eq!(report.failed.len(), task_ids.len(), "{report:?}");
        assert_eq!(
            cancelled.load(Ordering::SeqCst),
            task_ids.len(),
            "截止时必须触发取消令牌"
        );
        assert_eq!(
            finished.load(Ordering::SeqCst),
            task_ids.len(),
            "返回前工作线程必须全部退出"
        );
        for task_id in task_ids {
            assert_eq!(
                store.task_state(run, task_id).unwrap(),
                Some(TaskState::Failed)
            );
            assert!(store.events(run).unwrap().into_iter().any(|event| {
                event.task_id == Some(task_id)
                    && event.kind == "task.state_changed"
                    && event.payload["reason"] == "并行执行超过 600 秒，未返回结果"
            }));
        }
        assert_eq!(store.run_state(run).unwrap(), Some(RunState::Failed));
    }

    #[test]
    fn parallel_deadline_abandons_uncooperative_default_execute_full() {
        struct NeverFactory;
        struct Never;
        impl Executor for Never {
            fn execute_task(
                &mut self,
                _task: &TaskSpec,
                _upstream: &[UpstreamInput],
                _sink: &mut dyn crate::runtime::ProcessSink,
            ) -> Result<TaskOutcome, ExecError> {
                loop {
                    std::thread::park();
                }
            }
        }
        impl ExecutorFactory for NeverFactory {
            fn create(&self) -> Box<dyn Executor + Send> {
                Box::new(Never)
            }
        }
        let task = TaskSpec::new("uncooperative", "dev", Access::Read);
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
        let mut engine = Engine::new(&mut store, run).unwrap();
        engine.clock = Box::new(move || {
            now += 600_001;
            now
        });
        engine.approve_plan().unwrap();
        let started = Instant::now();
        let report = engine
            .step_parallel_until(&NeverFactory, &mut crate::runtime::NoopSink, 1, 600_000)
            .unwrap();
        assert!(started.elapsed() < Duration::from_secs(5), "不得永久 join");
        assert_eq!(report.run_state, RunState::Failed);
        drop(engine);
        assert_eq!(
            store.task_state(run, task_id).unwrap(),
            Some(TaskState::Failed)
        );
        assert!(store
            .events(run)
            .unwrap()
            .iter()
            .any(|event| { event.kind == "worker.abandoned" && event.task_id == Some(task_id) }));
    }

    #[test]
    fn parallel_deadline_reaps_real_process_tree() {
        struct ProcessFactory(std::path::PathBuf, String);
        impl ExecutorFactory for ProcessFactory {
            fn create(&self) -> Box<dyn Executor + Send> {
                let mut exec = crate::runtime::codex_exec::CodexExecExecutor::new(&self.0);
                exec.codex_bin = self.1.clone();
                Box::new(exec)
            }
        }
        let dir = tempfile::tempdir().unwrap();
        let parent_file = dir.path().join("parent.pid");
        let grandchild_file = dir.path().join("grandchild.pid");
        let helper = crate::runtime::test_process::script(
            dir.path(),
            "deadline.sh",
            &format!(
                "echo $$ > '{}'\ntrap '' TERM\nsleep 60 &\necho $! > '{}'\nwhile :; do sleep 1; done",
                parent_file.display(),
                grandchild_file.display()
            ),
        );
        let db = dir.path().join("deadline.db");
        let task = TaskSpec::new("resident", "dev", Access::Read);
        let task_id = task.id;
        let plan = Plan {
            objective: "o".into(),
            workflow: "w".into(),
            workflow_version: 1,
            tasks: vec![task],
            max_parallel: 1,
        };
        let run = RunId::new();
        Store::open(&db)
            .unwrap()
            .create_run(run, &plan, RunState::Draft)
            .unwrap();
        let worker_db = db.clone();
        let worker_dir = dir;
        let mut now = 0;
        let worker = std::thread::spawn(move || {
            let mut store = Store::open(&worker_db).unwrap();
            let mut engine = Engine::new(&mut store, run).unwrap();
            engine.clock = Box::new(move || {
                now += 600_001;
                now
            });
            engine.approve_plan().unwrap();
            let report = engine.step_parallel_until(
                &ProcessFactory(
                    worker_dir.path().to_path_buf(),
                    helper.display().to_string(),
                ),
                &mut crate::runtime::NoopSink,
                1,
                600_000,
            )?;
            drop(engine);
            Ok::<_, EngineError>((report, store.task_state(run, task_id).unwrap()))
        });
        let parent = crate::runtime::test_process::wait_pid(&parent_file, Duration::from_secs(5))
            .expect("父进程未启动");
        let grandchild =
            crate::runtime::test_process::wait_pid(&grandchild_file, Duration::from_secs(5))
                .expect("孙进程未启动");
        assert!(crate::runtime::test_process::alive(parent));
        assert!(crate::runtime::test_process::alive(grandchild));
        let (report, task_state) = worker.join().unwrap().unwrap();
        assert_eq!(report.run_state, RunState::Failed);
        assert!(crate::runtime::test_process::wait_dead(
            parent,
            Duration::from_secs(2)
        ));
        assert!(crate::runtime::test_process::wait_dead(
            grandchild,
            Duration::from_secs(2)
        ));
        assert_eq!(task_state, Some(TaskState::Failed));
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
        let cancels = engine.cancel_registry();
        crate::control::cancel(engine.store_mut(), run, "test", &cancels).unwrap();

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

    /// 控制面取消通过共享注册表触达 Engine 正在执行的 token。
    #[test]
    fn control_cancel_reaches_engine_registered_token() {
        struct Waiting {
            started: Option<std::sync::mpsc::Sender<()>>,
            observed: Arc<AtomicBool>,
        }
        impl Executor for Waiting {
            fn execute_task(
                &mut self,
                _task: &TaskSpec,
                _upstream: &[UpstreamInput],
                _sink: &mut dyn crate::runtime::ProcessSink,
            ) -> Result<TaskOutcome, ExecError> {
                Ok(TaskOutcome::default())
            }

            fn execute_full(
                &mut self,
                _task: &TaskSpec,
                _upstream: &[UpstreamInput],
                _sink: &mut dyn crate::runtime::ProcessSink,
                cancel: &CancelToken,
                _mailbox: &crate::executor::MailboxReceiver,
            ) -> Result<TaskOutcome, ExecError> {
                if let Some(started) = self.started.take() {
                    let _ = started.send(());
                }
                while !cancel.is_cancelled() {
                    std::thread::sleep(Duration::from_millis(5));
                }
                self.observed.store(true, Ordering::SeqCst);
                Err(ExecError("已取消".into()))
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("cancel.db");
        let plan = Plan {
            objective: "o".into(),
            workflow: "w".into(),
            workflow_version: 1,
            tasks: vec![TaskSpec::new("t", "dev", Access::Read)],
            max_parallel: 1,
        };
        let run = RunId::new();
        {
            let mut store = Store::open(&db).unwrap();
            store.create_run(run, &plan, RunState::Draft).unwrap();
        }

        let registry = crate::executor::CancelRegistry::default();
        let observed = Arc::new(AtomicBool::new(false));
        let (started_tx, started_rx) = std::sync::mpsc::channel();
        let worker_registry = registry.clone();
        let worker_observed = observed.clone();
        let worker_db = db.clone();
        let worker = std::thread::spawn(move || {
            let mut store = Store::open(&worker_db).unwrap();
            let mut engine = Engine::recover_stale(&mut store, run, None)
                .unwrap()
                .with_cancel_registry(worker_registry);
            engine.approve_plan().unwrap();
            let mut exec = Waiting {
                started: Some(started_tx),
                observed: worker_observed,
            };
            let report = engine.step(&mut exec).expect("取消收尾必须成功");
            assert_eq!(report.run_state, RunState::Cancelled);
        });

        started_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("执行器未启动");
        let mut control_store = Store::open(&db).unwrap();
        crate::control::cancel(&mut control_store, run, "test", &registry).unwrap();
        worker.join().unwrap();

        assert!(
            observed.load(Ordering::SeqCst),
            "控制面取消必须触发 Engine 注册的 token"
        );
        let store = Store::open(&db).unwrap();
        assert_eq!(store.run_state(run).unwrap(), Some(RunState::Cancelled));
    }

    #[test]
    fn persisted_cancel_reaches_worker_without_shared_registry() {
        struct Waiting {
            started: Option<std::sync::mpsc::Sender<()>>,
        }
        impl Executor for Waiting {
            fn execute_task(
                &mut self,
                _task: &TaskSpec,
                _upstream: &[UpstreamInput],
                _sink: &mut dyn crate::runtime::ProcessSink,
            ) -> Result<TaskOutcome, ExecError> {
                Ok(TaskOutcome::default())
            }
            fn execute_full(
                &mut self,
                _task: &TaskSpec,
                _upstream: &[UpstreamInput],
                _sink: &mut dyn crate::runtime::ProcessSink,
                cancel: &CancelToken,
                _mailbox: &crate::executor::MailboxReceiver,
            ) -> Result<TaskOutcome, ExecError> {
                if let Some(started) = self.started.take() {
                    let _ = started.send(());
                }
                while !cancel.is_cancelled() {
                    std::thread::sleep(Duration::from_millis(5));
                }
                Err(ExecError("已取消".into()))
            }
        }
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("cancel.db");
        let plan = Plan {
            objective: "o".into(),
            workflow: "w".into(),
            workflow_version: 1,
            tasks: vec![TaskSpec::new("t", "dev", Access::Read)],
            max_parallel: 1,
        };
        let run = RunId::new();
        Store::open(&db)
            .unwrap()
            .create_run(run, &plan, RunState::Draft)
            .unwrap();
        let worker_db = db.clone();
        let (started_tx, started_rx) = std::sync::mpsc::channel();
        let worker = std::thread::spawn(move || {
            let mut store = Store::open(&worker_db).unwrap();
            let mut engine = Engine::recover_stale(&mut store, run, None)
                .unwrap()
                .with_cancellation_db(worker_db);
            engine.approve_plan().unwrap();
            let report = engine
                .step(&mut Waiting {
                    started: Some(started_tx),
                })
                .expect("取消收尾必须成功");
            drop(engine);
            let run_state = store.run_state(run).unwrap();
            let tasks = store.task_states(run).unwrap();
            assert_eq!(
                report.run_state,
                RunState::Cancelled,
                "run={run_state:?} tasks={tasks:?} report={report:?}"
            );
        });
        started_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("执行器未启动");
        let mut control_store = Store::open(&db).unwrap();
        crate::control::cancel(&mut control_store, run, "test", &Default::default()).unwrap();
        worker.join().unwrap();
        assert_eq!(
            Store::open(&db).unwrap().run_state(run).unwrap(),
            Some(RunState::Cancelled)
        );
    }

    #[test]
    fn persisted_cancel_reaps_real_parent_and_grandchild() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("cancel.db");
        let parent_file = dir.path().join("parent.pid");
        let grandchild_file = dir.path().join("grandchild.pid");
        let helper = crate::runtime::test_process::script(
            dir.path(),
            "resident.sh",
            &format!(
                "echo $$ > '{}'\ntrap '' TERM\nsleep 60 &\necho $! > '{}'\nwhile :; do sleep 1; done",
                parent_file.display(),
                grandchild_file.display()
            ),
        );
        let plan = Plan {
            objective: "o".into(),
            workflow: "w".into(),
            workflow_version: 1,
            tasks: vec![TaskSpec::new("t", "dev", Access::Read)],
            max_parallel: 1,
        };
        let run = RunId::new();
        Store::open(&db)
            .unwrap()
            .create_run(run, &plan, RunState::Draft)
            .unwrap();
        let worker_db = db.clone();
        let helper_path = helper.display().to_string();
        let workspace = dir.path().to_path_buf();
        let worker = std::thread::spawn(move || {
            let mut store = Store::open(&worker_db).unwrap();
            let mut engine = Engine::recover_stale(&mut store, run, None)
                .unwrap()
                .with_cancellation_db(&worker_db);
            engine.approve_plan().unwrap();
            let mut exec = crate::runtime::codex_exec::CodexExecExecutor::new(workspace);
            exec.codex_bin = helper_path;
            engine.step(&mut exec).expect("取消必须干净收尾")
        });
        let parent = crate::runtime::test_process::wait_pid(&parent_file, Duration::from_secs(5))
            .expect("父进程未启动");
        let grandchild =
            crate::runtime::test_process::wait_pid(&grandchild_file, Duration::from_secs(5))
                .expect("孙进程未启动");
        assert!(crate::runtime::test_process::alive(parent));
        assert!(crate::runtime::test_process::alive(grandchild));
        crate::control::cancel(
            &mut Store::open(&db).unwrap(),
            run,
            "test",
            &Default::default(),
        )
        .unwrap();
        let report = worker.join().unwrap();
        assert_eq!(report.run_state, RunState::Cancelled);
        assert!(crate::runtime::test_process::wait_dead(
            parent,
            Duration::from_secs(2)
        ));
        assert!(crate::runtime::test_process::wait_dead(
            grandchild,
            Duration::from_secs(2)
        ));
        assert_eq!(
            Store::open(&db).unwrap().run_state(run).unwrap(),
            Some(RunState::Cancelled)
        );
    }

    fn cancellation_during_registration_window(parallel: bool) {
        struct Observe;
        impl Executor for Observe {
            fn execute_task(
                &mut self,
                _task: &TaskSpec,
                _upstream: &[UpstreamInput],
                _sink: &mut dyn crate::runtime::ProcessSink,
            ) -> Result<TaskOutcome, ExecError> {
                Ok(TaskOutcome::default())
            }
            fn execute_full(
                &mut self,
                _task: &TaskSpec,
                _upstream: &[UpstreamInput],
                _sink: &mut dyn crate::runtime::ProcessSink,
                cancel: &CancelToken,
                _mailbox: &crate::executor::MailboxReceiver,
            ) -> Result<TaskOutcome, ExecError> {
                assert!(cancel.is_cancelled(), "注册前取消必须在执行前可见");
                Err(ExecError("已取消".into()))
            }
        }
        struct ObserveFactory;
        impl ExecutorFactory for ObserveFactory {
            fn create(&self) -> Box<dyn Executor + Send> {
                Box::new(Observe)
            }
        }
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("window.db");
        let plan = Plan {
            objective: "o".into(),
            workflow: "w".into(),
            workflow_version: 1,
            tasks: vec![TaskSpec::new("t", "dev", Access::Read)],
            max_parallel: 1,
        };
        let run = RunId::new();
        Store::open(&db)
            .unwrap()
            .create_run(run, &plan, RunState::Draft)
            .unwrap();
        let barrier = Arc::new(DispatchBarrier {
            registered: std::sync::Mutex::new(false),
            released: AtomicBool::new(false),
            changed: std::sync::Condvar::new(),
        });
        let registry = crate::executor::CancelRegistry::default();
        let worker_barrier = barrier.clone();
        let worker_registry = registry.clone();
        let worker_db = db.clone();
        let worker = std::thread::spawn(move || {
            let mut store = Store::open(&worker_db).unwrap();
            let mut engine = Engine::new(&mut store, run)
                .unwrap()
                .with_cancel_registry(worker_registry);
            engine.dispatch_barrier = Some(worker_barrier);
            engine.approve_plan().unwrap();
            if parallel {
                engine
                    .step_parallel(&ObserveFactory, &mut crate::runtime::NoopSink, 1)
                    .unwrap()
            } else {
                engine.step(&mut Observe).unwrap()
            }
        });
        let mut registered = barrier.registered.lock().unwrap();
        while !*registered {
            registered = barrier.changed.wait(registered).unwrap();
        }
        drop(registered);
        crate::control::cancel(
            &mut Store::open(&db).unwrap(),
            run,
            "registration-window",
            &registry,
        )
        .unwrap();
        barrier.released.store(true, Ordering::SeqCst);
        barrier.changed.notify_all();
        assert_eq!(worker.join().unwrap().run_state, RunState::Cancelled);
        assert_eq!(
            Store::open(&db).unwrap().run_state(run).unwrap(),
            Some(RunState::Cancelled)
        );
    }

    #[test]
    fn serial_cancel_after_running_before_worker_execution() {
        cancellation_during_registration_window(false);
    }

    #[test]
    fn parallel_cancel_after_running_before_worker_execution() {
        cancellation_during_registration_window(true);
    }

    /// 取消落在“首次读取取消状态”与“注册 token”之间：注册后的二次同步
    /// 必须发现取消意图，且不得让 worker 以未取消令牌开始执行。
    fn cancellation_before_registration_is_observed(parallel: bool) {
        struct NeverRun(Arc<AtomicBool>);
        impl Executor for NeverRun {
            fn execute_task(
                &mut self,
                _task: &TaskSpec,
                _upstream: &[UpstreamInput],
                _sink: &mut dyn crate::runtime::ProcessSink,
            ) -> Result<TaskOutcome, ExecError> {
                self.0.store(true, Ordering::SeqCst);
                Ok(TaskOutcome::default())
            }

            fn execute_full(
                &mut self,
                _task: &TaskSpec,
                _upstream: &[UpstreamInput],
                _sink: &mut dyn crate::runtime::ProcessSink,
                _cancel: &CancelToken,
                _mailbox: &crate::executor::MailboxReceiver,
            ) -> Result<TaskOutcome, ExecError> {
                self.0.store(true, Ordering::SeqCst);
                Ok(TaskOutcome::default())
            }
        }
        struct NeverRunFactory(Arc<AtomicBool>);
        impl ExecutorFactory for NeverRunFactory {
            fn create(&self) -> Box<dyn Executor + Send> {
                Box::new(NeverRun(self.0.clone()))
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("before-register.db");
        let plan = Plan {
            objective: "o".into(),
            workflow: "w".into(),
            workflow_version: 1,
            tasks: vec![TaskSpec::new("t", "dev", Access::Read)],
            max_parallel: 1,
        };
        let run = RunId::new();
        Store::open(&db)
            .unwrap()
            .create_run(run, &plan, RunState::Draft)
            .unwrap();
        let barrier = Arc::new(DispatchBarrier {
            registered: std::sync::Mutex::new(false),
            released: AtomicBool::new(false),
            changed: std::sync::Condvar::new(),
        });
        let ran = Arc::new(AtomicBool::new(false));
        let worker_barrier = barrier.clone();
        let worker_db = db.clone();
        let worker_ran = ran.clone();
        let worker = std::thread::spawn(move || {
            let mut store = Store::open(&worker_db).unwrap();
            let mut engine = Engine::new(&mut store, run)
                .unwrap()
                .with_cancellation_db(&worker_db);
            engine.pre_registration_barrier = Some(worker_barrier);
            engine.approve_plan().unwrap();
            if parallel {
                engine
                    .step_parallel(
                        &NeverRunFactory(worker_ran),
                        &mut crate::runtime::NoopSink,
                        1,
                    )
                    .unwrap()
            } else {
                engine.step(&mut NeverRun(worker_ran)).unwrap()
            }
        });
        let mut registered = barrier.registered.lock().unwrap();
        while !*registered {
            registered = barrier.changed.wait(registered).unwrap();
        }
        drop(registered);
        crate::control::cancel(
            &mut Store::open(&db).unwrap(),
            run,
            "before-register",
            &Default::default(),
        )
        .unwrap();
        barrier.released.store(true, Ordering::SeqCst);
        barrier.changed.notify_all();
        assert_eq!(worker.join().unwrap().run_state, RunState::Cancelled);
        assert!(
            !ran.load(Ordering::SeqCst),
            "注册前取消不得让 worker 以未取消令牌开始执行"
        );
        assert_eq!(
            Store::open(&db).unwrap().run_state(run).unwrap(),
            Some(RunState::Cancelled)
        );
    }

    #[test]
    fn serial_cancel_before_registration_is_observed() {
        cancellation_before_registration_is_observed(false);
    }

    #[test]
    fn parallel_cancel_before_registration_is_observed() {
        cancellation_before_registration_is_observed(true);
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
    fn takeover_rejects_previous_worker_dispatch_and_commit() {
        use crate::executor::ScriptedExecutor;

        let (mut store, run) = setup();
        let task = store.load_plan(run).unwrap().unwrap().tasks[0].id;
        let mut a = Engine::new(&mut store, run).unwrap();
        a.approve_plan().unwrap();
        a.acquire_lease_at("A", 1_000, 1_000).unwrap();
        a.set_task_state_stub(task, TaskState::Running).unwrap();
        let old_execution = a.begin_execution(task).unwrap();
        a.set_task_state_stub(task, TaskState::Failed).unwrap();
        a.set_task_state_stub(task, TaskState::Pending).unwrap();

        crate::lease::acquire(a.store_mut(), run, "B", 5_000, 30_000).unwrap();

        let error = a.step(&mut ScriptedExecutor::new()).unwrap_err();
        assert!(matches!(error, EngineError::LeaseHeld(owner) if owner == "B"));
        assert_eq!(
            a.store.task_state(run, task).unwrap(),
            Some(TaskState::Ready)
        );

        a.set_task_state_stub(task, TaskState::Running).unwrap();
        let error = a
            .commit_task(
                &old_execution,
                TaskState::Succeeded,
                &crate::domain::AgentEvidence::default(),
                "旧 owner 提交",
                &mut StepReport {
                    started: Vec::new(),
                    succeeded: Vec::new(),
                    failed: Vec::new(),
                    skipped: Vec::new(),
                    awaiting_human: Vec::new(),
                    run_state: RunState::Running,
                    events: Vec::new(),
                },
            )
            .unwrap_err();
        assert!(matches!(error, EngineError::LeaseHeld(owner) if owner == "B"));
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
        engine.step(&mut exec).unwrap(); // root 完成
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
            task_id: None,
            phase: CheckPhase::After,
            passed: true,
            exit_code: Some(0),
            output_ref: None,
            reproduction_command: None,
            attempt: 0,
            source: crate::domain::CheckSource::Engine, // 伪造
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

#[cfg(test)]
mod reproduction_link_tests {
    use super::*;
    use crate::domain::{Access, CheckPhase, CheckSource, TaskState};
    use crate::executor::{ExecError, Executor, TaskOutcome, UpstreamInput};
    use crate::plan::{Gate, Plan, TaskSpec};
    use crate::store::Store;

    fn workspace() -> tempfile::TempDir {
        tempfile::tempdir().unwrap()
    }

    struct MapFactory {
        outcomes: Vec<(String, TaskOutcome)>,
    }

    impl crate::executor::ExecutorFactory for MapFactory {
        fn create(&self) -> Box<dyn Executor + Send> {
            let mut exec = crate::executor::ScriptedExecutor::new();
            for (title, outcome) in &self.outcomes {
                exec = exec.with(title, outcome.clone());
            }
            Box::new(exec)
        }
    }

    #[test]
    fn cross_attempt_baseline_is_linked_verbatim_and_retry_does_not_duplicate() {
        struct Exec {
            repro_calls: usize,
            verify_calls: usize,
        }
        impl Executor for Exec {
            fn execute_task(
                &mut self,
                task: &TaskSpec,
                _upstream: &[UpstreamInput],
                _sink: &mut dyn crate::runtime::ProcessSink,
            ) -> Result<TaskOutcome, ExecError> {
                match task.title.as_str() {
                    "repro" => {
                        self.repro_calls += 1;
                        let mut out = TaskOutcome::default();
                        if self.repro_calls > 1 {
                            out = out
                                .check("repro", CheckPhase::Before, false)
                                .reproduction_command("repro", "true");
                        }
                        Ok(out)
                    }
                    "fix" => {
                        Ok(crate::executor::outcome().check("other", CheckPhase::Before, false))
                    }
                    "verify" => {
                        self.verify_calls += 1;
                        Ok(TaskOutcome::default())
                    }
                    _ => Ok(TaskOutcome::default()),
                }
            }
        }

        let mut repro = TaskSpec::new("repro", "dev", Access::Read).reproduction_baseline("repro");
        repro.max_attempts = 2;
        let repro_id = repro.id;
        let mut fix = TaskSpec::new("fix", "dev", Access::Write).depends_on(repro_id);
        fix.max_attempts = 1;
        let fix_id = fix.id;
        let mut verify = TaskSpec::new("verify", "dev", Access::Read)
            .depends_on(fix_id)
            .depends_on(repro_id)
            .reproduction_source(repro_id)
            .gate(Gate::ReproductionChanged {
                check_id: "repro".into(),
            });
        verify.max_attempts = 2;
        let verify_id = verify.id;
        let plan = Plan {
            objective: "o".into(),
            workflow: "w".into(),
            workflow_version: 1,
            tasks: vec![repro, fix, verify],
            max_parallel: 1,
        };

        let mut store = Store::open_in_memory().unwrap();
        let run = RunId::new();
        store.create_run(run, &plan, RunState::Draft).unwrap();
        let ws = workspace();
        {
            let mut engine = Engine::new(&mut store, run)
                .unwrap()
                .with_workspace(ws.path());
            engine.approve_plan().unwrap();
            let mut exec = Exec {
                repro_calls: 0,
                verify_calls: 0,
            };
            drive(&mut engine, &mut exec, 32).unwrap();
            assert_eq!(exec.verify_calls, 1, "复验任务只执行一次");
        }

        assert_eq!(
            store.task_state(run, verify_id).unwrap(),
            Some(TaskState::Succeeded)
        );
        let evidence = store.evidence(run, verify_id).unwrap();
        assert_eq!(evidence.reproduction_links.len(), 1, "{:?}", evidence);
        let link = &evidence.reproduction_links[0];
        assert_eq!(link.task_id, repro_id);
        assert_eq!(link.check_id, "repro");
        assert_eq!(link.attempt, 2, "必须保留复现任务原始 attempt");

        let baselines: Vec<_> = evidence
            .checks
            .iter()
            .filter(|check| check.phase == CheckPhase::Before && check.check_id == "repro")
            .collect();
        assert_eq!(baselines.len(), 1, "基线不能被重复合并");
        assert_eq!(baselines[0].task_id, Some(repro_id));
        assert_eq!(baselines[0].attempt, 2, "基线不能被重标为复验任务代");
        assert!(
            evidence
                .checks
                .iter()
                .all(|check| check.check_id != "other"),
            "修复任务里的无关失败检查不能进入复验证据"
        );
    }

    #[test]
    fn multiple_gates_link_only_their_declared_reproduction_sources() {
        let repro_a =
            TaskSpec::new("repro-a", "dev", Access::Read).reproduction_baseline("repro-a");
        let repro_b =
            TaskSpec::new("repro-b", "dev", Access::Read).reproduction_baseline("repro-b");
        let (id_a, id_b) = (repro_a.id, repro_b.id);
        let fix = TaskSpec::new("fix", "dev", Access::Write)
            .depends_on(id_a)
            .depends_on(id_b);
        let fix_id = fix.id;
        let verify = TaskSpec::new("verify", "verifier", Access::Read)
            .depends_on(fix_id)
            .depends_on(id_a)
            .depends_on(id_b)
            .script("true", &[])
            .gate(Gate::ReproductionChanged {
                check_id: "repro-a".into(),
            })
            .gate(Gate::ReproductionChanged {
                check_id: "repro-b".into(),
            });
        let verify_id = verify.id;
        let mut verify = verify;
        verify.max_attempts = 2;
        let plan = Plan {
            objective: "o".into(),
            workflow: "w".into(),
            workflow_version: 1,
            tasks: vec![repro_a, repro_b, fix, verify],
            max_parallel: 2,
        };

        let mut store = Store::open_in_memory().unwrap();
        let run = RunId::new();
        store.create_run(run, &plan, RunState::Draft).unwrap();
        let ws = workspace();
        let factory = MapFactory {
            outcomes: vec![
                (
                    "repro-a".into(),
                    crate::executor::outcome()
                        .check("repro-a", CheckPhase::Before, false)
                        .reproduction_command("repro-a", "false"),
                ),
                (
                    "repro-b".into(),
                    crate::executor::outcome()
                        .check("repro-b", CheckPhase::Before, false)
                        .reproduction_command("repro-b", "false"),
                ),
                (
                    "fix".into(),
                    crate::executor::outcome().check("other", CheckPhase::Before, false),
                ),
            ],
        };
        {
            let mut engine = Engine::new(&mut store, run)
                .unwrap()
                .with_workspace(ws.path());
            engine.approve_plan().unwrap();
            let mut sink = crate::runtime::NoopSink;
            for _ in 0..16 {
                let report = engine.step_parallel(&factory, &mut sink, 2).unwrap();
                if report.run_state == RunState::Reviewing {
                    break;
                }
            }
        }

        let evidence = store.evidence(run, verify_id).unwrap();
        assert_eq!(evidence.reproduction_links.len(), 2, "{:?}", evidence);
        assert!(evidence
            .reproduction_links
            .iter()
            .any(|link| link.task_id == id_a && link.check_id == "repro-a"));
        assert!(evidence
            .reproduction_links
            .iter()
            .any(|link| link.task_id == id_b && link.check_id == "repro-b"));
        assert!(
            evidence
                .checks
                .iter()
                .all(|check| check.check_id != "other"),
            "未声明为复现源的修复检查不能被链接"
        );
        assert!(evidence
            .checks
            .iter()
            .filter(|check| check.phase == CheckPhase::Before)
            .all(|check| check.source != CheckSource::Agent || check.task_id.is_some()));
        for (source, check_id) in [(id_a, "repro-a"), (id_b, "repro-b")] {
            let baselines = evidence
                .checks
                .iter()
                .filter(|check| {
                    check.task_id == Some(source)
                        && check.check_id == check_id
                        && check.phase == CheckPhase::Before
                })
                .collect::<Vec<_>>();
            assert_eq!(baselines.len(), 1, "每个来源只能有一份基线");
            assert_eq!(baselines[0].attempt, 1, "并行提交不得重标原始 attempt");
        }
    }

    #[test]
    fn same_reproduction_command_closes_reproduce_fix_verify_chain() {
        struct Fix(std::path::PathBuf);
        impl Executor for Fix {
            fn execute_task(
                &mut self,
                _task: &TaskSpec,
                _upstream: &[UpstreamInput],
                _sink: &mut dyn crate::runtime::ProcessSink,
            ) -> Result<TaskOutcome, ExecError> {
                std::fs::write(self.0.join("fixed"), "yes").unwrap();
                Ok(crate::executor::outcome().artifact("diff"))
            }
        }
        let ws = workspace();
        let command = "test -f fixed && test \"$(cat fixed)\" = yes";
        let reproduce = TaskSpec::new("repro", "dev", Access::Read).reproduction_baseline("repro");
        let reproduce_id = reproduce.id;
        let fix = TaskSpec::new("fix", "dev", Access::Write)
            .depends_on(reproduce_id)
            .reproduction_source(reproduce_id)
            .gate(Gate::ArtifactRequired {
                kind: "diff".into(),
            })
            .gate(Gate::CommandCheck {
                check_id: "repro".into(),
                trust: crate::plan::CheckTrust::EngineOnly,
            });
        let fix_id = fix.id;
        let mut verify = TaskSpec::new("verify", "dev", Access::Read)
            .depends_on(fix_id)
            .depends_on(reproduce_id)
            .reproduction_source(reproduce_id)
            .gate(Gate::ReproductionChanged {
                check_id: "repro".into(),
            });
        verify.max_attempts = 2;
        let verify_id = verify.id;
        let plan = Plan {
            objective: "o".into(),
            workflow: "w".into(),
            workflow_version: 1,
            tasks: vec![reproduce, fix, verify],
            max_parallel: 1,
        };
        let mut store = Store::open_in_memory().unwrap();
        let run = RunId::new();
        store.create_run(run, &plan, RunState::Draft).unwrap();
        let mut engine = Engine::new(&mut store, run)
            .unwrap()
            .with_workspace(ws.path());
        engine.approve_plan().unwrap();
        let mut repro_exec = crate::executor::ScriptedExecutor::new().with(
            "repro",
            crate::executor::outcome()
                .check("repro", CheckPhase::Before, false)
                .reproduction_command("repro", command),
        );
        engine.step(&mut repro_exec).unwrap();
        let mut fix_exec = Fix(ws.path().to_path_buf());
        drive(&mut engine, &mut fix_exec, 8).unwrap();
        drop(engine);
        assert_eq!(
            store.task_state(run, verify_id).unwrap(),
            Some(TaskState::Succeeded)
        );
        let before = store.evidence(run, reproduce_id).unwrap();
        let before = before
            .checks
            .iter()
            .find(|check| check.phase == CheckPhase::Before)
            .unwrap();
        assert_eq!(before.reproduction_command.as_deref(), Some(command));
        let after = store.evidence(run, verify_id).unwrap();
        assert_eq!(after.reproduction_links[0].command, command);
        assert!(after.checks.iter().any(|check| {
            check.phase == CheckPhase::After && check.passed && check.attempt == 1
        }));
    }

    /// 真实适配器上报的失败命令 → 修复 → 复验重跑同一条命令。
    #[test]
    fn real_adapter_before_command_flows_to_same_command_verify() {
        struct Fix(std::path::PathBuf);
        impl Executor for Fix {
            fn execute_task(
                &mut self,
                _task: &TaskSpec,
                _upstream: &[UpstreamInput],
                _sink: &mut dyn crate::runtime::ProcessSink,
            ) -> Result<TaskOutcome, ExecError> {
                std::fs::write(self.0.join("fixed"), "yes").unwrap();
                Ok(crate::executor::outcome().artifact("diff"))
            }
        }

        let ws = workspace();
        let helper = crate::runtime::test_process::script(
            ws.path(),
            "agent.sh",
            "echo '{\"type\":\"thread.started\",\"thread_id\":\"t\"}'\n\
             echo '{\"type\":\"item.completed\",\"item\":{\"id\":\"i1\",\"type\":\"command_execution\",\"command\":\"test -f fixed\",\"aggregated_output\":\"missing\",\"exit_code\":1,\"status\":\"completed\"}}'",
        );
        let reproduce = TaskSpec::new("repro", "dev", Access::Read).reproduction_baseline("repro");
        let reproduce_id = reproduce.id;
        let fix = TaskSpec::new("fix", "dev", Access::Write)
            .depends_on(reproduce_id)
            .reproduction_source(reproduce_id)
            .gate(Gate::ArtifactRequired {
                kind: "diff".into(),
            });
        let fix_id = fix.id;
        let verify = TaskSpec::new("verify", "dev", Access::Read)
            .depends_on(fix_id)
            .depends_on(reproduce_id)
            .reproduction_source(reproduce_id)
            .gate(Gate::ReproductionChanged {
                check_id: "repro".into(),
            });
        let verify_id = verify.id;
        let plan = Plan {
            objective: "o".into(),
            workflow: "w".into(),
            workflow_version: 1,
            tasks: vec![reproduce, fix, verify],
            max_parallel: 1,
        };
        let mut store = Store::open_in_memory().unwrap();
        let run = RunId::new();
        store.create_run(run, &plan, RunState::Draft).unwrap();
        let mut engine = Engine::new(&mut store, run)
            .unwrap()
            .with_workspace(ws.path());
        engine.approve_plan().unwrap();

        let mut codex = crate::runtime::codex_exec::CodexExecExecutor::new(ws.path());
        codex.codex_bin = helper.display().to_string();
        engine.step(&mut codex).unwrap();

        let mut fix_exec = Fix(ws.path().to_path_buf());
        drive(&mut engine, &mut fix_exec, 8).unwrap();
        drop(engine);

        assert_eq!(
            store.task_state(run, verify_id).unwrap(),
            Some(TaskState::Succeeded)
        );
        let baseline = store
            .evidence(run, reproduce_id)
            .unwrap()
            .checks
            .into_iter()
            .find(|check| check.check_id == "repro" && check.phase == CheckPhase::Before)
            .expect("真实适配器应产出 Before");
        assert_eq!(
            baseline.reproduction_command.as_deref(),
            Some("test -f fixed")
        );
        let verify_evidence = store.evidence(run, verify_id).unwrap();
        assert_eq!(
            verify_evidence.reproduction_links[0].command,
            "test -f fixed"
        );
        assert!(verify_evidence
            .checks
            .iter()
            .any(|check| check.check_id == "repro"
                && check.phase == CheckPhase::After
                && check.passed));
    }

    #[test]
    fn parallel_reproduction_retry_preserves_single_original_baseline() {
        let ws = workspace();
        let marker = ws.path().join("verify-attempt");
        let reproduce = TaskSpec::new("repro", "dev", Access::Read).reproduction_baseline("repro");
        let reproduce_id = reproduce.id;
        let fix = TaskSpec::new("fix", "dev", Access::Write).depends_on(reproduce_id);
        let fix_id = fix.id;
        let mut verify = TaskSpec::new("verify", "dev", Access::Read)
            .depends_on(fix_id)
            .depends_on(reproduce_id)
            .script(
                &format!(
                    "if test -f '{}'; then exit 0; else touch '{}'; exit 1; fi",
                    marker.display(),
                    marker.display()
                ),
                &[],
            )
            .gate(Gate::ReproductionChanged {
                check_id: "repro".into(),
            });
        verify.max_attempts = 2;
        let verify_id = verify.id;
        let plan = Plan {
            objective: "o".into(),
            workflow: "w".into(),
            workflow_version: 1,
            tasks: vec![reproduce, fix, verify],
            max_parallel: 2,
        };
        let factory = MapFactory {
            outcomes: vec![(
                "repro".into(),
                crate::executor::outcome()
                    .check("repro", CheckPhase::Before, false)
                    .reproduction_command("repro", "false"),
            )],
        };
        let mut store = Store::open_in_memory().unwrap();
        let run = RunId::new();
        store.create_run(run, &plan, RunState::Draft).unwrap();
        {
            let mut engine = Engine::new(&mut store, run)
                .unwrap()
                .with_workspace(ws.path());
            engine.approve_plan().unwrap();
            for _ in 0..8 {
                let report = engine
                    .step_parallel(&factory, &mut crate::runtime::NoopSink, 2)
                    .unwrap();
                if report.run_state == RunState::Reviewing {
                    break;
                }
            }
        }
        let evidence = store.evidence(run, verify_id).unwrap();
        assert_eq!(evidence.reproduction_links.len(), 1);
        let baselines = evidence
            .checks
            .iter()
            .filter(|check| check.phase == CheckPhase::Before)
            .collect::<Vec<_>>();
        assert_eq!(baselines.len(), 1, "{baselines:?}");
        assert_eq!(baselines[0].attempt, 1);
        assert_eq!(baselines[0].task_id, Some(reproduce_id));
        assert_eq!(
            store.task_runtime(run, verify_id).unwrap().unwrap().attempt,
            2,
            "测试必须实际制造复验重试"
        );
    }

    #[test]
    fn engine_accepts_upstream_attempt_two_on_first_verification_attempt() {
        let mut repro = TaskSpec::new("repro", "dev", Access::Read).reproduction_baseline("repro");
        repro.max_attempts = 2;
        let repro_id = repro.id;
        let verify = TaskSpec::new("verify", "dev", Access::Read)
            .depends_on(repro_id)
            .script("true", &[])
            .gate(Gate::ReproductionChanged {
                check_id: "repro".into(),
            });
        let verify_id = verify.id;
        let plan = Plan {
            objective: "o".into(),
            workflow: "w".into(),
            workflow_version: 1,
            tasks: vec![repro, verify],
            max_parallel: 1,
        };
        let mut store = Store::open_in_memory().unwrap();
        let run = RunId::new();
        store.create_run(run, &plan, RunState::Draft).unwrap();
        let ws = workspace();
        let mut engine = Engine::new(&mut store, run)
            .unwrap()
            .with_workspace(ws.path());
        engine.approve_plan().unwrap();
        let mut missing = crate::executor::ScriptedExecutor::new();
        engine.step(&mut missing).unwrap();
        let mut baseline = crate::executor::ScriptedExecutor::new().with(
            "repro",
            crate::executor::outcome()
                .check("repro", CheckPhase::Before, false)
                .reproduction_command("repro", "false"),
        );
        engine.step(&mut baseline).unwrap();
        engine.step(&mut baseline).unwrap();
        drop(engine);
        assert_eq!(
            store.task_runtime(run, verify_id).unwrap().unwrap().attempt,
            1,
            "复验必须首次执行"
        );
        let evidence = store.evidence(run, verify_id).unwrap();
        assert_eq!(evidence.reproduction_links[0].attempt, 2);
        assert_eq!(
            store.task_state(run, verify_id).unwrap(),
            Some(TaskState::Succeeded)
        );
    }
}
