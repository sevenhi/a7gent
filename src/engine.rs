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

    /// Script 节点的自述文本。串行与并行两条路径共用，保证写法一致。
    fn script_self_report(run: &crate::runner::ScriptRun) -> String {
        format!(
            "脚本执行完成（exit={:?}，缺失产出 {} 项）",
            run.exit_code,
            run.missing_outputs.len()
        )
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
        if current.is_terminal() {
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
                            Self::script_self_report(&run),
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
            let task_timeout_secs = task.timeout_secs;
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
                    let deadline = crate::executor::spawn_deadline_watch(
                        cancel_inner.clone(),
                        task_timeout_secs,
                    );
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
                    deadline.disarm();
                    // 看门狗触发的取消是超时：失败原因必须写明时限，写法与串行路径相同。
                    let timed_out = deadline.timed_out();
                    let payload = match result {
                        Ok(Ok(outcome)) => Ok((outcome, buf.events)),
                        Ok(Err(e)) if timed_out => {
                            Err(format!("超过 {task_timeout_secs} 秒任务时限；{e}"))
                        }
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
                    Self::script_self_report(&run),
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
#[path = "engine/tests/check_source_tests.rs"]
mod check_source_tests;
#[cfg(test)]
#[path = "engine/tests/differential.rs"]
mod differential;
#[cfg(test)]
#[path = "engine/tests/fence_tests.rs"]
mod fence_tests;
#[cfg(test)]
#[path = "engine/tests/fence_through_engine.rs"]
mod fence_through_engine;
#[cfg(test)]
#[path = "engine/tests/late_result_probe.rs"]
mod late_result_probe;
#[cfg(test)]
#[path = "engine/tests/lease_engine_tests.rs"]
mod lease_engine_tests;
#[cfg(test)]
#[path = "engine/tests/mailbox_tests.rs"]
mod mailbox_tests;
#[cfg(test)]
#[path = "engine/tests/parallel_fix_tests.rs"]
mod parallel_fix_tests;
#[cfg(test)]
#[path = "engine/tests/recovery_safety_probe.rs"]
mod recovery_safety_probe;
#[cfg(test)]
#[path = "engine/tests/reproduction_link_tests.rs"]
mod reproduction_link_tests;
#[cfg(test)]
#[path = "engine/tests/rework_tests.rs"]
mod rework_tests;
#[cfg(test)]
#[path = "engine/tests/script_tests.rs"]
mod script_tests;
#[cfg(test)]
#[path = "engine/tests/streaming_tests.rs"]
mod streaming_tests;
#[cfg(test)]
#[path = "engine/tests/tests.rs"]
mod tests;
