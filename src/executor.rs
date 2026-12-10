//! 执行器抽象 + 确定性假执行器。
//!
//! 真实 Runtime（ACP / CLI）在后续里程碑实现；本阶段用假执行器证明
//! "调度 → 执行 → 证据 → 门禁 → 状态迁移" 这条链路是可运行的。

use crate::domain::{
    AgentEvidence, Artifact, ArtifactId, CheckPhase, CheckResult, Review, TaskId, Verdict,
};
use crate::plan::TaskSpec;
use std::collections::BTreeMap;
use std::os::unix::process::CommandExt;
use std::process::Command;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

/// 执行器返回的结果。Agent 只能提交证据，不能直接声明任务成功。
#[derive(Debug, Clone, Default, PartialEq)]
pub struct TaskOutcome {
    pub evidence: AgentEvidence,
    /// 执行器认为自己做完了什么（仅用于 UI 与日志，不参与门禁）。
    pub self_report: String,
    /// 结构化过程事件，用于时间线渲染；不影响门禁判定。
    pub process_events: Vec<crate::runtime::ProcessEvent>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExecError(pub String);

impl std::fmt::Display for ExecError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl std::error::Error for ExecError {}

pub use crate::context::{
    render_prioritized_upstream, render_request, render_upstream, select_required_artifacts,
    ContextBudget, UpstreamArtifact, UpstreamInput,
};

/// 取消信号：引擎在 rework 时通知仍在跑的任务。
///
/// 执行器在安全点检查它；不支持取消的执行器可以忽略，
/// 其结果会被 M1 的栅栏丢弃（代际不匹配）。
#[derive(Debug, Clone, Default)]
pub struct CancelToken {
    inner: std::sync::Arc<std::sync::atomic::AtomicBool>,
}

impl CancelToken {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn cancel(&self) {
        self.inner.store(true, std::sync::atomic::Ordering::SeqCst);
    }

    pub fn is_cancelled(&self) -> bool {
        self.inner.load(std::sync::atomic::Ordering::SeqCst)
    }

    fn same(&self, other: &Self) -> bool {
        std::sync::Arc::ptr_eq(&self.inner, &other.inner)
    }
}

/// 让子进程成为独立进程组组长，取消时可以连同它启动的孙进程一起终止。
pub(crate) fn process_group(cmd: &mut Command) -> &mut Command {
    cmd.process_group(0)
}

const SIGTERM: i32 = 15;
const SIGKILL: i32 = 9;
const ESRCH: i32 = 3;
#[cfg(test)]
const EINVAL: i32 = 22;

fn signal_process_group(pid: u32, signal: i32) -> std::io::Result<()> {
    extern "C" {
        fn kill(pid: i32, sig: i32) -> i32;
    }
    let result = unsafe { kill(-(pid as i32), signal) };
    if result == 0 {
        return Ok(());
    }
    let error = std::io::Error::last_os_error();
    if error.raw_os_error() == Some(ESRCH) {
        Ok(())
    } else {
        Err(error)
    }
}

/// 先 TERM 整个进程组，短暂等待后再 KILL 兜底。ESRCH 视为已经退出。
pub(crate) fn terminate_process_group(pid: u32) -> Result<(), String> {
    terminate_process_group_with(pid, signal_process_group)
}

fn terminate_process_group_with(
    pid: u32,
    signal: fn(u32, i32) -> std::io::Result<()>,
) -> Result<(), String> {
    let term_error = signal(pid, SIGTERM)
        .err()
        .map(|error| format!("向进程组发送 TERM 失败: {error}"));
    std::thread::sleep(std::time::Duration::from_millis(50));
    let kill_error = signal(pid, SIGKILL)
        .err()
        .map(|error| format!("向进程组发送 KILL 失败: {error}"));
    match (term_error, kill_error) {
        (None, None) => Ok(()),
        (Some(term), Some(kill)) => Err(format!("{term}; {kill}")),
        (Some(error), None) | (None, Some(error)) => Err(error),
    }
}

/// 有界回收直接子进程；超时后明确交回 Child，绝不静默宣称已回收。
pub(crate) fn wait_child_bounded(
    child: &mut std::process::Child,
    timeout: std::time::Duration,
) -> Result<Option<std::process::ExitStatus>, String> {
    let started = std::time::Instant::now();
    loop {
        match child.try_wait() {
            Ok(Some(status)) => return Ok(Some(status)),
            Ok(None) if started.elapsed() < timeout => {
                std::thread::sleep(std::time::Duration::from_millis(10));
            }
            Ok(None) => return Ok(None),
            Err(error) => return Err(format!("等待子进程退出失败: {error}")),
        }
    }
}

/// 在后台线程里阻塞读取 stdout，主线程用有界 `recv_timeout` 收行。
///
/// 直接把 `lines()` 放在执行线程里时，若子进程既不再输出、又因信号失败而
/// 持续存活，主线程会永远卡在 `read` 上，后面的有界 `wait` 根本执行不到。
/// 把读取隔离到独立线程后，主线程可以按取消状态主动退出，并在回收超时后
/// 明确报告"未回收"；被放弃的读取线程随子进程存活而泄漏，属有意隔离。
pub(crate) fn spawn_line_reader<R>(
    reader: R,
) -> std::io::Result<std::sync::mpsc::Receiver<std::io::Result<String>>>
where
    R: std::io::BufRead + Send + 'static,
{
    let (sender, receiver) = std::sync::mpsc::channel();
    std::thread::Builder::new()
        .name("a7-stdout-reader".into())
        .spawn(move || {
            for line in reader.lines() {
                if sender.send(line).is_err() {
                    break;
                }
            }
        })?;
    Ok(receiver)
}

/// stderr 排空线程：子进程写满 stderr 管道会阻塞，所以必须持续读取。
/// 只保留尾部 `keep_tail_bytes`，避免噪声把内存拖垮；返回接收端，调用方在
/// 进程退出后用 `recv_timeout` 有界收取。
pub(crate) fn spawn_stderr_drain(
    stderr: std::process::ChildStderr,
    keep_tail_bytes: usize,
) -> std::io::Result<std::sync::mpsc::Receiver<String>> {
    let (sender, receiver) = std::sync::mpsc::channel();
    std::thread::Builder::new()
        .name("a7-stderr-drain".into())
        .spawn(move || {
            use std::io::Read;
            let mut tail = std::collections::VecDeque::new();
            let mut total = 0usize;
            let mut reader = stderr;
            let mut buf = [0u8; 4096];
            loop {
                match reader.read(&mut buf) {
                    Ok(0) | Err(_) => break,
                    Ok(n) => {
                        total += n;
                        tail.push_back(buf[..n].to_vec());
                        while tail.iter().map(|c| c.len()).sum::<usize>() > keep_tail_bytes
                            && tail.len() > 1
                        {
                            tail.pop_front();
                        }
                    }
                }
            }
            let mut text = String::new();
            for chunk in tail {
                text.push_str(&String::from_utf8_lossy(&chunk));
            }
            if total > text.len() {
                let _ = sender.send(format!(
                    "…[stderr 共 {total} 字节，仅保留尾部 {} 字节]\n{text}",
                    text.len()
                ));
            } else {
                let _ = sender.send(text);
            }
        })?;
    Ok(receiver)
}

/// 每任务 deadline 看门狗：到点触发 cancel token；`disarm()` 在执行正常返回后停止。
/// 用独立的 finished 标志而不是 cancel token 来停止——否则正常完成的任务会被误判取消。
pub(crate) struct DeadlineWatch {
    finished: Arc<AtomicBool>,
    /// 看门狗自己触发了取消（而不是被外部取消）：失败原因据此标注超时。
    timed_out: Arc<AtomicBool>,
    monitor: Option<std::thread::JoinHandle<()>>,
}

impl DeadlineWatch {
    pub(crate) fn disarm(&self) {
        self.finished.store(true, Ordering::SeqCst);
    }

    /// 是否由看门狗触发了超时取消。
    pub(crate) fn timed_out(&self) -> bool {
        self.timed_out.load(Ordering::SeqCst)
    }
}

impl Drop for DeadlineWatch {
    fn drop(&mut self) {
        self.disarm();
        if let Some(monitor) = self.monitor.take() {
            let _ = monitor.join();
        }
    }
}

pub(crate) fn spawn_deadline_watch(cancel: CancelToken, timeout_secs: u64) -> DeadlineWatch {
    let finished = Arc::new(AtomicBool::new(false));
    let timed_out = Arc::new(AtomicBool::new(false));
    let monitor_finished = finished.clone();
    let monitor_timed_out = timed_out.clone();
    let timeout = std::time::Duration::from_secs(timeout_secs.max(1));
    let monitor = std::thread::Builder::new()
        .name("a7-deadline".into())
        .spawn(move || {
            let started = std::time::Instant::now();
            while !monitor_finished.load(Ordering::SeqCst) {
                if cancel.is_cancelled() {
                    return;
                }
                if started.elapsed() >= timeout {
                    monitor_timed_out.store(true, Ordering::SeqCst);
                    cancel.cancel();
                    return;
                }
                std::thread::sleep(std::time::Duration::from_millis(100));
            }
        })
        .ok();
    DeadlineWatch {
        finished,
        timed_out,
        monitor,
    }
}

/// 取消监视器只按 PID 给进程组发信号，不持有 `Child`，也不参与 wait/reap。
pub(crate) struct ChildCancellation {
    finished: Arc<AtomicBool>,
    cancelled: Arc<AtomicBool>,
    error: Arc<Mutex<Option<String>>>,
    monitor: Option<std::thread::JoinHandle<()>>,
}

impl ChildCancellation {
    /// 启动监视器；`terminate` 允许注入进程组终止函数（测试模拟 TERM/KILL 失败）。
    pub(crate) fn watch_with(
        pid: u32,
        cancel: &CancelToken,
        terminate: fn(u32) -> Result<(), String>,
    ) -> Self {
        let finished = Arc::new(AtomicBool::new(false));
        let cancelled = Arc::new(AtomicBool::new(false));
        let error = Arc::new(Mutex::new(None));
        let monitor_finished = finished.clone();
        let monitor_cancelled = cancelled.clone();
        let monitor_error = error.clone();
        let cancel = cancel.clone();
        let monitor = std::thread::spawn(move || {
            while !monitor_finished.load(Ordering::SeqCst) {
                if cancel.is_cancelled() {
                    if let Err(error) = terminate(pid) {
                        *monitor_error
                            .lock()
                            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(error);
                    }
                    monitor_cancelled.store(true, Ordering::SeqCst);
                    break;
                }
                std::thread::sleep(std::time::Duration::from_millis(10));
            }
        });
        Self {
            finished,
            cancelled,
            error,
            monitor: Some(monitor),
        }
    }

    /// 停止监视并等待监视线程退出。应在进程被 reaped 之前调用，避免 PID 复用后误杀。
    pub(crate) fn finish(&mut self) {
        self.finished.store(true, Ordering::SeqCst);
        if let Some(monitor) = self.monitor.take() {
            let _ = monitor.join();
        }
    }

    pub(crate) fn cancelled(&self) -> bool {
        self.cancelled.load(Ordering::SeqCst)
    }

    pub(crate) fn termination_error(&self) -> Option<String> {
        self.error
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }
}

impl Drop for ChildCancellation {
    fn drop(&mut self) {
        self.finish();
    }
}

/// 按 `(run_id, task_id)` 注册正在执行的任务令牌，控制面取消时能找到并触发它们。
#[derive(Clone, Default)]
pub struct CancelRegistry {
    inner: Arc<Mutex<BTreeMap<(crate::domain::RunId, TaskId), CancelToken>>>,
}

pub(crate) struct CancelRegistration {
    registry: CancelRegistry,
    key: (crate::domain::RunId, TaskId),
    token: CancelToken,
}

impl Drop for CancelRegistration {
    fn drop(&mut self) {
        let mut active = self
            .registry
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if active
            .get(&self.key)
            .is_some_and(|token| token.same(&self.token))
        {
            active.remove(&self.key);
        }
    }
}

impl CancelRegistration {
    /// 供调用方保存真实注册对象的占位对象；线程后端把真实注册对象放在
    /// `registrations` 中，直到 settle 结束才 drop。
    pub(crate) fn no_op() -> Self {
        Self {
            registry: CancelRegistry::default(),
            key: (crate::domain::RunId::new(), TaskId::new()),
            token: CancelToken::new(),
        }
    }
}

impl CancelRegistry {
    pub(crate) fn register(
        &self,
        run_id: crate::domain::RunId,
        task_id: TaskId,
        token: CancelToken,
    ) -> CancelRegistration {
        self.inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .insert((run_id, task_id), token.clone());
        CancelRegistration {
            registry: self.clone(),
            key: (run_id, task_id),
            token,
        }
    }

    pub(crate) fn cancel_run(&self, run_id: crate::domain::RunId) -> usize {
        let tokens: Vec<CancelToken> = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .iter()
            .filter(|((run, _), _)| *run == run_id)
            .map(|(_, token)| token.clone())
            .collect();
        let count = tokens.len();
        for token in tokens {
            token.cancel();
        }
        count
    }
}

/// 并行执行需要的工厂：每个任务一个独立执行器（`&mut` 不能跨线程共享）。
pub trait ExecutorFactory {
    fn create(&self, task: &TaskSpec) -> Box<dyn Executor + Send>;
}

/// 控制面与正在执行的任务共享的信箱注册表。
#[derive(Clone, Default)]
pub struct MailboxRegistry {
    inner: std::sync::Arc<
        std::sync::Mutex<std::collections::BTreeMap<(crate::domain::RunId, TaskId), MailboxHandle>>,
    >,
}

struct MailboxRequest {
    text: String,
    ack: std::sync::mpsc::SyncSender<Result<(), String>>,
}

#[derive(Clone)]
struct MailboxHandle {
    sender: std::sync::mpsc::Sender<MailboxRequest>,
}

/// 执行线程持有的信箱接收端；收到消息后同步调用执行器并回执控制面。
pub struct MailboxReceiver {
    receiver: std::sync::mpsc::Receiver<MailboxRequest>,
}

impl MailboxReceiver {
    pub fn recv_timeout<E: Executor + ?Sized>(
        &self,
        executor: &mut E,
        timeout: std::time::Duration,
    ) -> Result<(), std::sync::mpsc::RecvTimeoutError> {
        let request = self.receiver.recv_timeout(timeout)?;
        let result = executor
            .deliver_mailbox(&request.text)
            .map_err(|error| error.to_string());
        let _ = request.ack.send(result);
        Ok(())
    }
}

pub(crate) struct MailboxSession {
    registry: MailboxRegistry,
    run_id: crate::domain::RunId,
    task_id: TaskId,
    receiver: MailboxReceiver,
    registered: bool,
}

impl MailboxSession {
    pub(crate) fn receiver(&self) -> &MailboxReceiver {
        &self.receiver
    }
}

impl Drop for MailboxSession {
    fn drop(&mut self) {
        if self.registered {
            self.registry
                .inner
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .remove(&(self.run_id, self.task_id));
        }
    }
}

impl MailboxRegistry {
    pub(crate) fn register(
        &self,
        run_id: crate::domain::RunId,
        task_id: TaskId,
        enabled: bool,
    ) -> MailboxSession {
        let (sender, receiver) = std::sync::mpsc::channel();
        if enabled {
            self.inner
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .insert((run_id, task_id), MailboxHandle { sender });
        }
        MailboxSession {
            registry: self.clone(),
            run_id,
            task_id,
            receiver: MailboxReceiver { receiver },
            registered: enabled,
        }
    }

    pub(crate) fn deliver(
        &self,
        run_id: crate::domain::RunId,
        task_id: TaskId,
        text: &str,
    ) -> Result<(), String> {
        let handle = self
            .inner
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .get(&(run_id, task_id))
            .cloned();
        let Some(handle) = handle else {
            return Err("任务没有可用的信箱".into());
        };
        let (ack, receipt) = std::sync::mpsc::sync_channel(1);
        handle
            .sender
            .send(MailboxRequest {
                text: text.to_string(),
                ack,
            })
            .map_err(|_| "任务信箱已关闭".to_string())?;
        receipt
            .recv()
            .map_err(|_| "任务信箱未返回送达回执".to_string())?
    }
}

/// 固定的脚本化工厂，便于测试并行行为。
pub struct ScriptedFactory {
    outcome: TaskOutcome,
    /// 每个任务的模拟耗时，用于断言并行确实生效。
    delay_per_task: std::time::Duration,
}

impl ScriptedFactory {
    pub fn new(outcome: TaskOutcome) -> Self {
        Self {
            outcome,
            delay_per_task: std::time::Duration::ZERO,
        }
    }

    pub fn with_delay(mut self, delay: std::time::Duration) -> Self {
        self.delay_per_task = delay;
        self
    }
}

struct DelayedExecutor {
    outcome: TaskOutcome,
    delay: std::time::Duration,
}

impl Executor for DelayedExecutor {
    fn execute_task(
        &mut self,
        _task: &TaskSpec,
        _upstream: &[UpstreamInput],
        _sink: &mut dyn crate::runtime::ProcessSink,
    ) -> Result<TaskOutcome, ExecError> {
        if !self.delay.is_zero() {
            std::thread::sleep(self.delay);
        }
        Ok(self.outcome.clone())
    }
}

/// 默认 execute_full 只承诺 execute_task 返回；无法中途取消的实现必须声明为不可协作。
/// 引擎据此在并行截止时隔离 worker，而不是永久 join。
impl ExecutorFactory for ScriptedFactory {
    fn create(&self, _task: &TaskSpec) -> Box<dyn Executor + Send> {
        Box::new(DelayedExecutor {
            outcome: self.outcome.clone(),
            delay: self.delay_per_task,
        })
    }
}

pub trait Executor {
    /// **唯一必须实现的方法**：顶层执行入口。
    ///
    /// 引擎只调用这一个方法（通过 `execute_full`），因此实现者不可能"实现了别的方法
    /// 但引擎调不到"。其余方法是**可选能力的收窄覆盖**，默认都转发到它。
    ///
    /// 早期版本有 5 个互相嵌套的默认方法，导致真实执行器实现 `execute_task`
    /// 却被默认链跳过、上游与事件全部丢失（2026-12-04 评审发现）。
    fn execute_task(
        &mut self,
        task: &TaskSpec,
        upstream: &[UpstreamInput],
        sink: &mut dyn crate::runtime::ProcessSink,
    ) -> Result<TaskOutcome, ExecError>;

    /// 是否需要信箱能力（运行中追加指令）。
    fn supports_mailbox(&self) -> bool {
        false
    }

    /// 是否能在执行中途响应取消信号。
    fn supports_cancel(&self) -> bool {
        false
    }

    /// 引擎的统一调用入口：把邮箱与取消令牌一并递交给实现者。
    ///
    /// 默认实现忽略邮箱，直接走 `execute_task`。
    fn execute_full(
        &mut self,
        task: &TaskSpec,
        upstream: &[UpstreamInput],
        sink: &mut dyn crate::runtime::ProcessSink,
        _cancel: &CancelToken,
        _mailbox: &MailboxReceiver,
    ) -> Result<TaskOutcome, ExecError> {
        self.execute_task(task, upstream, sink)
    }

    /// 运行中接收一条信箱消息。仅当 `supports_mailbox()` 为真时由引擎调用。
    fn deliver_mailbox(&mut self, _msg: &str) -> Result<(), ExecError> {
        Err(ExecError("执行器不支持信箱".into()))
    }
}

/// 按任务标题配置好的脚本化执行器，用于端到端测试与演示。
#[derive(Debug, Default)]
pub struct ScriptedExecutor {
    script: BTreeMap<String, TaskOutcome>,
}

impl ScriptedExecutor {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with(mut self, title: &str, outcome: TaskOutcome) -> Self {
        self.script.insert(title.to_string(), outcome);
        self
    }

    /// 默认行为：不给任何证据，用来证明"只自报完成不会成功"。
    pub fn with_empty(mut self, title: &str) -> Self {
        self.script
            .insert(title.to_string(), TaskOutcome::default());
        self
    }
}

impl Executor for ScriptedExecutor {
    fn execute_task(
        &mut self,
        task: &TaskSpec,
        _upstream: &[UpstreamInput],
        _sink: &mut dyn crate::runtime::ProcessSink,
    ) -> Result<TaskOutcome, ExecError> {
        Ok(self.script.get(&task.title).cloned().unwrap_or_default())
    }
}

// ---- 构造证据的小工具，测试和演示都用它 ----

pub fn outcome() -> TaskOutcome {
    TaskOutcome::default()
}

impl TaskOutcome {
    pub fn artifact(mut self, kind: &str) -> Self {
        self.evidence.artifacts.push(Artifact {
            id: ArtifactId::new(),
            task_id: TaskId::new(),
            kind: kind.to_string(),
            reference: format!("ref://{kind}"),
            // 由引擎在提交时按当前执行代统一赋值。
            attempt: 0,
        });
        self
    }

    pub fn check(mut self, check_id: &str, phase: CheckPhase, passed: bool) -> Self {
        self.evidence.checks.push(CheckResult {
            check_id: check_id.to_string(),
            task_id: None,
            phase,
            passed,
            exit_code: Some(if passed { 0 } else { 1 }),
            output_ref: Some(format!("ref://check/{check_id}")),
            reproduction_command: None,
            attempt: 0,
            // 脚本化执行器模拟的是"Agent 报告"，真实引擎执行请用 `check_by_engine`。
            source: crate::domain::CheckSource::Agent,
        });
        self
    }

    pub fn reproduction_command(mut self, check_id: &str, command: &str) -> Self {
        if let Some(check) = self
            .evidence
            .checks
            .iter_mut()
            .rev()
            .find(|check| check.check_id == check_id && check.phase == CheckPhase::Before)
        {
            check.reproduction_command = Some(command.to_string());
        }
        self
    }

    /// 标记为"引擎自己跑出来的"检查（可信来源）。
    pub fn check_by_engine(mut self, check_id: &str, passed: bool, exit_code: Option<i32>) -> Self {
        self.evidence.checks.push(CheckResult {
            check_id: check_id.to_string(),
            task_id: None,
            phase: CheckPhase::After,
            passed,
            exit_code,
            output_ref: None,
            reproduction_command: None,
            attempt: 0,
            source: crate::domain::CheckSource::Engine,
        });
        self
    }

    pub fn review(mut self, role: &str, verdict: Verdict) -> Self {
        self.evidence.reviews.push(Review {
            reviewer_role: role.to_string(),
            verdict,
            summary: format!("{role} said {verdict:?}"),
            attempt: 0,
            execution: None,
        });
        self
    }

    pub fn reporting(mut self, text: &str) -> Self {
        self.self_report = text.to_string();
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::Access;

    #[test]
    fn scripted_executor_returns_configured_outcome() {
        let task = TaskSpec::new("a", "dev", Access::Read);
        let mut exec = ScriptedExecutor::new().with("a", outcome().artifact("report"));
        let out = exec
            .execute_task(&task, &[], &mut crate::runtime::NoopSink)
            .unwrap();
        assert_eq!(out.evidence.artifacts.len(), 1);
    }

    #[test]
    fn unknown_task_yields_empty_evidence() {
        let task = TaskSpec::new("mystery", "dev", Access::Read);
        let mut exec = ScriptedExecutor::new();
        assert_eq!(
            exec.execute_task(&task, &[], &mut crate::runtime::NoopSink)
                .unwrap(),
            TaskOutcome::default()
        );
    }

    /// D8：`ExecutorFactory::create(task)` 必须拿到 task，才能按 role 路由 runtime。
    #[test]
    fn executor_factory_receives_task_role_for_routing() {
        #[derive(Default)]
        struct RoleSpy {
            roles: std::sync::Arc<std::sync::Mutex<Vec<String>>>,
        }
        impl ExecutorFactory for RoleSpy {
            fn create(&self, task: &TaskSpec) -> Box<dyn Executor + Send> {
                self.roles.lock().unwrap().push(task.role.clone());
                Box::new(DelayedExecutor {
                    outcome: TaskOutcome::default(),
                    delay: std::time::Duration::ZERO,
                })
            }
        }

        let spy = RoleSpy::default();
        let reviewer = TaskSpec::new("审查", "reviewer", Access::Read);
        let developer = TaskSpec::new("实现", "developer", Access::Write);
        let _ = spy.create(&reviewer);
        let _ = spy.create(&developer);

        let roles = spy.roles.lock().unwrap().clone();
        assert_eq!(roles, vec!["reviewer".to_string(), "developer".to_string()]);
    }

    #[test]
    fn process_group_kill_failure_is_reported() {
        let error = signal_process_group(1, -1).unwrap_err();
        assert_eq!(error.raw_os_error(), Some(EINVAL));
    }

    #[test]
    fn term_failure_still_attempts_kill() {
        static SIGNALS: std::sync::Mutex<Vec<i32>> = std::sync::Mutex::new(Vec::new());
        fn record(_pid: u32, signal: i32) -> std::io::Result<()> {
            SIGNALS.lock().unwrap().push(signal);
            Err(std::io::Error::from_raw_os_error(1))
        }
        let error = terminate_process_group_with(123, record).unwrap_err();
        assert!(error.contains("TERM") && error.contains("KILL"), "{error}");
        assert_eq!(*SIGNALS.lock().unwrap(), vec![SIGTERM, SIGKILL]);
    }

    #[test]
    fn bounded_wait_reports_live_child() {
        let mut command = Command::new("sleep");
        command.arg("60");
        process_group(&mut command);
        let mut child = command.spawn().unwrap();
        let pid = child.id();
        let result = wait_child_bounded(&mut child, std::time::Duration::from_millis(20)).unwrap();
        assert!(result.is_none());
        terminate_process_group(pid).unwrap();
        assert!(
            wait_child_bounded(&mut child, std::time::Duration::from_secs(2))
                .unwrap()
                .is_some()
        );
    }
}
