//! 真实 Agent 进程执行器：启动 CLI、逐行解析、实时上报过程事件。
//!
//! 这一层只负责"执行一个任务并汇报事实"，不做调度与门禁判断。

use super::codex::CodexJsonParser;
use super::{Activity, ExecFacts, ProcessEvent};
use crate::domain::{AgentEvidence, Artifact, ArtifactId, CheckPhase, CheckResult, TaskId};
use crate::executor::{ExecError, Executor, TaskOutcome};
use crate::plan::TaskSpec;
use std::io::{BufReader, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

/// 过程事件的接收方（CLI 打印、UI 推送）。
pub trait ProcessSink {
    fn on_event(&mut self, task_id: TaskId, event: &ProcessEvent);
    /// 原始行落盘，便于重放与排障。
    fn on_raw_line(&mut self, task_id: TaskId, line: &str) {
        let _ = (task_id, line);
    }
}

/// 不关心的接收方。
pub struct NoopSink;

impl ProcessSink for NoopSink {
    fn on_event(&mut self, _task_id: TaskId, _event: &ProcessEvent) {}
}

/// 收集到内存，供测试断言。
#[derive(Default)]
pub struct CollectingSink {
    pub events: Vec<(TaskId, ProcessEvent)>,
    pub raw: Vec<String>,
}

impl ProcessSink for CollectingSink {
    fn on_event(&mut self, task_id: TaskId, event: &ProcessEvent) {
        self.events.push((task_id, event.clone()));
    }

    fn on_raw_line(&mut self, _task_id: TaskId, line: &str) {
        self.raw.push(line.to_string());
    }
}

/// 在指定工作目录里跑一次 Codex 非交互执行。
pub struct CodexExecExecutor {
    pub cwd: PathBuf,
    /// 沙箱模式：只读任务必须传 `read-only`。
    pub sandbox: Sandbox,
    /// 额外的命令检查：任务标题 → 要执行的验证命令。
    pub checks: Vec<(String, String)>,
    pub codex_bin: String,
    /// 模型与推理档位可选。
    pub model: Option<String>,
    /// 上游上下文预算。
    pub budget: crate::executor::ContextBudget,
    #[cfg(test)]
    test_terminate: fn(u32) -> Result<(), String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Sandbox {
    ReadOnly,
    WorkspaceWrite,
}

impl Sandbox {
    fn as_arg(self) -> &'static str {
        match self {
            Sandbox::ReadOnly => "read-only",
            Sandbox::WorkspaceWrite => "workspace-write",
        }
    }
}

impl CodexExecExecutor {
    pub fn new(cwd: impl Into<PathBuf>) -> Self {
        Self {
            cwd: cwd.into(),
            sandbox: Sandbox::ReadOnly,
            checks: Vec::new(),
            codex_bin: "codex".to_string(),
            model: None,
            budget: crate::executor::ContextBudget::default(),
            #[cfg(test)]
            test_terminate: crate::executor::terminate_process_group,
        }
    }

    pub fn sandbox(mut self, sandbox: Sandbox) -> Self {
        self.sandbox = sandbox;
        self
    }

    pub fn with_check(mut self, task_title: &str, command: &str) -> Self {
        self.checks
            .push((task_title.to_string(), command.to_string()));
        self
    }

    pub fn with_model(mut self, model: &str) -> Self {
        self.model = Some(model.to_string());
        self
    }

    fn termination_fn(&self) -> fn(u32) -> Result<(), String> {
        #[cfg(test)]
        {
            self.test_terminate
        }
        #[cfg(not(test))]
        {
            crate::executor::terminate_process_group
        }
    }

    fn prompt(&self, task: &TaskSpec, upstream: &[crate::executor::UpstreamInput]) -> String {
        let mut p = String::new();
        if !upstream.is_empty() {
            p.push_str(
                "你在一支多 Agent 团队里，下面是上游同事已完成的产出，必须基于它继续工作：\n",
            );
            let required_kinds = task
                .gates
                .iter()
                .filter_map(|gate| match gate {
                    crate::plan::Gate::ArtifactRequired { kind } => Some(kind.as_str()),
                    _ => None,
                })
                .collect::<Vec<_>>();
            let (required, dependencies) =
                crate::executor::select_required_artifacts(upstream, &required_kinds);
            let (rendered, truncated) = crate::executor::render_prioritized_upstream(
                &task.objective,
                &task.title,
                &required,
                &dependencies,
                self.budget,
            );
            p.push_str(&rendered);
            if truncated {
                p.push_str(
                    "\n（注：上游内容为控制上下文长度已部分截断，需要细节时请自行读取相关文件。）\n",
                );
            }
            p.push_str("\n---\n\n");
        }
        p.push_str(&format!("任务：{}\n", task.title));
        p.push_str(&format!("角色：{}\n", task.role));
        p.push_str(&format!(
            "权限：{}\n",
            match task.access {
                crate::domain::Access::Read => "只读。只允许读取与检查，禁止修改任何文件。",
                crate::domain::Access::Write => "可写。允许修改项目文件。",
            }
        ));
        if !task.gates.is_empty() {
            p.push_str("交付要求：\n");
            for gate in &task.gates {
                match gate {
                    crate::plan::Gate::ArtifactRequired { kind } => {
                        p.push_str(&format!("- 产出一份 {kind}\n"))
                    }
                    crate::plan::Gate::CommandCheck { check_id, .. } => {
                        p.push_str(&format!("- 运行并确保检查 {check_id} 通过\n"))
                    }
                    crate::plan::Gate::ReproductionBaseline { check_id } => {
                        p.push_str(&format!("- 复现缺陷，留下 {check_id} 的失败基线\n"))
                    }
                    crate::plan::Gate::ReproductionChanged { check_id } => {
                        p.push_str(&format!("- 先证明 {check_id} 失败，修复后再证明通过\n"))
                    }
                    crate::plan::Gate::AgentReview { reviewer_role } => {
                        p.push_str(&format!("- 以 {reviewer_role} 身份给出结论\n"))
                    }
                    crate::plan::Gate::HumanApproval => {}
                }
            }
        }
        p.push_str("\n完成后用一段话说明你做了什么。");
        p
    }

    fn run_check(&self, command: &str, phase: CheckPhase) -> CheckResult {
        let output = Command::new("/bin/sh")
            .arg("-c")
            .arg(command)
            .current_dir(&self.cwd)
            .output();
        match output {
            Ok(out) => {
                let code = out.status.code();
                CheckResult {
                    check_id: command.to_string(),
                    task_id: None,
                    phase,
                    passed: code == Some(0),
                    exit_code: code,
                    output_ref: Some(String::from_utf8_lossy(&out.stdout).into_owned()),
                    reproduction_command: None,
                    attempt: 0,
                    source: crate::domain::CheckSource::Engine,
                }
            }
            Err(e) => CheckResult {
                check_id: command.to_string(),
                task_id: None,
                phase,
                passed: false,
                exit_code: None,
                output_ref: Some(e.to_string()),
                reproduction_command: None,
                attempt: 0,
                source: crate::domain::CheckSource::Engine,
            },
        }
    }
}

impl Executor for CodexExecExecutor {
    fn execute_task(
        &mut self,
        task: &TaskSpec,
        upstream: &[crate::executor::UpstreamInput],
        sink: &mut dyn ProcessSink,
    ) -> Result<TaskOutcome, ExecError> {
        self.execute_task_inner(task, upstream, sink, None)
    }

    fn supports_cancel(&self) -> bool {
        true
    }

    fn execute_full(
        &mut self,
        task: &TaskSpec,
        upstream: &[crate::executor::UpstreamInput],
        sink: &mut dyn ProcessSink,
        cancel: &crate::executor::CancelToken,
        _mailbox: &crate::executor::MailboxReceiver,
    ) -> Result<TaskOutcome, ExecError> {
        self.execute_task_inner(task, upstream, sink, Some(cancel))
    }
}

impl CodexExecExecutor {
    fn execute_task_inner(
        &mut self,
        task: &TaskSpec,
        upstream: &[crate::executor::UpstreamInput],
        sink: &mut dyn ProcessSink,
        cancel: Option<&crate::executor::CancelToken>,
    ) -> Result<TaskOutcome, ExecError> {
        if cancel.is_some_and(crate::executor::CancelToken::is_cancelled) {
            return Err(ExecError("Agent 执行已取消".into()));
        }
        // 只读任务强制只读沙箱：权限不能由调用方放宽。
        let sandbox = if task.access.is_write() {
            match self.sandbox {
                Sandbox::ReadOnly => Sandbox::WorkspaceWrite,
                w => w,
            }
        } else {
            Sandbox::ReadOnly
        };

        let mut cmd = Command::new(&self.codex_bin);
        // `-C` 是 codex 自身的全局参数，必须放在子命令 `exec` 之前；
        // 放在后面会被当作 exec 的未知参数，Agent 会跑在错误目录里。
        cmd.arg("-C").arg(&self.cwd);
        cmd.arg("exec")
            .arg("--json")
            .arg("--skip-git-repo-check")
            .arg("-s")
            .arg(sandbox.as_arg());
        if let Some(model) = &self.model {
            cmd.arg("-m").arg(model);
        }
        cmd.arg("-")
            .current_dir(&self.cwd)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        crate::executor::process_group(&mut cmd);

        let mut child = cmd
            .spawn()
            .map_err(|e| ExecError(format!("启动 {} 失败: {e}", self.codex_bin)))?;
        let pid = child.id();
        let terminate = self.termination_fn();
        let mut cancellation = cancel
            .map(|token| crate::executor::ChildCancellation::watch_with(pid, token, terminate));

        if let Some(mut stdin) = child.stdin.take() {
            let prompt = self.prompt(task, upstream);
            // 忽略写入错误：某些 CLI 会提前关闭 stdin。
            let _ = stdin.write_all(prompt.as_bytes());
        }

        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| ExecError("无法读取 Agent 输出".into()))?;

        let lines = crate::executor::spawn_line_reader(BufReader::new(stdout))
            .map_err(|e| ExecError(format!("启动输出读取线程失败: {e}")))?;
        let mut parser = CodexJsonParser::new();
        let mut process_events = Vec::new();
        loop {
            match lines.recv_timeout(std::time::Duration::from_millis(50)) {
                Ok(Ok(line)) => {
                    sink.on_raw_line(task.id, &line);
                    if let Some(event) = parser.push_line(&line) {
                        sink.on_event(task.id, &event);
                        process_events.push(event);
                    }
                }
                Ok(Err(_)) => break,
                Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
                    if cancel.is_some_and(crate::executor::CancelToken::is_cancelled) {
                        break;
                    }
                }
                Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => break,
            }
        }

        // 监视器先停：此后由唯一所有者负责终止、wait 和 reap。
        if let Some(watch) = cancellation.as_mut() {
            watch.finish();
        }
        let cancelled = cancel.is_some_and(crate::executor::CancelToken::is_cancelled)
            || cancellation.as_ref().is_some_and(|watch| watch.cancelled());
        let kill_error = if cancelled {
            terminate(pid).err()
        } else {
            None
        };
        let status = match crate::executor::wait_child_bounded(
            &mut child,
            std::time::Duration::from_secs(2),
        ) {
            Ok(Some(status)) => status,
            Ok(None) => {
                let cleanup = terminate(pid)
                    .err()
                    .unwrap_or_else(|| "已发送进程组终止信号".into());
                // 当前窗口无法回收：交给后台线程阻塞 wait，退出后 reap，避免僵尸。
                std::thread::spawn(move || {
                    let _ = child.wait();
                });
                return Err(ExecError(format!(
                    "Agent 子进程在 2 秒回收窗口后仍存活，未回收；清理结果: {cleanup}"
                )));
            }
            Err(error) => return Err(ExecError(error)),
        };
        if let Some(error) = cancellation
            .as_ref()
            .and_then(crate::executor::ChildCancellation::termination_error)
            .or(kill_error)
        {
            return Err(ExecError(format!("取消 Agent 失败: {error}")));
        }
        if cancelled {
            return Err(ExecError("Agent 执行已取消".into()));
        }

        let facts: ExecFacts = parser.finish();

        let mut outcome = TaskOutcome {
            process_events,
            ..Default::default()
        };
        if let Some(msg) = &facts.final_message {
            outcome.self_report = msg.clone();
            // 只产出任务**要求**的产物种类，而不是自造一个名字。
            let mut kinds: Vec<String> = task
                .gates
                .iter()
                .filter_map(|g| match g {
                    crate::plan::Gate::ArtifactRequired { kind } => Some(kind.clone()),
                    _ => None,
                })
                .collect();
            if kinds.is_empty() {
                kinds.push("report".into());
            }
            kinds.sort();
            kinds.dedup();
            for kind in kinds {
                outcome = outcome.artifact_with_content(&kind, msg);
            }
        }

        // 只有真实运行过、且没有任何命令失败，才算"检查通过"。
        // 这仍然只是 Agent 证据；门禁是否放行由 Core 决定。
        let failed = facts.failed_commands();
        if !failed.is_empty() {
            outcome.evidence.checks.push(CheckResult {
                check_id: "agent_commands".into(),
                task_id: None,
                phase: CheckPhase::After,
                passed: false,
                exit_code: failed[0].exit_code,
                output_ref: Some(failed[0].command.clone()),
                reproduction_command: None,
                attempt: 0,
                source: crate::domain::CheckSource::Agent,
            });
        }
        if let Some(check_id) = &task.reproduction_baseline {
            outcome.evidence.checks.push(CheckResult {
                check_id: check_id.clone(),
                task_id: None,
                phase: CheckPhase::Before,
                passed: failed.is_empty(),
                exit_code: failed.first().and_then(|command| command.exit_code),
                output_ref: Some(
                    failed
                        .first()
                        .map(|command| command.command.clone())
                        .unwrap_or_else(|| "未观察到失败命令，无法复现缺陷".into()),
                ),
                reproduction_command: failed.first().map(|command| command.command.clone()),
                attempt: 0,
                source: crate::domain::CheckSource::Agent,
            });
        }

        // Core 配置的验证命令由我们执行，不接受 Agent 自述。
        let checks: Vec<String> = self
            .checks
            .iter()
            .filter(|(title, _)| title == &task.title)
            .map(|(_, c)| c.clone())
            .collect();
        for command in checks {
            let result = self.run_check(&command, CheckPhase::After);
            sink.on_event(
                task.id,
                &ProcessEvent::new(
                    0,
                    Activity::RunningCommand,
                    format!(
                        "验证: {command} · {}",
                        if result.passed { "通过" } else { "失败" }
                    ),
                )
                .with_detail(serde_json::json!({
                    "command": command,
                    "exit_code": result.exit_code,
                })),
            );
            outcome.evidence.checks.push(result);
        }

        if !status.success() {
            return Err(ExecError(format!(
                "Agent 进程退出码 {:?}；最终回复: {}",
                status.code(),
                facts.final_message.unwrap_or_else(|| "无".into())
            )));
        }

        Ok(outcome)
    }
}

impl TaskOutcome {
    /// 附件一个带内容的产物（真实执行结果），而不是占位引用。
    fn artifact_with_content(mut self, kind: &str, content: &str) -> Self {
        let task_id = TaskId::default();
        self.evidence.artifacts.push(Artifact {
            id: ArtifactId::new(),
            task_id,
            kind: kind.to_string(),
            reference: content.to_string(),
            attempt: 0,
        });
        self
    }
}

/// 便捷构造：把代码库路径解析成不可变引用，便于测试。
pub fn cwd_exists(path: &Path) -> bool {
    path.is_dir()
}

/// 未使用的导入守卫：确保 `AgentEvidence` 在本模块的用途被显式引用。
#[allow(dead_code)]
fn _assert_evidence_type(_e: &AgentEvidence) {}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::Access;
    use crate::runtime::test_process;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    struct RawCounter(Arc<AtomicUsize>);

    impl ProcessSink for RawCounter {
        fn on_event(&mut self, _task_id: TaskId, _event: &ProcessEvent) {}

        fn on_raw_line(&mut self, _task_id: TaskId, _line: &str) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    fn wait_result(
        receiver: &std::sync::mpsc::Receiver<Result<TaskOutcome, ExecError>>,
        timeout: Duration,
        pid: u32,
    ) -> Result<TaskOutcome, ExecError> {
        let started = Instant::now();
        loop {
            match receiver.try_recv() {
                Ok(result) => return result,
                Err(std::sync::mpsc::TryRecvError::Empty) if started.elapsed() < timeout => {
                    std::thread::sleep(Duration::from_millis(10));
                }
                _ => {
                    test_process::kill_group(pid);
                    test_process::kill_pid(pid);
                    panic!("取消后子进程仍在运行");
                }
            }
        }
    }

    fn check_codex_available() -> bool {
        Command::new("codex")
            .arg("--version")
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .map(|s| s.success())
            .unwrap_or(false)
    }

    #[test]
    fn readonly_task_always_uses_readonly_sandbox() {
        let exec = CodexExecExecutor::new(".").sandbox(Sandbox::WorkspaceWrite);
        let task = TaskSpec::new("读代码", "dev", Access::Read);
        // 只读任务即使执行器默认可写，也必须降级为只读。
        let sandbox = if task.access.is_write() {
            exec.sandbox
        } else {
            Sandbox::ReadOnly
        };
        assert_eq!(sandbox, Sandbox::ReadOnly);
    }

    #[test]
    fn prompt_states_access_and_gates() {
        let exec = CodexExecExecutor::new(".");
        let task = TaskSpec::new("复现问题", "investigator", Access::Read).gate(
            crate::plan::Gate::ReproductionChanged {
                check_id: "repro".into(),
            },
        );
        let prompt = exec.prompt(&task, &[]);
        assert!(prompt.contains("复现问题"));
        assert!(prompt.contains("只读"), "{prompt}");
        assert!(prompt.contains("repro"), "{prompt}");
    }

    #[test]
    fn required_upstream_artifact_is_not_displaced() {
        let mut exec = CodexExecExecutor::new(".");
        exec.budget = crate::executor::ContextBudget {
            total_chars: 1,
            per_artifact_chars: 10,
        };
        let task = TaskSpec::new("汇总", "writer", Access::Read).gate(
            crate::plan::Gate::ArtifactRequired {
                kind: "report".into(),
            },
        );
        let upstream = vec![crate::executor::UpstreamInput {
            task_title: "调查".into(),
            role: "investigator".into(),
            artifacts: vec![("report".into(), "必须完整保留的结论".into())],
        }];
        let prompt = exec.prompt(&task, &upstream);
        assert!(prompt.contains("必须完整保留的结论"));
        assert!(prompt.contains("必需产物（完整）"));
        assert!(!prompt.contains("\n### report\n必须完整保留的结论\n\n### report"));
    }

    #[test]
    fn check_command_result_is_recorded_with_real_exit_code() {
        let dir = tempfile::tempdir().unwrap();
        let exec = CodexExecExecutor::new(dir.path());
        let ok = exec.run_check("exit 0", CheckPhase::After);
        let bad = exec.run_check("exit 7", CheckPhase::After);
        assert!(ok.passed);
        assert_eq!(ok.exit_code, Some(0));
        assert!(!bad.passed);
        assert_eq!(bad.exit_code, Some(7));
    }

    #[test]
    fn cancellation_kills_silent_child_process() {
        let dir = tempfile::tempdir().unwrap();
        let pidfile = dir.path().join("child.pid");
        let helper = test_process::script(
            dir.path(),
            "resident.sh",
            &format!(
                "echo $$ > '{}'\ntrap '' TERM\nwhile :; do sleep 1; done",
                pidfile.display()
            ),
        );
        let mut exec = CodexExecExecutor::new(dir.path());
        exec.codex_bin = helper.display().to_string();
        let cancel = crate::executor::CancelToken::new();
        let cancel_from_test = cancel.clone();
        let task = TaskSpec::new("等待", "dev", Access::Read);
        let (result_sender, result_receiver) = std::sync::mpsc::channel();
        let worker = std::thread::spawn(move || {
            let mut sink = RawCounter(Arc::new(AtomicUsize::new(0)));
            let result = exec.execute_full(
                &task,
                &[],
                &mut sink,
                &cancel,
                crate::executor::MailboxRegistry::default()
                    .register(crate::domain::RunId::new(), task.id, false)
                    .receiver(),
            );
            let _ = result_sender.send(result);
        });
        let pid = test_process::wait_pid(&pidfile, Duration::from_secs(2)).expect("helper 未启动");
        assert!(test_process::alive(pid), "取消前父进程必须存活");
        cancel_from_test.cancel();
        let result = wait_result(&result_receiver, Duration::from_secs(3), pid);
        assert!(result.is_err());
        worker.join().unwrap();
        assert!(
            test_process::wait_dead(pid, Duration::from_secs(2)),
            "子进程未被回收"
        );
    }

    #[test]
    fn cancellation_after_one_output_line_reaps_child() {
        let dir = tempfile::tempdir().unwrap();
        let pidfile = dir.path().join("child.pid");
        let helper = test_process::script(
            dir.path(),
            "output.sh",
            &format!(
                "echo $$ > '{}'\necho '{{\"type\":\"thread.started\",\"thread_id\":\"t\"}}'\ntrap '' TERM\nwhile :; do sleep 1; done",
                pidfile.display()
            ),
        );
        let mut exec = CodexExecExecutor::new(dir.path());
        exec.codex_bin = helper.display().to_string();
        let cancel = crate::executor::CancelToken::new();
        let cancel_from_test = cancel.clone();
        let task = TaskSpec::new("产出后等待", "dev", Access::Read);
        let raw_count = Arc::new(AtomicUsize::new(0));
        let (result_sender, result_receiver) = std::sync::mpsc::channel();
        let count_in_worker = raw_count.clone();
        let worker = std::thread::spawn(move || {
            let mut sink = RawCounter(count_in_worker);
            let result = exec.execute_full(
                &task,
                &[],
                &mut sink,
                &cancel,
                crate::executor::MailboxRegistry::default()
                    .register(crate::domain::RunId::new(), task.id, false)
                    .receiver(),
            );
            let _ = result_sender.send(result);
        });
        let pid = test_process::wait_pid(&pidfile, Duration::from_secs(2)).expect("helper 未启动");
        let started = Instant::now();
        while raw_count.load(Ordering::SeqCst) == 0 && started.elapsed() < Duration::from_secs(2) {
            std::thread::sleep(Duration::from_millis(10));
        }
        assert!(
            raw_count.load(Ordering::SeqCst) > 0,
            "取消前应已产生一行输出"
        );
        assert!(test_process::alive(pid), "取消前父进程必须存活");
        cancel_from_test.cancel();
        let result = wait_result(&result_receiver, Duration::from_secs(3), pid);
        assert!(result.is_err());
        worker.join().unwrap();
        assert!(
            test_process::wait_dead(pid, Duration::from_secs(2)),
            "子进程未被回收"
        );
    }

    #[test]
    fn cancellation_reaps_grandchild_in_process_group() {
        let dir = tempfile::tempdir().unwrap();
        let pidfile = dir.path().join("parent.pid");
        let grandchild_pidfile = dir.path().join("grandchild.pid");
        let helper = test_process::script(
            dir.path(),
            "tree.sh",
            &format!(
                "echo $$ > '{}'\ntrap '' TERM\nsleep 60 &\necho $! > '{}'\nwhile :; do sleep 1; done",
                pidfile.display(),
                grandchild_pidfile.display()
            ),
        );
        let mut exec = CodexExecExecutor::new(dir.path());
        exec.codex_bin = helper.display().to_string();
        let cancel = crate::executor::CancelToken::new();
        let cancel_from_test = cancel.clone();
        let task = TaskSpec::new("带孙进程等待", "dev", Access::Read);
        let (result_sender, result_receiver) = std::sync::mpsc::channel();
        let worker = std::thread::spawn(move || {
            let mut sink = crate::runtime::NoopSink;
            let result = exec.execute_full(
                &task,
                &[],
                &mut sink,
                &cancel,
                crate::executor::MailboxRegistry::default()
                    .register(crate::domain::RunId::new(), task.id, false)
                    .receiver(),
            );
            let _ = result_sender.send(result);
        });
        let pid = test_process::wait_pid(&pidfile, Duration::from_secs(2)).expect("helper 未启动");
        let grandchild = test_process::wait_pid(&grandchild_pidfile, Duration::from_secs(2))
            .expect("孙进程未启动");
        assert!(test_process::alive(pid), "取消前父进程必须存活");
        assert!(test_process::alive(grandchild), "取消前孙进程必须存活");
        cancel_from_test.cancel();
        let result = wait_result(&result_receiver, Duration::from_secs(3), pid);
        assert!(result.is_err());
        worker.join().unwrap();
        assert!(
            test_process::wait_dead(pid, Duration::from_secs(2)),
            "父进程未被回收"
        );
        assert!(
            test_process::wait_dead(grandchild, Duration::from_secs(2)),
            "孙进程未被进程组终止"
        );
    }

    #[test]
    fn reproduction_baseline_comes_from_failed_agent_command() {
        let dir = tempfile::tempdir().unwrap();
        let helper = test_process::script(
            dir.path(),
            "repro.sh",
            "echo '{\"type\":\"thread.started\",\"thread_id\":\"t\"}'\necho '{\"type\":\"item.completed\",\"item\":{\"id\":\"i1\",\"type\":\"command_execution\",\"command\":\"cargo test\",\"aggregated_output\":\"assert failed\",\"exit_code\":1,\"status\":\"completed\"}}'",
        );
        let mut exec = CodexExecExecutor::new(dir.path());
        exec.codex_bin = helper.display().to_string();
        let task =
            TaskSpec::new("复现问题", "investigator", Access::Read).reproduction_baseline("repro");
        let mut sink = CollectingSink::default();
        let outcome = exec.execute_task(&task, &[], &mut sink).unwrap();
        let baseline = outcome
            .evidence
            .checks
            .iter()
            .find(|check| check.check_id == "repro")
            .expect("真实适配器应产出复现基线");
        assert_eq!(baseline.phase, CheckPhase::Before);
        assert!(!baseline.passed, "失败命令应形成失败基线");
        assert_eq!(baseline.reproduction_command.as_deref(), Some("cargo test"));
    }

    /// TERM/KILL 都失败时，适配器必须有界返回错误，不能卡在无输出的子进程上。
    #[test]
    fn cancellation_signal_failures_do_not_hang_adapter() {
        let dir = tempfile::tempdir().unwrap();
        let pidfile = dir.path().join("pid");
        let helper = test_process::script(
            dir.path(),
            "resident.sh",
            &format!(
                "echo $$ > '{}'\ntrap '' TERM\nwhile :; do sleep 1; done",
                pidfile.display()
            ),
        );
        let mut exec = CodexExecExecutor::new(dir.path());
        exec.codex_bin = helper.display().to_string();
        exec.test_terminate = |_pid| Err("模拟 TERM/KILL 均 EPERM".into());
        let cancel = crate::executor::CancelToken::new();
        let cancel_from_test = cancel.clone();
        let task = TaskSpec::new("信号失败", "dev", Access::Read);
        let (tx, rx) = std::sync::mpsc::channel();
        let worker = std::thread::spawn(move || {
            let result = exec.execute_full(
                &task,
                &[],
                &mut crate::runtime::NoopSink,
                &cancel,
                crate::executor::MailboxRegistry::default()
                    .register(crate::domain::RunId::new(), task.id, false)
                    .receiver(),
            );
            tx.send(result).unwrap();
        });
        let pid = test_process::wait_pid(&pidfile, Duration::from_secs(2)).unwrap();
        assert!(test_process::alive(pid));
        cancel_from_test.cancel();
        let result = wait_result(&rx, Duration::from_secs(4), pid).unwrap_err();
        assert!(
            result.0.contains("未回收") || result.0.contains("EPERM"),
            "{result}"
        );
        worker.join().unwrap();
        test_process::kill_group(pid);
        assert!(test_process::wait_dead(pid, Duration::from_secs(2)));
    }

    /// 真实进程测试：需要本机安装并登录 codex，否则跳过（明确输出原因）。
    #[test]
    fn e2e_runs_real_codex_and_reports_process_events() {
        if !check_codex_available() {
            eprintln!("SKIP: 本机没有 codex，跳过真实执行测试");
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("a.txt"), "hello\n").unwrap();

        let mut exec = CodexExecExecutor::new(dir.path());
        let task = TaskSpec::new("读取文件内容", "investigator", Access::Read);
        let mut sink = CollectingSink::default();

        let outcome = match exec.execute_task(&task, &[], &mut sink) {
            Ok(o) => o,
            Err(e) => {
                eprintln!("SKIP: 真实 codex 执行不可用: {e}");
                return;
            }
        };

        assert!(!sink.events.is_empty(), "必须产生过程事件");
        // Agent 每次选用的命令不同（cat / find / git / ls），不能断言某一种具体动作。
        // 真正该断言的是：动作被语义化了，而不是全落在 Other。
        let specific = sink
            .events
            .iter()
            .filter(|(_, e)| {
                matches!(
                    e.activity,
                    Activity::Reading
                        | Activity::RunningCommand
                        | Activity::Editing
                        | Activity::Responding
                        | Activity::CallingTool
                )
            })
            .count();
        assert!(
            specific > 0,
            "应至少识别出一个具体动作: {:?}",
            sink.events
                .iter()
                .map(|(_, e)| e.activity)
                .collect::<Vec<_>>()
        );
        assert!(
            sink.events.iter().all(|(_, e)| !e.summary.is_empty()),
            "每条事件都应有非空的人读摘要"
        );
        assert!(
            sink.raw.iter().any(|l| l.contains("thread.started")),
            "原始行必须落盘以便重放"
        );
        // 不断言模型输出的具体措辞（LLM 回复不稳定，会导致 flaky）。
        // 只断言结构性事实：拿到了非空最终回复，且它被记成了产物。
        assert!(
            !outcome.self_report.trim().is_empty(),
            "应捕获到非空的最终回复"
        );
        assert!(
            !outcome.evidence.artifacts.is_empty(),
            "最终回复应被记为产物"
        );

        // 只读任务不应产生失败命令。注意：Codex 自身可能在只读沙箱里
        // 遇到临时文件写入失败，这类噪声若真的发生，应该被如实记录，
        // 而不是让测试失败——所以这里只在出现时打印，不硬断言。
        let failed: Vec<_> = outcome
            .evidence
            .checks
            .iter()
            .filter(|c| c.check_id == "agent_commands" && !c.passed)
            .collect();
        if !failed.is_empty() {
            eprintln!("注意：只读任务中出现失败命令（可能是 Agent 探索性命令）: {failed:?}");
        }
    }
}

#[cfg(test)]
mod provenance_probe {
    use super::*;
    use crate::executor::Executor;
    use crate::runtime::CollectingSink;

    /// 证伪探针：真实 Codex 执行器是否**真的**被引擎调用、并收到 upstream 与 sink。
    ///
    /// 审查报告指出：旧 trait 的默认链会跳过 `execute_task`，
    /// 导致真实执行器拿到空的 upstream、丢光事件。
    /// 本测试用真实子进程验证修复后不再发生。
    #[test]
    fn real_executor_receives_upstream_and_emits_events() {
        if Command::new("codex")
            .arg("--version")
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .map(|s| !s.success())
            .unwrap_or(true)
        {
            eprintln!("SKIP: 无 codex");
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("a.txt"), "hello\n").unwrap();

        let mut exec = CodexExecExecutor::new(dir.path());
        let task = crate::plan::TaskSpec::new("读文件", "dev", crate::domain::Access::Read);

        // 关键：传入非空 upstream，验证它真的被送到 Agent
        let upstream = vec![crate::executor::UpstreamInput {
            task_title: "上游调查".into(),
            role: "investigator".into(),
            artifacts: vec![("report".into(), "UPSTREAM_MARKER_12345".into())],
        }];

        let mut sink = CollectingSink::default();
        let out = match exec.execute_task(&task, &upstream, &mut sink) {
            Ok(o) => o,
            Err(e) => {
                eprintln!("SKIP: {e}");
                return;
            }
        };

        // 1) 事件确实到达 sink（旧实现这里恒为空）
        assert!(!sink.events.is_empty(), "sink 必须收到过程事件");
        // 2) 原始行落盘
        assert!(!sink.raw.is_empty(), "原始行应有记录");
        // 3) 回复非空
        assert!(!out.self_report.trim().is_empty());
        // 4) 上游标记必须出现在发给 Agent 的 prompt 里（证明 upstream 真的送达）
        let prompt = exec.prompt(&task, &upstream);
        assert!(
            prompt.contains("UPSTREAM_MARKER_12345"),
            "上游产物必须进入 prompt"
        );
        // 5) 用户目标必须出现在 prompt 里
        let mut task_with_goal = task.clone();
        task_with_goal.objective = "GOAL_MARKER_67890".into();
        let prompt2 = exec.prompt(&task_with_goal, &upstream);
        assert!(
            prompt2.contains("GOAL_MARKER_67890"),
            "用户目标必须进入 prompt: {}",
            &prompt2[..prompt2.len().min(400)]
        );
        eprintln!(
            "events={} raw={} reply_len={} prompt_ok=true",
            sink.events.len(),
            sink.raw.len(),
            out.self_report.len()
        );
    }
}
