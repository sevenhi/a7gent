//! Claude Code 进程执行器。
//!
//! 与 Codex 执行器的结构对齐，差异只在命令行参数与解析器。
//! 这本身是对 `ProcessEvent` 抽象的验证：换一种 Agent 不需要改引擎。

use super::claude::ClaudeStreamParser;
use super::codex_exec::{ProcessSink, Sandbox};
use super::{Activity, ExecFacts, ProcessEvent};
use crate::domain::{Artifact, ArtifactId, CheckPhase, CheckResult, TaskId};
use crate::executor::{ContextBudget, ExecError, Executor, TaskOutcome, UpstreamInput};
use crate::plan::TaskSpec;
use std::io::{BufReader, Write};
use std::path::PathBuf;
use std::process::{Command, Stdio};

pub struct ClaudeExecExecutor {
    pub cwd: PathBuf,
    pub sandbox: Sandbox,
    pub claude_bin: String,
    pub budget: ContextBudget,
    /// 额外的验证命令：任务标题 → 命令。
    pub checks: Vec<(String, String)>,
    #[cfg(test)]
    test_terminate: fn(u32) -> Result<(), String>,
}

impl ClaudeExecExecutor {
    pub fn new(cwd: impl Into<PathBuf>) -> Self {
        Self {
            cwd: cwd.into(),
            sandbox: Sandbox::ReadOnly,
            claude_bin: "claude".to_string(),
            budget: ContextBudget::default(),
            checks: Vec::new(),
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

    fn prompt(&self, task: &TaskSpec, upstream: &[UpstreamInput]) -> String {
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
                p.push_str("\n（注：上游内容已部分截断，需要细节时请自行读取文件。）\n");
            }
            p.push_str("\n---\n\n");
        }
        p.push_str(&format!("任务：{}\n角色：{}\n", task.title, task.role));
        p.push_str(match task.access {
            crate::domain::Access::Read => "权限：只读。只允许读取与检查，禁止修改任何文件。\n",
            crate::domain::Access::Write => "权限：可写。允许修改项目文件。\n",
        });
        if !task.gates.is_empty() {
            p.push_str("交付要求：\n");
            for gate in &task.gates {
                match gate {
                    crate::plan::Gate::ArtifactRequired { kind } => {
                        p.push_str(&format!("- 产出 {kind}\n"))
                    }
                    crate::plan::Gate::CommandCheck { check_id, .. } => {
                        p.push_str(&format!("- 确保检查 {check_id} 通过\n"))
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

    fn run_check(&self, command: &str) -> CheckResult {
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
                    phase: CheckPhase::After,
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
                phase: CheckPhase::After,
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

impl Executor for ClaudeExecExecutor {
    fn execute_task(
        &mut self,
        task: &TaskSpec,
        upstream: &[UpstreamInput],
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
        upstream: &[UpstreamInput],
        sink: &mut dyn ProcessSink,
        cancel: &crate::executor::CancelToken,
        _mailbox: &crate::executor::MailboxReceiver,
    ) -> Result<TaskOutcome, ExecError> {
        self.execute_task_inner(task, upstream, sink, Some(cancel))
    }
}

impl ClaudeExecExecutor {
    fn execute_task_inner(
        &mut self,
        task: &TaskSpec,
        upstream: &[UpstreamInput],
        sink: &mut dyn ProcessSink,
        cancel: Option<&crate::executor::CancelToken>,
    ) -> Result<TaskOutcome, ExecError> {
        if cancel.is_some_and(crate::executor::CancelToken::is_cancelled) {
            return Err(ExecError("Agent 执行已取消".into()));
        }
        let mut cmd = Command::new(&self.claude_bin);
        cmd.arg("-p")
            .arg("--output-format")
            .arg("stream-json")
            .arg("--verbose");
        // 只读任务用计划模式：不产生文件修改。
        if !task.access.is_write() {
            cmd.arg("--permission-mode").arg("plan");
        }
        cmd.current_dir(&self.cwd)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        crate::executor::process_group(&mut cmd);

        let mut child = cmd
            .spawn()
            .map_err(|e| ExecError(format!("启动 {} 失败: {e}", self.claude_bin)))?;
        let pid = child.id();
        let terminate = self.termination_fn();
        let mut cancellation = cancel
            .map(|token| crate::executor::ChildCancellation::watch_with(pid, token, terminate));

        if let Some(mut stdin) = child.stdin.take() {
            let _ = stdin.write_all(self.prompt(task, upstream).as_bytes());
        }

        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| ExecError("无法读取 Agent 输出".into()))?;

        let lines = crate::executor::spawn_line_reader(BufReader::new(stdout))
            .map_err(|e| ExecError(format!("启动输出读取线程失败: {e}")))?;
        let mut parser = ClaudeStreamParser::new();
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
                // 当前窗口无法回收：把 Child 交给后台线程阻塞 wait，等它真正退出后
                // reap，避免留下僵尸；执行线程不再无限等待。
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
                outcome.evidence.artifacts.push(Artifact {
                    id: ArtifactId::new(),
                    task_id: TaskId::default(),
                    kind: kind.clone(),
                    reference: msg.clone(),
                    attempt: 0,
                });
            }
        }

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

        let checks: Vec<String> = self
            .checks
            .iter()
            .filter(|(title, _)| title == &task.title)
            .map(|(_, c)| c.clone())
            .collect();
        for command in checks {
            let result = self.run_check(&command);
            sink.on_event(
                task.id,
                &ProcessEvent::new(
                    0,
                    Activity::RunningCommand,
                    format!(
                        "验证: {command} · {}",
                        if result.passed { "通过" } else { "失败" }
                    ),
                ),
            );
            outcome.evidence.checks.push(result);
        }

        if !status.success() {
            return Err(ExecError(format!("Agent 进程退出码 {:?}", status.code())));
        }
        Ok(outcome)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::Access;
    use crate::runtime::test_process;
    use crate::runtime::CollectingSink;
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

    fn claude_available() -> bool {
        Command::new("claude")
            .arg("--version")
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .map(|s| s.success())
            .unwrap_or(false)
    }

    #[test]
    fn readonly_prompt_forbids_writes() {
        let exec = ClaudeExecExecutor::new(".");
        let task = TaskSpec::new("看代码", "dev", Access::Read);
        let prompt = exec.prompt(&task, &[]);
        assert!(prompt.contains("只读"), "{prompt}");
    }

    #[test]
    fn upstream_is_injected_with_budget() {
        let exec = ClaudeExecExecutor::new(".");
        let task = TaskSpec::new("汇总", "writer", Access::Read);
        let upstream = vec![UpstreamInput {
            task_title: "调查".into(),
            role: "investigator".into(),
            artifacts: vec![("report".into(), "x".repeat(50_000))],
        }];
        let prompt = exec.prompt(&task, &upstream);
        assert!(prompt.contains("来自「调查」"));
        assert!(prompt.contains("已截断"), "超长上游应被截断");
        assert!(
            prompt.chars().count() < 30_000,
            "prompt 过长: {}",
            prompt.chars().count()
        );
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
        let mut exec = ClaudeExecExecutor::new(dir.path());
        exec.claude_bin = helper.display().to_string();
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
                "echo $$ > '{}'\necho '{{\"type\":\"system\",\"subtype\":\"init\"}}'\ntrap '' TERM\nwhile :; do sleep 1; done",
                pidfile.display()
            ),
        );
        let mut exec = ClaudeExecExecutor::new(dir.path());
        exec.claude_bin = helper.display().to_string();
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
        let mut exec = ClaudeExecExecutor::new(dir.path());
        exec.claude_bin = helper.display().to_string();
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
            "echo '{\"type\":\"assistant\",\"message\":{\"content\":[{\"type\":\"tool_use\",\"id\":\"b1\",\"name\":\"Bash\",\"input\":{\"command\":\"cargo test\"}}]}}'\necho '{\"type\":\"user\",\"message\":{\"content\":[{\"type\":\"tool_result\",\"tool_use_id\":\"b1\",\"is_error\":true,\"content\":\"assert failed\"}]}}'",
        );
        let mut exec = ClaudeExecExecutor::new(dir.path());
        exec.claude_bin = helper.display().to_string();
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
        let mut exec = ClaudeExecExecutor::new(dir.path());
        exec.claude_bin = helper.display().to_string();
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

    /// E4-3：真实 E2E。本机不可用则跳过并说明原因。
    #[test]
    fn e2e_runs_real_claude() {
        if !claude_available() {
            eprintln!("SKIP: 本机没有 claude，跳过真实执行测试");
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("b.txt"), "hello from claude probe\n").unwrap();

        let mut exec = ClaudeExecExecutor::new(dir.path());
        let task = TaskSpec::new("读取文件内容", "investigator", Access::Read);
        let mut sink = CollectingSink::default();

        let outcome = match exec.execute_task(&task, &[], &mut sink) {
            Ok(o) => o,
            Err(e) => {
                eprintln!("SKIP: 真实 claude 执行不可用: {e}");
                return;
            }
        };

        assert!(!sink.events.is_empty(), "必须产生过程事件");
        assert!(
            sink.events
                .iter()
                .any(|(_, e)| e.activity == Activity::Reading),
            "应识别出读取动作: {:?}",
            sink.events
                .iter()
                .map(|(_, e)| e.activity)
                .collect::<Vec<_>>()
        );
        assert!(
            outcome.self_report.contains("hello from claude probe"),
            "回复应包含文件内容: {}",
            outcome.self_report
        );
    }
}
