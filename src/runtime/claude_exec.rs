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
use std::io::{BufRead, BufReader, Write};
use std::path::PathBuf;
use std::process::{Command, Stdio};

pub struct ClaudeExecExecutor {
    pub cwd: PathBuf,
    pub sandbox: Sandbox,
    pub claude_bin: String,
    pub budget: ContextBudget,
    /// 额外的验证命令：任务标题 → 命令。
    pub checks: Vec<(String, String)>,
}

impl ClaudeExecExecutor {
    pub fn new(cwd: impl Into<PathBuf>) -> Self {
        Self {
            cwd: cwd.into(),
            sandbox: Sandbox::ReadOnly,
            claude_bin: "claude".to_string(),
            budget: ContextBudget::default(),
            checks: Vec::new(),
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
                "",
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
                    phase: CheckPhase::After,
                    passed: code == Some(0),
                    exit_code: code,
                    output_ref: Some(String::from_utf8_lossy(&out.stdout).into_owned()),
                    attempt: 0,
                    source: crate::domain::CheckSource::Engine,
                }
            }
            Err(e) => CheckResult {
                check_id: command.to_string(),
                phase: CheckPhase::After,
                passed: false,
                exit_code: None,
                output_ref: Some(e.to_string()),
                attempt: 0,
                source: crate::domain::CheckSource::Engine,
            },
        }
    }
}

impl Executor for ClaudeExecExecutor {
    fn execute(&mut self, task: &TaskSpec) -> Result<TaskOutcome, ExecError> {
        self.execute_task(task, &[], &mut super::NoopSink)
    }

    fn execute_task(
        &mut self,
        task: &TaskSpec,
        upstream: &[UpstreamInput],
        sink: &mut dyn ProcessSink,
    ) -> Result<TaskOutcome, ExecError> {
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

        let mut child = cmd
            .spawn()
            .map_err(|e| ExecError(format!("启动 {} 失败: {e}", self.claude_bin)))?;

        if let Some(mut stdin) = child.stdin.take() {
            let _ = stdin.write_all(self.prompt(task, upstream).as_bytes());
        }

        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| ExecError("无法读取 Agent 输出".into()))?;

        let mut parser = ClaudeStreamParser::new();
        let mut process_events = Vec::new();
        for line in BufReader::new(stdout).lines() {
            let line = match line {
                Ok(l) => l,
                Err(_) => break,
            };
            sink.on_raw_line(task.id, &line);
            if let Some(event) = parser.push_line(&line) {
                sink.on_event(task.id, &event);
                process_events.push(event);
            }
        }

        let status = child
            .wait()
            .map_err(|e| ExecError(format!("等待 Agent 退出失败: {e}")))?;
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
                phase: CheckPhase::After,
                passed: false,
                exit_code: failed[0].exit_code,
                output_ref: Some(failed[0].command.clone()),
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
    use crate::runtime::CollectingSink;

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
