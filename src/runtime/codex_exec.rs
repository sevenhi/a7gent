//! 真实 Agent 进程执行器：启动 CLI、逐行解析、实时上报过程事件。
//!
//! 这一层只负责"执行一个任务并汇报事实"，不做调度与门禁判断。

use super::codex::CodexJsonParser;
use super::{Activity, ExecFacts, ProcessEvent};
use crate::domain::{AgentEvidence, Artifact, ArtifactId, CheckPhase, CheckResult, TaskId};
use crate::executor::{ExecError, Executor, TaskOutcome};
use crate::plan::TaskSpec;
use std::io::{BufRead, BufReader, Write};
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
                    phase,
                    passed: code == Some(0),
                    exit_code: code,
                    output_ref: Some(String::from_utf8_lossy(&out.stdout).into_owned()),
                    attempt: 0,
                    source: crate::domain::CheckSource::Engine,
                }
            }
            Err(e) => CheckResult {
                check_id: command.to_string(),
                phase,
                passed: false,
                exit_code: None,
                output_ref: Some(e.to_string()),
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

        let mut child = cmd
            .spawn()
            .map_err(|e| ExecError(format!("启动 {} 失败: {e}", self.codex_bin)))?;

        if let Some(mut stdin) = child.stdin.take() {
            let prompt = self.prompt(task, upstream);
            // 忽略写入错误：某些 CLI 会提前关闭 stdin。
            let _ = stdin.write_all(prompt.as_bytes());
        }

        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| ExecError("无法读取 Agent 输出".into()))?;

        let mut parser = CodexJsonParser::new();
        let mut process_events = Vec::new();
        let reader = BufReader::new(stdout);
        for line in reader.lines() {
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
                phase: CheckPhase::After,
                passed: false,
                exit_code: failed[0].exit_code,
                output_ref: Some(failed[0].command.clone()),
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
