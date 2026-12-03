//! 执行器抽象 + 确定性假执行器。
//!
//! 真实 Runtime（ACP / CLI）在后续里程碑实现；本阶段用假执行器证明
//! "调度 → 执行 → 证据 → 门禁 → 状态迁移" 这条链路是可运行的。

use crate::domain::{
    AgentEvidence, Artifact, ArtifactId, CheckPhase, CheckResult, Review, TaskId, Verdict,
};
use crate::plan::TaskSpec;
use std::collections::BTreeMap;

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

/// 上游任务的产出，作为下游任务的输入。
#[derive(Debug, Clone, Default, PartialEq)]
pub struct UpstreamInput {
    /// 上游任务标题。
    pub task_title: String,
    /// 上游任务的角色。
    pub role: String,
    /// 上游产物：种类 → 内容引用。
    pub artifacts: Vec<(String, String)>,
}

pub trait Executor {
    fn execute(&mut self, task: &TaskSpec) -> Result<TaskOutcome, ExecError>;

    /// 带上游上下文的执行。默认丢弃上下文，退化为 `execute`。
    fn execute_with_context(
        &mut self,
        task: &TaskSpec,
        _upstream: &[UpstreamInput],
    ) -> Result<TaskOutcome, ExecError> {
        self.execute(task)
    }

    /// 带过程事件上报的执行。默认实现退化为 `execute`，不产生事件。
    fn execute_with_sink(
        &mut self,
        task: &TaskSpec,
        _sink: &mut dyn crate::runtime::ProcessSink,
    ) -> Result<TaskOutcome, ExecError> {
        self.execute(task)
    }

    /// 同时带上游上下文和过程事件；这是引擎实际调用的入口。
    fn execute_task(
        &mut self,
        task: &TaskSpec,
        upstream: &[UpstreamInput],
        _sink: &mut dyn crate::runtime::ProcessSink,
    ) -> Result<TaskOutcome, ExecError> {
        self.execute_with_context(task, upstream)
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
    fn execute(&mut self, task: &TaskSpec) -> Result<TaskOutcome, ExecError> {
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
        });
        self
    }

    pub fn check(mut self, check_id: &str, phase: CheckPhase, passed: bool) -> Self {
        self.evidence.checks.push(CheckResult {
            check_id: check_id.to_string(),
            phase,
            passed,
            exit_code: Some(if passed { 0 } else { 1 }),
            output_ref: Some(format!("ref://check/{check_id}")),
        });
        self
    }

    pub fn review(mut self, role: &str, verdict: Verdict) -> Self {
        self.evidence.reviews.push(Review {
            reviewer_role: role.to_string(),
            verdict,
            summary: format!("{role} said {verdict:?}"),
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
        let out = exec.execute(&task).unwrap();
        assert_eq!(out.evidence.artifacts.len(), 1);
    }

    #[test]
    fn unknown_task_yields_empty_evidence() {
        let task = TaskSpec::new("mystery", "dev", Access::Read);
        let mut exec = ScriptedExecutor::new();
        assert_eq!(exec.execute(&task).unwrap(), TaskOutcome::default());
    }
}
