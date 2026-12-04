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

/// 上游产物注入下游 prompt 时的预算。超出必须显式标注，不允许静默丢弃。
#[derive(Debug, Clone, Copy)]
pub struct ContextBudget {
    /// 单次执行注入上游内容的总字符上限。
    pub total_chars: usize,
    /// 单个产物的字符上限。
    pub per_artifact_chars: usize,
}

impl Default for ContextBudget {
    fn default() -> Self {
        Self {
            total_chars: 12_000,
            per_artifact_chars: 4_000,
        }
    }
}

/// 按预算渲染上游上下文，返回 (渲染文本, 是否发生截断)。
pub fn render_upstream(upstream: &[UpstreamInput], budget: ContextBudget) -> (String, bool) {
    let mut out = String::new();
    let mut truncated = false;
    let mut remaining = budget.total_chars;

    for item in upstream {
        out.push_str(&format!(
            "\n## 来自「{}」（{}）\n",
            item.task_title, item.role
        ));
        for (kind, content) in &item.artifacts {
            let original_len = content.chars().count();
            let take = budget.per_artifact_chars.min(original_len).min(remaining);
            out.push_str(&format!("\n### {kind}\n"));
            if take == 0 {
                // 总预算耗尽：明确写出，不要假装没有这个产物。
                out.push_str(&format!("[已省略：预算耗尽，原文 {original_len} 字符]\n"));
                truncated = true;
                continue;
            }
            let body: String = content.chars().take(take).collect();
            out.push_str(&body);
            out.push('\n');
            remaining -= take;
            if take < original_len {
                out.push_str(&format!(
                    "\n…[已截断：原文 {original_len} 字符，此处显示 {take} 字符]\n"
                ));
                truncated = true;
            }
        }
    }
    (out, truncated)
}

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
}

/// 并行执行需要的工厂：每个任务一个独立执行器（`&mut` 不能跨线程共享）。
pub trait ExecutorFactory {
    fn create(&self) -> Box<dyn Executor + Send>;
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
    fn execute(&mut self, _task: &TaskSpec) -> Result<TaskOutcome, ExecError> {
        if !self.delay.is_zero() {
            std::thread::sleep(self.delay);
        }
        Ok(self.outcome.clone())
    }
}

impl ExecutorFactory for ScriptedFactory {
    fn create(&self) -> Box<dyn Executor + Send> {
        Box::new(DelayedExecutor {
            outcome: self.outcome.clone(),
            delay: self.delay_per_task,
        })
    }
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
        sink: &mut dyn crate::runtime::ProcessSink,
    ) -> Result<TaskOutcome, ExecError> {
        self.execute_with_cancel(task, upstream, sink, &CancelToken::new())
    }

    /// 可取消的执行。默认实现忽略取消信号，退化为 [`Self::execute_task`]。
    ///
    /// 支持取消的执行器应在安全点检查 `cancel.is_cancelled()`，
    /// 并在被要求停止时尽快返回。
    fn execute_with_cancel(
        &mut self,
        task: &TaskSpec,
        upstream: &[UpstreamInput],
        _sink: &mut dyn crate::runtime::ProcessSink,
        _cancel: &CancelToken,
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
            // 由引擎在提交时按当前执行代统一赋值。
            attempt: 0,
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
            attempt: 0,
            // 脚本化执行器模拟的是"Agent 报告"，真实引擎执行请用 `check_by_engine`。
            source: crate::domain::CheckSource::Agent,
        });
        self
    }

    /// 标记为"引擎自己跑出来的"检查（可信来源）。
    pub fn check_by_engine(mut self, check_id: &str, passed: bool, exit_code: Option<i32>) -> Self {
        self.evidence.checks.push(CheckResult {
            check_id: check_id.to_string(),
            phase: CheckPhase::After,
            passed,
            exit_code,
            output_ref: None,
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

#[cfg(test)]
mod budget_tests {
    use super::*;

    fn up(title: &str, kind: &str, content: &str) -> UpstreamInput {
        UpstreamInput {
            task_title: title.into(),
            role: "dev".into(),
            artifacts: vec![(kind.into(), content.into())],
        }
    }

    /// D3-1：超长产物被截断，且带明确标记与原始长度。
    #[test]
    fn long_artifact_is_truncated_with_marker() {
        let long = "x".repeat(10_000);
        let (text, truncated) = render_upstream(
            &[up("a", "report", &long)],
            ContextBudget {
                total_chars: 5_000,
                per_artifact_chars: 1_000,
            },
        );
        assert!(truncated);
        assert!(text.contains("已截断"), "应有截断标记: {text}");
        assert!(text.contains("10000"), "应写出原始长度: {text}");
        assert!(
            text.chars().count() < 2_000,
            "实际长度 {}",
            text.chars().count()
        );
    }

    /// D3-2：多个上游任务时总注入量不超过 total_chars（加少量标记开销）。
    #[test]
    fn total_budget_is_respected_across_artifacts() {
        let chunk = "y".repeat(9_000);
        let upstream = vec![
            up("a", "report", &chunk),
            up("b", "report", &chunk),
            up("c", "report", &chunk),
        ];
        let budget = ContextBudget {
            total_chars: 3_000,
            per_artifact_chars: 2_000,
        };
        let (text, truncated) = render_upstream(&upstream, budget);
        assert!(truncated);
        let body_chars = text.chars().filter(|c| *c == 'y').count();
        assert!(
            body_chars <= budget.total_chars,
            "注入正文 {body_chars} 超过预算 {}",
            budget.total_chars
        );
        // 被挤掉的产物必须明确写出，而不是静默消失
        assert!(text.contains("预算耗尽") || text.contains("已截断"));
    }

    /// D3-3：短产物不截断、不加标记。
    #[test]
    fn short_artifact_is_untouched() {
        let (text, truncated) =
            render_upstream(&[up("a", "report", "short body")], ContextBudget::default());
        assert!(!truncated);
        assert!(text.contains("short body"));
        assert!(!text.contains("已截断"));
    }

    /// D3-4：无上游时不产生任何内容。
    #[test]
    fn empty_upstream_renders_nothing() {
        let (text, truncated) = render_upstream(&[], ContextBudget::default());
        assert!(text.is_empty());
        assert!(!truncated);
    }
}
