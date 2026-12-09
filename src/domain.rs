//! 领域模型：标识、状态与状态迁移规则。
//!
//! 这里是"每份状态一个所有者"的落点：只有本模块定义的状态迁移才允许发生。

use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fmt;

macro_rules! uuid_id {
    ($name:ident, $prefix:literal) => {
        #[derive(
            Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize,
        )]
        pub struct $name(pub uuid::Uuid);

        impl $name {
            pub fn new() -> Self {
                Self(uuid::Uuid::new_v4())
            }
        }

        impl Default for $name {
            fn default() -> Self {
                Self::new()
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                write!(f, "{}{}", $prefix, self.0)
            }
        }

        impl std::str::FromStr for $name {
            type Err = uuid::Error;

            fn from_str(s: &str) -> Result<Self, Self::Err> {
                let raw = s.strip_prefix($prefix).unwrap_or(s);
                Ok(Self(uuid::Uuid::parse_str(raw)?))
            }
        }
    };
}

uuid_id!(RunId, "run-");
uuid_id!(TaskId, "task-");
uuid_id!(ArtifactId, "art-");
uuid_id!(EventId, "evt-");

/// 任务对工作区的访问能力。写入任务在同一个 Run 内串行。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Access {
    Read,
    Write,
}

impl Access {
    pub fn is_write(self) -> bool {
        matches!(self, Access::Write)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskState {
    Pending,
    Ready,
    Running,
    AwaitingInput,
    Succeeded,
    Failed,
    Skipped,
    Cancelled,
}

impl TaskState {
    pub fn is_terminal(self) -> bool {
        matches!(
            self,
            TaskState::Succeeded | TaskState::Failed | TaskState::Skipped | TaskState::Cancelled
        )
    }

    pub fn is_failure(self) -> bool {
        matches!(
            self,
            TaskState::Failed | TaskState::Skipped | TaskState::Cancelled
        )
    }

    /// 唯一的状态迁移白名单。非法迁移必须在这里被拒绝。
    pub fn can_transition_to(self, next: TaskState) -> bool {
        use TaskState::*;
        if self.is_terminal() {
            return false;
        }
        matches!(
            (self, next),
            (Pending, Ready)
                | (Pending, Skipped)
                | (Pending, Cancelled)
                | (Ready, Running)
                | (Ready, Skipped)
                | (Ready, Cancelled)
                | (Running, Succeeded)
                | (Running, Failed)
                | (Running, AwaitingInput)
                | (Running, Cancelled)
                | (AwaitingInput, Running)
                | (AwaitingInput, Succeeded)
                | (AwaitingInput, Failed)
                | (AwaitingInput, Cancelled)
        )
    }
}

/// 由任务状态收敛出 Run 状态。规则固定为：
/// 有等待人工输入 → Blocked；否则有未结束 → Running；
/// 否则有失败 → Failed；否则 Reviewing。
pub fn converge_run_state(states: impl IntoIterator<Item = TaskState>) -> RunState {
    let (any_failed, any_open, any_awaiting) = states.into_iter().fold(
        (false, false, false),
        |(any_failed, any_open, any_awaiting), state| {
            (
                any_failed || state.is_failure(),
                any_open || !state.is_terminal(),
                any_awaiting || state == TaskState::AwaitingInput,
            )
        },
    );
    if any_awaiting {
        RunState::Blocked
    } else if any_open {
        RunState::Running
    } else if any_failed {
        RunState::Failed
    } else {
        RunState::Reviewing
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RunState {
    Draft,
    Planning,
    AwaitingApproval,
    Ready,
    Running,
    Pausing,
    Paused,
    Blocked,
    Reviewing,
    Accepted,
    Cancelled,
    Failed,
}

impl RunState {
    pub fn is_terminal(self) -> bool {
        matches!(
            self,
            RunState::Accepted | RunState::Cancelled | RunState::Failed
        )
    }

    pub fn can_transition_to(self, next: RunState) -> bool {
        use RunState::*;
        if self.is_terminal() {
            return false;
        }
        matches!(
            (self, next),
            (Draft, Planning)
                | (Draft, Cancelled)
                | (Draft, Failed)
                | (Planning, AwaitingApproval)
                | (Planning, Cancelled)
                | (Planning, Failed)
                | (AwaitingApproval, Ready)
                | (AwaitingApproval, Cancelled)
                | (AwaitingApproval, Failed)
                | (Ready, Running)
                | (Ready, Cancelled)
                | (Ready, Failed)
                | (Running, Pausing)
                | (Running, Blocked)
                | (Running, Reviewing)
                | (Running, Failed)
                | (Running, Cancelled)
                | (Pausing, Paused)
                | (Pausing, Running)
                | (Pausing, Cancelled)
                | (Pausing, Failed)
                | (Paused, Running)
                | (Paused, Cancelled)
                | (Paused, Failed)
                | (Blocked, Running)
                | (Blocked, Failed)
                | (Blocked, Cancelled)
                | (Reviewing, Accepted)
                | (Reviewing, Running)
                | (Reviewing, Failed)
                | (Reviewing, Cancelled)
        )
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CheckPhase {
    Before,
    After,
}

/// 任务运行期间产生的结构化证据。只有这些能支撑门禁。
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct CheckResult {
    pub check_id: String,
    /// 产出该检查的任务。复现基线跨任务引用时用于精确匹配来源。
    #[serde(default)]
    pub task_id: Option<TaskId>,
    pub phase: CheckPhase,
    pub passed: bool,
    pub exit_code: Option<i32>,
    pub output_ref: Option<String>,
    /// 复现任务实际执行的失败命令；由 Core 保留到复验链接。
    #[serde(default)]
    pub reproduction_command: Option<String>,
    /// 归属：哪一次执行产生的。
    #[serde(default)]
    pub attempt: u32,
    /// 来源：Agent 报告的还是引擎自己跑的。
    ///
    /// `EngineOnly` 门禁只认 `Engine`。这是"Agent 自报不算证据"的结构化保证。
    #[serde(default)]
    pub source: CheckSource,
}

/// 检查的来源。
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CheckSource {
    /// Agent 在它的会话里报告的（不可信，仅作参考）。
    #[default]
    Agent,
    /// 引擎在宿主上直接执行的（可信）。
    Engine,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Verdict {
    Pass,
    Fail,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Review {
    pub reviewer_role: String,
    pub verdict: Verdict,
    pub summary: String,
    /// 归属：哪一次执行产出的评审。
    #[serde(default)]
    pub attempt: u32,
    /// 产出评审的执行身份，由 Core 在合并证据时覆盖。
    ///
    /// 老数据缺失此字段时为 `None`；无法证明评审独立，门禁保守拒绝。
    #[serde(default)]
    pub execution: Option<ExecutionId>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Artifact {
    pub id: ArtifactId,
    pub task_id: TaskId,
    pub kind: String,
    /// 产物内容引用（路径或内容哈希）。v0.1 只保存引用，不内联大内容。
    pub reference: String,
    /// 产出它的执行代。门禁只读当前的代（PLAN v3 §P0-1）。
    #[serde(default)]
    pub attempt: u32,
}

/// 执行器能提交的证据。**不含** `human_approved`：
/// 人工放行只能由 Core 记录，Agent 无法伪造。
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
#[serde(default)]
pub struct AgentEvidence {
    pub artifacts: Vec<Artifact>,
    pub checks: Vec<CheckResult>,
    pub reviews: Vec<Review>,
}

/// 一次执行的唯一令牌。**派发时**分配。
///
/// 栅栏比对 `(run_id, task_id, generation, attempt)` 全匹配才允许提交；
/// 成功与失败一视同仁，没有豁免（PLAN v3 §P0-1）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecutionId {
    pub run_id: RunId,
    pub task_id: TaskId,
    /// Run 的代际：接管 / 重做时递增。
    pub generation: u64,
    /// 该任务的第几次执行：派发时 +1。
    pub attempt: u32,
}

/// 任务的运行时状态快照（栅栏读取用）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TaskRuntime {
    pub state: TaskState,
    pub attempt: u32,
    pub generation: u64,
}

/// 提交结果。被拒绝不是错误，是可观测的正常分支。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CommitOutcome {
    Committed,
    Rejected { reason: String },
}

impl CommitOutcome {
    pub fn is_committed(&self) -> bool {
        matches!(self, CommitOutcome::Committed)
    }
}

/// 复验显式引用的修复前检查；attempt 保留复现任务原始代际。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReproductionLink {
    pub task_id: TaskId,
    pub attempt: u32,
    pub check_id: String,
    /// Before 对应的实际失败命令；复验只能重跑它。
    #[serde(default)]
    pub command: String,
}

/// 门禁求值使用的完整证据 = Agent 证据 + Core 记录的人工放行。
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
#[serde(default)]
pub struct TaskEvidence {
    pub artifacts: Vec<Artifact>,
    pub checks: Vec<CheckResult>,
    pub reviews: Vec<Review>,
    pub reproduction_links: Vec<ReproductionLink>,
    /// 被审任务的执行身份，由 Core 在派发审查任务时冻结。
    /// 缺失时无法证明独立，评审门禁保守拒绝。
    pub review_subject_execution: Option<ExecutionId>,
    /// 人工放行记录。`None` 表示尚未放行。
    /// 带 attempt 使其只对"被批准的那次执行"有效——返工后自动失效。
    #[serde(default)]
    pub human_approved: Option<HumanApproval>,
}

/// 人工放行的记录。相比裸 `bool`，它能回答"批准的是哪一次"。
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct HumanApproval {
    /// 批准的是哪一次执行的产出。
    pub attempt: u32,
    pub approved_at_millis: i64,
    /// 来源：cli / ui / api。
    pub approved_by: String,
    pub reason: Option<String>,
}

impl TaskEvidence {
    /// 当前代是否已被人工放行。
    pub fn approved_for(&self, attempt: u32) -> bool {
        self.human_approved
            .as_ref()
            .is_some_and(|a| a.attempt == attempt)
    }
}

impl TaskEvidence {
    /// 合并一次执行结果，**保留**已有人工放行状态。
    pub fn merge_agent(&mut self, agent: &AgentEvidence) {
        self.artifacts.extend(agent.artifacts.iter().cloned());
        self.checks
            .extend(agent.checks.iter().cloned().map(|mut check| {
                check.source = CheckSource::Agent;
                check
            }));
        self.reviews.extend(agent.reviews.iter().cloned());
    }

    /// 按执行代合并 Agent 证据：所有条目打上本次 attempt。
    pub fn merge_agent_at(&mut self, agent: &AgentEvidence, execution: ExecutionId) {
        self.merge_agent_at_with_source(agent, execution, CheckSource::Agent);
    }

    /// 按指定来源合并（引擎自己跑的证据用 `Engine`）。
    pub fn merge_agent_at_with_source(
        &mut self,
        agent: &AgentEvidence,
        execution: ExecutionId,
        source: CheckSource,
    ) {
        for a in &agent.artifacts {
            let mut a = a.clone();
            a.attempt = execution.attempt;
            self.artifacts.push(a);
        }
        for c in &agent.checks {
            let mut c = c.clone();
            c.task_id = Some(execution.task_id);
            c.attempt = execution.attempt;
            // 安全规则：`Engine` 来源**只能由引擎自己声明**。
            // - 若调用方声明本次是 Engine（source=Engine），保留证据里的 Engine，其余降级为 Agent
            // - 若调用方声明本次是 Agent，一律强制为 Agent（防止 Agent 伪造 Engine 来源）
            c.source = if source == CheckSource::Engine && c.source == CheckSource::Engine {
                CheckSource::Engine
            } else {
                CheckSource::Agent
            };
            self.checks.push(c);
        }
        for r in &agent.reviews {
            let mut r = r.clone();
            r.attempt = execution.attempt;
            // 身份只能来自 Core 的执行上下文，不能信 Agent 自填。
            r.execution = Some(execution);
            self.reviews.push(r);
        }
    }

    /// 仅复制 Core 已验证来源的复现基线，避免把整份上游证据重标为当前代。
    pub fn merge_reproduction_link(&mut self, link: &ReproductionLink, check: &CheckResult) {
        let same_link = |candidate: &ReproductionLink| {
            candidate.task_id == link.task_id
                && candidate.attempt == link.attempt
                && candidate.check_id == link.check_id
        };
        let same_check = |candidate: &CheckResult| {
            candidate.task_id == check.task_id
                && candidate.attempt == check.attempt
                && candidate.check_id == check.check_id
                && candidate.phase == check.phase
                && candidate.output_ref == check.output_ref
        };
        if !self.reproduction_links.iter().any(same_link) {
            self.reproduction_links.push(link.clone());
        }
        if !self.checks.iter().any(same_check) {
            self.checks.push(check.clone());
        }
    }

    /// 引擎执行结果保留 `Engine` 来源；只有外部 Agent 输入需要强制降级。
    pub(crate) fn merge_engine_at(&mut self, engine: &AgentEvidence, execution: ExecutionId) {
        self.merge_agent_at_with_source(engine, execution, CheckSource::Engine);
    }

    pub fn agent_view(&self) -> AgentEvidence {
        AgentEvidence {
            artifacts: self.artifacts.clone(),
            checks: self.checks.clone(),
            reviews: self.reviews.clone(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Transition {
    pub task_id: Option<TaskId>,
    pub from: Option<String>,
    pub to: String,
    pub reason: String,
}

pub type TaskStates = HashMap<TaskId, TaskState>;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn awaiting_input_can_be_approved_into_success() {
        assert!(TaskState::AwaitingInput.can_transition_to(TaskState::Succeeded));
    }

    #[test]
    fn terminal_task_state_is_frozen() {
        assert!(!TaskState::Succeeded.can_transition_to(TaskState::Running));
        assert!(!TaskState::Failed.can_transition_to(TaskState::Running));
    }

    #[test]
    fn running_cannot_jump_back_to_pending() {
        assert!(!TaskState::Running.can_transition_to(TaskState::Pending));
    }

    #[test]
    fn happy_path_transitions_allowed() {
        assert!(TaskState::Pending.can_transition_to(TaskState::Ready));
        assert!(TaskState::Ready.can_transition_to(TaskState::Running));
        assert!(TaskState::Running.can_transition_to(TaskState::Succeeded));
    }

    #[test]
    fn run_cannot_skip_approval() {
        assert!(!RunState::Planning.can_transition_to(RunState::Running));
    }

    #[test]
    fn core_overwrites_agent_supplied_review_execution() {
        let actual = ExecutionId {
            run_id: RunId::new(),
            task_id: TaskId::new(),
            generation: 0,
            attempt: 1,
        };
        let forged = ExecutionId {
            task_id: TaskId::new(),
            ..actual
        };
        let mut evidence = TaskEvidence::default();
        evidence.merge_agent_at(
            &AgentEvidence {
                reviews: vec![Review {
                    reviewer_role: "reviewer".into(),
                    verdict: Verdict::Pass,
                    summary: "ok".into(),
                    attempt: 0,
                    execution: Some(forged),
                }],
                ..Default::default()
            },
            actual,
        );
        assert_eq!(evidence.reviews[0].execution, Some(actual));
    }

    #[test]
    fn agent_check_cannot_forge_engine_source() {
        let execution = ExecutionId {
            run_id: RunId::new(),
            task_id: TaskId::new(),
            generation: 0,
            attempt: 1,
        };
        let mut evidence = TaskEvidence::default();
        evidence.merge_agent_at(
            &AgentEvidence {
                checks: vec![CheckResult {
                    check_id: "script".into(),
                    task_id: None,
                    phase: CheckPhase::After,
                    passed: true,
                    exit_code: Some(0),
                    output_ref: None,
                    reproduction_command: None,
                    attempt: 0,
                    source: CheckSource::Engine,
                }],
                ..Default::default()
            },
            execution,
        );

        assert_eq!(evidence.checks[0].source, CheckSource::Agent);
        let gate = crate::plan::Gate::CommandCheck {
            check_id: "script".into(),
            trust: crate::plan::CheckTrust::EngineOnly,
        };
        assert!(crate::gate::evaluate(&[gate], &evidence, execution).is_err());
    }

    #[test]
    fn pausing_can_settle_or_be_cancelled_by_resume() {
        assert!(RunState::Running.can_transition_to(RunState::Pausing));
        assert!(RunState::Pausing.can_transition_to(RunState::Paused));
        assert!(RunState::Pausing.can_transition_to(RunState::Running));
        assert!(!RunState::Running.can_transition_to(RunState::Paused));
    }
}
