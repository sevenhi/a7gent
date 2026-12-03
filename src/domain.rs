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

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RunState {
    Draft,
    Planning,
    AwaitingApproval,
    Ready,
    Running,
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
                | (Running, Paused)
                | (Running, Blocked)
                | (Running, Reviewing)
                | (Running, Failed)
                | (Running, Cancelled)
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
    pub phase: CheckPhase,
    pub passed: bool,
    pub exit_code: Option<i32>,
    pub output_ref: Option<String>,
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
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Artifact {
    pub id: ArtifactId,
    pub task_id: TaskId,
    pub kind: String,
    /// 产物内容引用（路径或内容哈希）。v0.1 只保存引用，不内联大内容。
    pub reference: String,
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

/// 门禁求值使用的完整证据 = Agent 证据 + Core 记录的人工放行。
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
#[serde(default)]
pub struct TaskEvidence {
    pub artifacts: Vec<Artifact>,
    pub checks: Vec<CheckResult>,
    pub reviews: Vec<Review>,
    pub human_approved: bool,
}

impl TaskEvidence {
    /// 合并一次执行结果，**保留**已有人工放行状态。
    pub fn merge_agent(&mut self, agent: &AgentEvidence) {
        self.artifacts.extend(agent.artifacts.iter().cloned());
        self.checks.extend(agent.checks.iter().cloned());
        self.reviews.extend(agent.reviews.iter().cloned());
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
}
