//! 门禁求值：把"Agent 说完成了"和"有证据证明完成了"分开。

use crate::domain::{CheckPhase, TaskEvidence, Verdict};
use crate::plan::Gate;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GateFailure {
    pub gate: String,
    pub reason: String,
}

impl GateFailure {
    fn new(gate: impl Into<String>, reason: impl Into<String>) -> Self {
        Self {
            gate: gate.into(),
            reason: reason.into(),
        }
    }
}

impl std::fmt::Display for GateFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.gate, self.reason)
    }
}

/// 只有全部门禁通过才返回 Ok。
pub fn evaluate(gates: &[Gate], evidence: &TaskEvidence) -> Result<(), Vec<GateFailure>> {
    let mut failures = Vec::new();

    for gate in gates {
        let result = match gate {
            Gate::ArtifactRequired { kind } => evidence
                .artifacts
                .iter()
                .find(|a| &a.kind == kind)
                .map(|_| ())
                .ok_or_else(|| GateFailure::new(format!("artifact:{kind}"), "缺少必需产物")),
            Gate::CommandCheck { check_id } => {
                // 取最新一条：重试后旧记录不能掩盖本次失败。
                match evidence
                    .checks
                    .iter()
                    .rev()
                    .find(|c| &c.check_id == check_id)
                {
                    None => Err(GateFailure::new(
                        format!("check:{check_id}"),
                        "没有该检查的记录",
                    )),
                    Some(c) if !c.passed => {
                        Err(GateFailure::new(format!("check:{check_id}"), "检查未通过"))
                    }
                    // passed 标记必须和退出码一致，否则视为矛盾证据。
                    Some(c) if c.exit_code.is_some_and(|code| code != 0) => Err(GateFailure::new(
                        format!("check:{check_id}"),
                        format!("退出码非 0: {:?}", c.exit_code),
                    )),
                    Some(_) => Ok(()),
                }
            }
            Gate::ReproductionChanged { check_id } => {
                // 同样取最新一条，避免历史记录掩盖本次结果。
                let before = evidence
                    .checks
                    .iter()
                    .rev()
                    .find(|c| &c.check_id == check_id && c.phase == CheckPhase::Before);
                let after = evidence
                    .checks
                    .iter()
                    .rev()
                    .find(|c| &c.check_id == check_id && c.phase == CheckPhase::After);
                match (before, after) {
                    (None, _) => Err(GateFailure::new(
                        format!("reproduction:{check_id}"),
                        "缺少修复前的复现记录",
                    )),
                    (_, None) => Err(GateFailure::new(
                        format!("reproduction:{check_id}"),
                        "缺少修复后的复验记录",
                    )),
                    (Some(b), Some(_a)) if b.passed => Err(GateFailure::new(
                        format!("reproduction:{check_id}"),
                        "修复前本应失败，但检查已通过，没有可复现的缺陷",
                    )),
                    (Some(_), Some(a)) if a.passed => Ok(()),
                    (Some(_), Some(_)) => Err(GateFailure::new(
                        format!("reproduction:{check_id}"),
                        "修复后仍然失败",
                    )),
                }
            }
            Gate::AgentReview { reviewer_role } => evidence
                .reviews
                .iter()
                .find(|r| &r.reviewer_role == reviewer_role && r.verdict == Verdict::Pass)
                .map(|_| ())
                .ok_or_else(|| {
                    GateFailure::new(format!("review:{reviewer_role}"), "没有该角色的通过评审")
                }),
            Gate::HumanApproval => {
                if evidence.human_approved {
                    Ok(())
                } else {
                    Err(GateFailure::new("human", "等待用户确认"))
                }
            }
        };

        if let Err(f) = result {
            failures.push(f);
        }
    }

    if failures.is_empty() {
        Ok(())
    } else {
        Err(failures)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::{Artifact, ArtifactId, CheckResult, Review, TaskId};

    fn artifact(kind: &str) -> Artifact {
        Artifact {
            id: ArtifactId::new(),
            task_id: TaskId::new(),
            kind: kind.into(),
            reference: "ref://x".into(),
        }
    }

    fn check(id: &str, phase: CheckPhase, passed: bool) -> CheckResult {
        CheckResult {
            check_id: id.into(),
            phase,
            passed,
            exit_code: Some(if passed { 0 } else { 1 }),
            output_ref: None,
        }
    }

    #[test]
    fn no_gates_always_passes() {
        assert!(evaluate(&[], &TaskEvidence::default()).is_ok());
    }

    #[test]
    fn missing_artifact_blocks() {
        let gates = vec![Gate::ArtifactRequired {
            kind: "diff".into(),
        }];
        let err = evaluate(&gates, &TaskEvidence::default()).unwrap_err();
        assert_eq!(err[0].gate, "artifact:diff");
    }

    #[test]
    fn artifact_present_passes() {
        let gates = vec![Gate::ArtifactRequired {
            kind: "diff".into(),
        }];
        let mut e = TaskEvidence::default();
        e.artifacts.push(artifact("diff"));
        assert!(evaluate(&gates, &e).is_ok());
    }

    #[test]
    fn failed_command_check_blocks() {
        let gates = vec![Gate::CommandCheck {
            check_id: "test".into(),
        }];
        let mut e = TaskEvidence::default();
        e.checks.push(check("test", CheckPhase::After, false));
        assert!(evaluate(&gates, &e).is_err());
    }

    #[test]
    fn reproduction_requires_before_failure() {
        let gates = vec![Gate::ReproductionChanged {
            check_id: "scroll".into(),
        }];
        let mut e = TaskEvidence::default();
        // before 通过 → 说明根本没有复现出缺陷
        e.checks.push(check("scroll", CheckPhase::Before, true));
        e.checks.push(check("scroll", CheckPhase::After, true));
        let err = evaluate(&gates, &e).unwrap_err();
        assert!(err[0].reason.contains("没有可复现的缺陷"), "{:?}", err);
    }

    #[test]
    fn reproduction_passes_when_before_fails_and_after_passes() {
        let gates = vec![Gate::ReproductionChanged {
            check_id: "scroll".into(),
        }];
        let mut e = TaskEvidence::default();
        e.checks.push(check("scroll", CheckPhase::Before, false));
        e.checks.push(check("scroll", CheckPhase::After, true));
        assert!(evaluate(&gates, &e).is_ok());
    }

    #[test]
    fn review_gate_requires_matching_role() {
        let gates = vec![Gate::AgentReview {
            reviewer_role: "reviewer".into(),
        }];
        let mut e = TaskEvidence::default();
        e.reviews.push(Review {
            reviewer_role: "someone-else".into(),
            verdict: Verdict::Pass,
            summary: "ok".into(),
        });
        assert!(evaluate(&gates, &e).is_err());

        e.reviews.push(Review {
            reviewer_role: "reviewer".into(),
            verdict: Verdict::Pass,
            summary: "ok".into(),
        });
        assert!(evaluate(&gates, &e).is_ok());
    }

    #[test]
    fn human_approval_is_never_implicit() {
        let gates = vec![Gate::HumanApproval];
        assert!(evaluate(&gates, &TaskEvidence::default()).is_err());
        let e = TaskEvidence {
            human_approved: true,
            ..Default::default()
        };
        assert!(evaluate(&gates, &e).is_ok());
    }

    #[test]
    fn all_failures_reported_together() {
        let gates = vec![
            Gate::ArtifactRequired {
                kind: "diff".into(),
            },
            Gate::CommandCheck {
                check_id: "test".into(),
            },
        ];
        let err = evaluate(&gates, &TaskEvidence::default()).unwrap_err();
        assert_eq!(err.len(), 2);
    }
}
