//! 门禁求值：把"Agent 说完成了"和"有证据证明完成了"分开。

use crate::domain::{CheckPhase, ExecutionId, TaskEvidence, Verdict};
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
/// 求值门禁。
///
/// `current_execution` 标识本次执行：证据只在这一代内有效。
/// 返工/重试后 attempt 变化，旧代的产物、检查、评审、人工放行全部失效
/// （PLAN v3 §P0-1「证据按代隔离」）。
pub fn evaluate(
    gates: &[Gate],
    evidence: &TaskEvidence,
    current_execution: ExecutionId,
) -> Result<(), Vec<GateFailure>> {
    let mut failures = Vec::new();
    let current_attempt = current_execution.attempt;

    for gate in gates {
        let result = match gate {
            Gate::ArtifactRequired { kind } => evidence
                .artifacts
                .iter()
                .filter(|a| a.attempt == current_attempt)
                .find(|a| &a.kind == kind)
                .map(|_| ())
                .ok_or_else(|| GateFailure::new(format!("artifact:{kind}"), "缺少必需产物")),
            Gate::CommandCheck { check_id, trust } => {
                // 取最新一条：重试后旧记录不能掩盖本次失败。
                // `EngineOnly` 下 Agent 自报的检查不参与判定（P0-2）。
                match evidence.checks.iter().rev().find(|c| {
                    &c.check_id == check_id
                        && c.attempt == current_attempt
                        && (*trust == crate::plan::CheckTrust::Any
                            || c.source == crate::domain::CheckSource::Engine)
                }) {
                    None => {
                        let agent_only = evidence.checks.iter().any(|c| {
                            &c.check_id == check_id
                                && c.attempt == current_attempt
                                && c.source == crate::domain::CheckSource::Agent
                        });
                        let reason = if agent_only && *trust == crate::plan::CheckTrust::EngineOnly
                        {
                            "只有 Agent 报告的检查，需要引擎自己执行"
                        } else {
                            "没有该检查的记录"
                        };
                        Err(GateFailure::new(format!("check:{check_id}"), reason))
                    }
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
                let after_index = evidence.checks.iter().rposition(|c| {
                    &c.check_id == check_id
                        && c.phase == CheckPhase::After
                        && c.attempt == current_attempt
                });
                let after = after_index.map(|index| &evidence.checks[index]);
                let before = after_index.and_then(|index| {
                    evidence.checks[..index]
                        .iter()
                        .enumerate()
                        .filter(|(_, c)| {
                            &c.check_id == check_id
                                && c.phase == CheckPhase::Before
                                && c.attempt <= current_attempt
                        })
                        .max_by_key(|(index, c)| (c.attempt, *index))
                        .map(|(_, c)| c)
                });
                match (before, after) {
                    (None, _) => Err(GateFailure::new(
                        format!("reproduction:{check_id}"),
                        format!("需要 check_id={check_id}、attempt 不晚于 {current_attempt} 且位于当前 After 之前的 Before 失败记录"),
                    )),
                    (_, None) => Err(GateFailure::new(
                        format!("reproduction:{check_id}"),
                        format!("需要 check_id={check_id}、attempt={current_attempt} 的 After 复验记录"),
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
            Gate::AgentReview { reviewer_role } => match evidence.review_subject_execution {
                None => Err(GateFailure::new(
                    format!("review:{reviewer_role}"),
                    "缺少 review_of 或被审执行身份，无法证明评审独立",
                )),
                Some(subject) => evidence
                    .reviews
                    .iter()
                    .filter(|r| r.attempt == current_attempt)
                    .find(|r| {
                        &r.reviewer_role == reviewer_role
                            && r.verdict == Verdict::Pass
                            && r.execution.is_some_and(|execution| execution != subject)
                    })
                    .map(|_| ())
                    .ok_or_else(|| {
                        GateFailure::new(
                            format!("review:{reviewer_role}"),
                            "没有该角色的独立通过评审",
                        )
                    }),
            },
            Gate::HumanApproval => {
                // 只认"当前这一次执行"的放行：返工后旧批准自动失效。
                if evidence.approved_for(current_attempt) {
                    Ok(())
                } else if evidence.human_approved.is_some() {
                    Err(GateFailure::new(
                        "human",
                        "已有放行记录但属于更早的执行，需要重新确认",
                    ))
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
    use crate::domain::{Artifact, ArtifactId, CheckResult, HumanApproval, Review, RunId, TaskId};

    fn execution(attempt: u32) -> ExecutionId {
        ExecutionId {
            run_id: RunId::new(),
            task_id: TaskId::new(),
            generation: 0,
            attempt,
        }
    }

    fn review_evidence(reviewer: ExecutionId) -> TaskEvidence {
        let mut evidence = TaskEvidence {
            review_subject_execution: Some(execution(0)),
            ..Default::default()
        };
        evidence.reviews.push(Review {
            reviewer_role: "reviewer".into(),
            verdict: Verdict::Pass,
            summary: "ok".into(),
            attempt: 0,
            execution: Some(reviewer),
        });
        evidence
    }

    fn artifact(kind: &str) -> Artifact {
        Artifact {
            id: ArtifactId::new(),
            task_id: TaskId::new(),
            kind: kind.into(),
            reference: "ref://x".into(),
            attempt: 0,
        }
    }

    fn check_at(id: &str, phase: CheckPhase, passed: bool, attempt: u32) -> CheckResult {
        CheckResult {
            check_id: id.into(),
            phase,
            passed,
            exit_code: Some(if passed { 0 } else { 1 }),
            output_ref: None,
            attempt,
            source: crate::domain::CheckSource::Engine,
        }
    }

    /// 默认代次 0 的便捷构造。
    fn check(id: &str, phase: CheckPhase, passed: bool) -> CheckResult {
        check_at(id, phase, passed, 0)
    }

    #[test]
    fn no_gates_always_passes() {
        assert!(evaluate(&[], &TaskEvidence::default(), execution(0)).is_ok());
    }

    #[test]
    fn missing_artifact_blocks() {
        let gates = vec![Gate::ArtifactRequired {
            kind: "diff".into(),
        }];
        let err = evaluate(&gates, &TaskEvidence::default(), execution(0)).unwrap_err();
        assert_eq!(err[0].gate, "artifact:diff");
    }

    #[test]
    fn artifact_present_passes() {
        let gates = vec![Gate::ArtifactRequired {
            kind: "diff".into(),
        }];
        let mut e = TaskEvidence {
            review_subject_execution: Some(execution(0)),
            ..Default::default()
        };
        e.artifacts.push(artifact("diff"));
        assert!(evaluate(&gates, &e, execution(0)).is_ok());
    }

    #[test]
    fn failed_command_check_blocks() {
        let gates = vec![Gate::CommandCheck {
            check_id: "test".into(),
            trust: crate::plan::CheckTrust::EngineOnly,
        }];
        let mut e = TaskEvidence::default();
        e.checks.push(check("test", CheckPhase::After, false));
        assert!(evaluate(&gates, &e, execution(0)).is_err());
    }

    #[test]
    fn reproduction_requires_before_failure() {
        let gates = vec![Gate::ReproductionChanged {
            check_id: "scroll".into(),
        }];
        let mut e = TaskEvidence::default();
        // before 通过 → 说明根本没有复现出缺陷。
        // before 来自更早的执行代（复现任务），after 来自当前代（复验任务）。
        e.checks
            .push(check_at("scroll", CheckPhase::Before, true, 1));
        e.checks
            .push(check_at("scroll", CheckPhase::After, true, 2));
        let err = evaluate(&gates, &e, execution(2)).unwrap_err();
        assert!(err[0].reason.contains("没有可复现的缺陷"), "{:?}", err);
    }

    #[test]
    fn reproduction_passes_when_before_fails_and_after_passes() {
        let gates = vec![Gate::ReproductionChanged {
            check_id: "scroll".into(),
        }];
        let mut e = TaskEvidence::default();
        // 跨代：复现任务（代 1）失败，复验任务（代 2）通过。
        e.checks
            .push(check_at("scroll", CheckPhase::Before, false, 1));
        e.checks
            .push(check_at("scroll", CheckPhase::After, true, 2));
        assert!(evaluate(&gates, &e, execution(2)).is_ok());
    }

    #[test]
    fn reproduction_ignores_unrelated_check_before() {
        let gates = vec![Gate::ReproductionChanged {
            check_id: "scroll".into(),
        }];
        let mut e = TaskEvidence::default();
        e.checks
            .push(check_at("other", CheckPhase::Before, false, 1));
        e.checks
            .push(check_at("scroll", CheckPhase::After, true, 2));

        let err = evaluate(&gates, &e, execution(2)).unwrap_err();

        assert!(err[0].reason.contains("Before"), "{err:?}");
    }

    #[test]
    fn reproduction_pairs_with_closest_before_preceding_after() {
        let gates = vec![Gate::ReproductionChanged {
            check_id: "scroll".into(),
        }];
        let mut e = TaskEvidence::default();
        e.checks
            .push(check_at("scroll", CheckPhase::Before, false, 1));
        e.checks
            .push(check_at("scroll", CheckPhase::Before, true, 2));
        e.checks
            .push(check_at("scroll", CheckPhase::After, true, 2));

        let err = evaluate(&gates, &e, execution(2)).unwrap_err();

        assert!(err[0].reason.contains("没有可复现的缺陷"), "{err:?}");
    }

    #[test]
    fn reproduction_rejects_before_recorded_after_current_after() {
        let gates = vec![Gate::ReproductionChanged {
            check_id: "scroll".into(),
        }];
        let mut e = TaskEvidence::default();
        e.checks
            .push(check_at("scroll", CheckPhase::After, true, 2));
        e.checks
            .push(check_at("scroll", CheckPhase::Before, false, 2));

        let err = evaluate(&gates, &e, execution(2)).unwrap_err();

        assert!(err[0].reason.contains("位于当前 After 之前"), "{err:?}");
    }

    /// 证据必须按代隔离：旧代的产物不能顶替当前代。
    #[test]
    fn evidence_from_older_attempt_does_not_satisfy_gate() {
        let gates = vec![Gate::ArtifactRequired {
            kind: "diff".into(),
        }];
        let mut e = TaskEvidence::default();
        let mut old = artifact("diff");
        old.attempt = 1;
        e.artifacts.push(old);
        // 当前是第 2 代：旧代产物不算
        assert!(evaluate(&gates, &e, execution(2)).is_err());
        // 第 1 代时它算
        assert!(evaluate(&gates, &e, execution(1)).is_ok());
    }

    #[test]
    fn review_gate_requires_matching_role() {
        let gates = vec![Gate::AgentReview {
            reviewer_role: "reviewer".into(),
        }];
        let mut e = review_evidence(execution(0));
        e.reviews.clear();
        e.reviews.push(Review {
            reviewer_role: "someone-else".into(),
            verdict: Verdict::Pass,
            summary: "ok".into(),
            attempt: 0,
            execution: Some(execution(1)),
        });
        assert!(evaluate(&gates, &e, execution(0)).is_err());

        e.reviews.push(Review {
            reviewer_role: "reviewer".into(),
            verdict: Verdict::Pass,
            summary: "ok".into(),
            attempt: 0,
            execution: Some(execution(1)),
        });
        assert!(evaluate(&gates, &e, execution(0)).is_ok());
    }

    #[test]
    fn review_from_same_execution_is_rejected() {
        let gates = vec![Gate::AgentReview {
            reviewer_role: "reviewer".into(),
        }];
        let subject = execution(0);
        let e = review_evidence(subject);
        let err = evaluate(&gates, &e, execution(1)).unwrap_err();
        assert_eq!(err[0].gate, "review:reviewer");
    }

    #[test]
    fn review_from_different_execution_passes() {
        let gates = vec![Gate::AgentReview {
            reviewer_role: "reviewer".into(),
        }];
        let e = review_evidence(execution(1));
        assert!(evaluate(&gates, &e, execution(0)).is_ok());
    }

    #[test]
    fn review_without_subject_execution_is_rejected() {
        let gates = vec![Gate::AgentReview {
            reviewer_role: "reviewer".into(),
        }];
        let mut e = review_evidence(execution(1));
        e.review_subject_execution = None;
        let err = evaluate(&gates, &e, execution(0)).unwrap_err();
        assert!(err[0].reason.contains("review_of"), "{err:?}");
    }

    #[test]
    fn legacy_review_without_execution_is_rejected() {
        let review: Review = serde_json::from_str(
            r#"{"reviewer_role":"reviewer","verdict":"pass","summary":"legacy","attempt":0}"#,
        )
        .unwrap();
        assert_eq!(review.execution, None);
        let gates = vec![Gate::AgentReview {
            reviewer_role: "reviewer".into(),
        }];
        let mut e = TaskEvidence {
            review_subject_execution: Some(execution(0)),
            ..Default::default()
        };
        e.reviews.push(review);
        assert!(evaluate(&gates, &e, execution(0)).is_err());
    }

    #[test]
    fn human_approval_is_never_implicit() {
        let gates = vec![Gate::HumanApproval];
        assert!(evaluate(&gates, &TaskEvidence::default(), execution(0)).is_err());
        let e = TaskEvidence {
            human_approved: Some(HumanApproval {
                attempt: 0,
                approved_at_millis: 0,
                approved_by: "test".into(),
                reason: None,
            }),
            ..Default::default()
        };
        assert!(evaluate(&gates, &e, execution(0)).is_ok());
    }

    #[test]
    fn all_failures_reported_together() {
        let gates = vec![
            Gate::ArtifactRequired {
                kind: "diff".into(),
            },
            Gate::CommandCheck {
                check_id: "test".into(),
                trust: crate::plan::CheckTrust::EngineOnly,
            },
        ];
        let err = evaluate(&gates, &TaskEvidence::default(), execution(0)).unwrap_err();
        assert_eq!(err.len(), 2);
    }
}
