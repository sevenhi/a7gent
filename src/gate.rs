//! 门禁求值：把"Agent 说完成了"和"有证据证明完成了"分开。

use crate::domain::{CheckPhase, ExecutionId, TaskEvidence, TaskId, Verdict};
use crate::plan::Gate;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GateFailure {
    pub gate: String,
    pub reason: String,
}

/// 门禁查证用的受管产物视图（来自 `artifacts` 表）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TypedArtifact {
    pub task_id: TaskId,
    pub generation: u64,
    pub attempt: u32,
    pub kind: &'static str,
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
    evaluate_typed(gates, evidence, current_execution, &[], false)
}

/// 求值门禁（受管产物版本）。
///
/// M14' 后 `diff` 门禁只认 `artifacts` 表里的 `git_diff`，不再用
/// `tasks.evidence` JSON 里 Agent 可写的产物载荷。其它 artifact 门禁仍从
/// 结构化 evidence 读取。
pub fn evaluate_typed(
    gates: &[Gate],
    evidence: &TaskEvidence,
    current_execution: ExecutionId,
    typed_artifacts: &[TypedArtifact],
    allow_demo_diff: bool,
) -> Result<(), Vec<GateFailure>> {
    let mut failures = Vec::new();
    let current_attempt = current_execution.attempt;

    for gate in gates {
        let result = match gate {
            Gate::ArtifactRequired { kind } => {
                let present = if kind == "diff" {
                    let typed_diff = typed_artifacts.iter().any(|artifact| {
                        artifact.task_id == current_execution.task_id
                            && artifact.generation == current_execution.generation
                            && artifact.attempt == current_attempt
                            && artifact.kind == "git_diff"
                    });
                    let demo_diff = allow_demo_diff
                        && evidence
                            .artifacts
                            .iter()
                            .filter(|a| a.attempt == current_attempt)
                            .any(|a| a.kind == "diff");
                    let legacy_diff = typed_artifacts.is_empty()
                        && evidence
                            .artifacts
                            .iter()
                            .filter(|a| a.attempt == current_attempt)
                            .any(|a| artifact_kind_matches(kind, &a.kind));
                    typed_diff || demo_diff || legacy_diff
                } else {
                    evidence
                        .artifacts
                        .iter()
                        .filter(|a| a.attempt == current_attempt)
                        .any(|a| artifact_kind_matches(kind, &a.kind))
                };
                present
                    .then_some(())
                    .ok_or_else(|| GateFailure::new(format!("artifact:{kind}"), "缺少必需产物"))
            }
            Gate::CommandCheck { check_id, trust } => {
                // 取最新一条：重试后旧记录不能掩盖本次失败。
                // `EngineOnly` 下 Agent 自报的检查不参与判定（P0-2）。
                match evidence.checks.iter().rev().find(|c| {
                    &c.check_id == check_id
                        && c.attempt == current_attempt
                        && (*trust == crate::plan::CheckTrust::Any
                            || c.source == crate::domain::CheckSource::Engine)
                        && c.phase == CheckPhase::After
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
            Gate::ReproductionBaseline { check_id } => {
                match evidence.checks.iter().rev().find(|c| {
                    &c.check_id == check_id
                        && c.phase == CheckPhase::Before
                        && c.attempt == current_attempt
                        && c.task_id == Some(current_execution.task_id)
                }) {
                    None => Err(GateFailure::new(
                        format!("reproduction-baseline:{check_id}"),
                        "缺少本次复现的 Before 基线记录",
                    )),
                    Some(c) if c.passed => Err(GateFailure::new(
                        format!("reproduction-baseline:{check_id}"),
                        "修复前检查已通过，没有复现出缺陷",
                    )),
                    Some(_) => Ok(()),
                }
            }
            Gate::ReproductionChanged { check_id } => {
                // After 只认引擎自己执行的结果，且当前 attempt 的全部 Engine After 都必须通过：
                // 取"最后一条"会让后写入的记录顶替失败的复验。
                let engine_afters = evidence.checks.iter().filter(|c| {
                    &c.check_id == check_id
                        && c.phase == CheckPhase::After
                        && c.attempt == current_attempt
                        && c.source == crate::domain::CheckSource::Engine
                });
                let mut seen = 0usize;
                let mut any_failed = false;
                for check in engine_afters {
                    seen += 1;
                    any_failed |= !check.passed;
                }
                let has_engine_after = seen > 0;
                let agent_only = !has_engine_after
                    && evidence.checks.iter().any(|c| {
                        &c.check_id == check_id
                            && c.phase == CheckPhase::After
                            && c.attempt == current_attempt
                            && c.source == crate::domain::CheckSource::Agent
                    });
                // Before 只能来自 Core 在派发时建立的链接，并按
                // (task_id, attempt, check_id) 精确匹配；不接受当前任务自报。
                let before = evidence
                    .reproduction_links
                    .iter()
                    .filter(|link| link.check_id == *check_id)
                    .filter_map(|link| {
                        evidence
                            .checks
                            .iter()
                            .enumerate()
                            .filter(|(_, check)| {
                                check.check_id == *check_id
                                    && check.task_id == Some(link.task_id)
                                    && check.attempt == link.attempt
                                    && check.phase == CheckPhase::Before
                            })
                            .max_by_key(|(index, check)| (check.attempt, *index))
                    })
                    .max_by_key(|(index, check)| (check.attempt, *index));
                let before = before.map(|(_, check)| check);
                match (before, has_engine_after) {
                    (None, _) => Err(GateFailure::new(
                        format!("reproduction:{check_id}"),
                        format!("需要 check_id={check_id} 的显式复现链接与 Before 失败基线"),
                    )),
                    (_, false) if agent_only => Err(GateFailure::new(
                        format!("reproduction:{check_id}"),
                        "只有 Agent 报告的复验结果，需要引擎自己执行",
                    )),
                    (_, false) => Err(GateFailure::new(
                        format!("reproduction:{check_id}"),
                        format!(
                            "需要 check_id={check_id}、attempt={current_attempt} 的 After 复验记录"
                        ),
                    )),
                    (Some(b), _) if b.passed => Err(GateFailure::new(
                        format!("reproduction:{check_id}"),
                        "修复前本应失败，但检查已通过，没有可复现的缺陷",
                    )),
                    (Some(_), true) if !any_failed => Ok(()),
                    (Some(_), _) => Err(GateFailure::new(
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

/// M14' 后引擎采集的 diff 以 `git_diff` 类型落受管存储；计划仍使用稳定
/// 门禁标识 `diff`。其它产物类型保持完全匹配。
fn artifact_kind_matches(required: &str, actual: &str) -> bool {
    if required == "diff" {
        actual == "git_diff"
    } else {
        actual == required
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

    #[test]
    fn diff_gate_accepts_typed_git_diff() {
        let gates = vec![Gate::ArtifactRequired {
            kind: "diff".into(),
        }];
        let mut e = TaskEvidence {
            review_subject_execution: Some(execution(0)),
            ..Default::default()
        };
        e.artifacts.push(Artifact {
            id: ArtifactId::new(),
            task_id: TaskId::new(),
            kind: "git_diff".into(),
            reference: "sha256".into(),
            attempt: 0,
        });
        assert!(evaluate(&gates, &e, execution(0)).is_ok());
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
        let stored_kind = if kind == "diff" { "git_diff" } else { kind };
        Artifact {
            id: ArtifactId::new(),
            task_id: TaskId::new(),
            kind: stored_kind.into(),
            reference: "ref://x".into(),
            attempt: 0,
        }
    }

    fn check_at(id: &str, phase: CheckPhase, passed: bool, attempt: u32) -> CheckResult {
        check_from(TaskId::new(), id, phase, passed, attempt)
    }

    fn check_from(
        task_id: TaskId,
        id: &str,
        phase: CheckPhase,
        passed: bool,
        attempt: u32,
    ) -> CheckResult {
        CheckResult {
            check_id: id.into(),
            task_id: Some(task_id),
            phase,
            passed,
            exit_code: Some(if passed { 0 } else { 1 }),
            output_ref: None,
            reproduction_command: None,
            attempt,
            source: crate::domain::CheckSource::Engine,
        }
    }

    fn link(check: &CheckResult) -> crate::domain::ReproductionLink {
        crate::domain::ReproductionLink {
            task_id: check.task_id.expect("check has task"),
            attempt: check.attempt,
            check_id: check.check_id.clone(),
            command: "repro-command".into(),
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
        let before = check_from(TaskId::new(), "scroll", CheckPhase::Before, true, 1);
        e.reproduction_links.push(link(&before));
        e.checks.push(before);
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
        let before = check_from(TaskId::new(), "scroll", CheckPhase::Before, false, 1);
        e.reproduction_links.push(link(&before));
        e.checks.push(before);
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
        let unrelated = check_from(TaskId::new(), "other", CheckPhase::Before, false, 1);
        e.reproduction_links.push(link(&unrelated));
        e.checks.push(unrelated);
        e.checks
            .push(check_at("scroll", CheckPhase::After, true, 2));

        let err = evaluate(&gates, &e, execution(2)).unwrap_err();

        assert!(err[0].reason.contains("Before"), "{err:?}");
    }

    #[test]
    fn reproduction_cross_task_attempt_above_current_is_accepted() {
        let gates = vec![Gate::ReproductionChanged {
            check_id: "scroll".into(),
        }];
        let mut e = TaskEvidence::default();
        // 复现任务第 2 次执行才复现成功；复验任务当前才第 1 次执行。
        let before = check_from(TaskId::new(), "scroll", CheckPhase::Before, false, 2);
        e.reproduction_links.push(link(&before));
        e.checks.push(before);
        e.checks
            .push(check_at("scroll", CheckPhase::After, true, 1));

        assert!(evaluate(&gates, &e, execution(1)).is_ok());
    }

    #[test]
    fn reproduction_baseline_rejects_linked_upstream_before() {
        let current = execution(1);
        let upstream = check_from(TaskId::new(), "repro", CheckPhase::Before, false, 1);
        let mut evidence = TaskEvidence::default();
        evidence.reproduction_links.push(link(&upstream));
        evidence.checks.push(upstream);
        let failures = evaluate(
            &[Gate::ReproductionBaseline {
                check_id: "repro".into(),
            }],
            &evidence,
            current,
        )
        .unwrap_err();
        assert!(failures[0].reason.contains("本次复现"), "{failures:?}");
    }

    #[test]
    fn reproduction_baseline_accepts_current_task_before() {
        let current = execution(1);
        let mut evidence = TaskEvidence::default();
        evidence.checks.push(check_from(
            current.task_id,
            "repro",
            CheckPhase::Before,
            false,
            1,
        ));
        assert!(evaluate(
            &[Gate::ReproductionBaseline {
                check_id: "repro".into(),
            }],
            &evidence,
            current,
        )
        .is_ok());
    }

    #[test]
    fn reproduction_rejects_unlinked_current_task_before() {
        let gates = vec![Gate::ReproductionChanged {
            check_id: "scroll".into(),
        }];
        let mut e = TaskEvidence::default();
        let current = execution(2);
        e.checks.push(check_from(
            current.task_id,
            "scroll",
            CheckPhase::Before,
            false,
            2,
        ));
        e.checks
            .push(check_at("scroll", CheckPhase::After, true, 2));

        let err = evaluate(&gates, &e, execution(2)).unwrap_err();

        assert!(err[0].reason.contains("显式复现链接"), "{err:?}");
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
