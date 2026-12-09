use super::*;
use crate::domain::{AgentEvidence, CommitOutcome, RunState, TaskState};
use crate::store::Store;

fn setup() -> (Store, RunId, TaskId) {
    let mut store = Store::open_in_memory().unwrap();
    let plan = crate::workflow::investigation("x");
    let run = RunId::new();
    store.create_run(run, &plan, RunState::Draft).unwrap();
    let task = plan.tasks[0].id;
    store
        .transition_task_atomic_stub(run, task, TaskState::Running)
        .unwrap();
    (store, run, task)
}

fn commit(store: &mut Store, exec: &crate::domain::ExecutionId, next: TaskState) -> CommitOutcome {
    store
        .commit_execution_parts(
            exec,
            next,
            &AgentEvidence::default(),
            &AgentEvidence::default(),
            &[],
            "core",
            "t",
            serde_json::json!({}),
            0,
        )
        .unwrap()
}

/// 栅栏：同一 attempt 只能提交一次（终态后不可再改）。
#[test]
fn second_commit_on_same_attempt_is_rejected() {
    let (mut store, run, task) = setup();
    let exec = store.begin_execution(run, task).unwrap();
    assert!(commit(&mut store, &exec, TaskState::Succeeded).is_committed());
    let again = commit(&mut store, &exec, TaskState::Failed);
    assert!(matches!(again, CommitOutcome::Rejected { .. }), "{again:?}");
}

/// 栅栏：generation 不匹配时拒绝（接管后旧 worker 的结果作废）。
#[test]
fn mismatched_generation_is_rejected() {
    let (mut store, run, task) = setup();
    let mut exec = store.begin_execution(run, task).unwrap();
    exec.generation = 99; // 模拟"被接管后仍持有旧代"
    let out = commit(&mut store, &exec, TaskState::Succeeded);
    assert!(matches!(out, CommitOutcome::Rejected { .. }), "{out:?}");
}

/// 栅栏：任务不在 Running/AwaitingInput 时拒绝。
#[test]
fn commit_on_pending_task_is_rejected() {
    let (mut store, run, task) = setup();
    let exec = store.begin_execution(run, task).unwrap();
    store
        .reset_task_atomic(
            run,
            task,
            TaskState::Pending,
            "core",
            "reset",
            serde_json::json!({}),
            0,
        )
        .unwrap();
    let out = commit(&mut store, &exec, TaskState::Succeeded);
    assert!(matches!(out, CommitOutcome::Rejected { .. }), "{out:?}");
}

/// 证据按代归属：新提交的证据只对当前代有效。
#[test]
fn evidence_is_tagged_with_attempt() {
    let (mut store, run, task) = setup();
    let exec = store.begin_execution(run, task).unwrap();
    let mut ev = AgentEvidence::default();
    ev.artifacts.push(crate::domain::Artifact {
        id: crate::domain::ArtifactId::new(),
        task_id: task,
        kind: "diff".into(),
        reference: "r".into(),
        attempt: 0, // 执行器不知道代次，由 Core 赋值
    });
    store
        .commit_execution_parts(
            &exec,
            TaskState::Succeeded,
            &ev,
            &AgentEvidence::default(),
            &[],
            "core",
            "t",
            serde_json::json!({}),
            0,
        )
        .unwrap();

    let saved = store.evidence(run, task).unwrap();
    assert_eq!(saved.artifacts.len(), 1);
    assert_eq!(
        saved.artifacts[0].attempt, exec.attempt,
        "证据必须被打上当前执行代"
    );
}

/// 人工放行绑定代次：返工后旧批准失效。
#[test]
fn human_approval_is_attempt_scoped() {
    use crate::domain::HumanApproval;
    let e = crate::domain::TaskEvidence {
        human_approved: Some(HumanApproval {
            attempt: 1,
            approved_at_millis: 0,
            approved_by: "test".into(),
            reason: None,
        }),
        ..Default::default()
    };
    assert!(e.approved_for(1));
    assert!(!e.approved_for(2), "返工后旧批准必须失效");
}
