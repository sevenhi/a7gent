use super::*;
use crate::domain::{RunState, TaskState};
use crate::store::Store;

/// **M1 验收**：迟到的执行结果不得覆盖新的状态。
///
/// 场景：attempt=1 的慢任务结果迟到，此时任务已被重试并成功（attempt=2）。
/// 修复前实测会覆盖成 Failed；现在栅栏必须拒绝。
#[test]
fn late_result_is_rejected_by_fence() {
    let mut store = Store::open_in_memory().unwrap();
    let plan = crate::workflow::investigation("x");
    let run = RunId::new();
    store.create_run(run, &plan, RunState::Draft).unwrap();
    let task = plan.tasks[0].id;

    // attempt 1：派发（begin_execution 会递增到 1）
    store
        .transition_task_atomic_stub(run, task, TaskState::Running)
        .unwrap();
    let exec1 = store.begin_execution(run, task).unwrap();
    assert_eq!(exec1.attempt, 1);

    // 引擎判定超时 → 回到 Pending，重试
    store
        .reset_task_atomic(
            run,
            task,
            TaskState::Pending,
            "core",
            "task.retry_reset",
            serde_json::json!({}),
            0,
        )
        .unwrap();
    store
        .transition_task_atomic_stub(run, task, TaskState::Running)
        .unwrap();
    let exec2 = store.begin_execution(run, task).unwrap();
    assert_eq!(exec2.attempt, 2);

    // attempt 2 成功提交
    let outcome = store
        .commit_execution_parts(
            &exec2,
            TaskState::Succeeded,
            &crate::domain::AgentEvidence::default(),
            &crate::domain::AgentEvidence::default(),
            &[],
            "core",
            "task.state_changed",
            serde_json::json!({}),
            0,
        )
        .unwrap();
    assert!(outcome.is_committed(), "{outcome:?}");
    assert_eq!(
        store.task_state(run, task).unwrap(),
        Some(TaskState::Succeeded)
    );

    // attempt 1 的结果迟到：必须被拒绝
    let late = store
        .commit_execution_parts(
            &exec1,
            TaskState::Failed,
            &crate::domain::AgentEvidence::default(),
            &crate::domain::AgentEvidence::default(),
            &[],
            "core",
            "task.state_changed",
            serde_json::json!({}),
            0,
        )
        .unwrap();
    assert!(
        matches!(late, crate::domain::CommitOutcome::Rejected { .. }),
        "迟到的 attempt=1 结果必须被拒绝，实际 {late:?}"
    );

    // 状态未被覆盖
    assert_eq!(
        store.task_state(run, task).unwrap(),
        Some(TaskState::Succeeded),
        "迟到结果不得覆盖已完成状态"
    );

    // 拒绝必须可观测
    let rejected = store
        .events(run)
        .unwrap()
        .into_iter()
        .any(|e| e.kind == "execution.rejected");
    assert!(rejected, "被拒绝的提交必须留下事件");
}
