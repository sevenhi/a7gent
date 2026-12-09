//! 控制命令：不经过 `Engine` 的运行控制。
//!
//! 设计动机（PLAN v3 §P0-4）：
//! `Engine` 持有执行上下文（workspace、租约、栅栏）。但 `pause` / `cancel` /
//! `approve` 是**控制面**操作，由用户从 UI 触发——它们不该和"正在执行的任务"
//! 抢同一把锁，否则任务运行期间所有控制操作都会失败。
//!
//! 本模块直接操作 `Store`，但**仍然走状态机白名单**，不放宽任何不变式：
//! - 所有迁移都经 `can_transition_to` 校验；
//! - 标记为手动放行的记录仍写 `HumanApproval`；
//! - 所有动作写事件，可审计。

use crate::domain::{RunId, RunState, TaskId, TaskState};
use crate::executor::{CancelRegistry, MailboxRegistry};
use crate::store::{Store, StoreError};

#[derive(Debug)]
pub enum ControlError {
    Store(StoreError),
    /// 状态不允许该操作（返回 409 的典型原因）。
    NotAllowed(String),
    NotFound(String),
}

impl std::fmt::Display for ControlError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ControlError::Store(e) => write!(f, "{e}"),
            ControlError::NotAllowed(m) => write!(f, "{m}"),
            ControlError::NotFound(m) => write!(f, "{m}"),
        }
    }
}

impl From<StoreError> for ControlError {
    fn from(e: StoreError) -> Self {
        match e {
            StoreError::NotFound { entity, id } => {
                ControlError::NotFound(format!("{entity} {id} 不存在"))
            }
            StoreError::InvalidTransition { from, to } => {
                ControlError::NotAllowed(format!("非法状态迁移: {from:?} -> {to:?}"))
            }
            StoreError::RunConflict(state) => {
                ControlError::NotAllowed(format!("Run 状态不允许该操作（当前 {state:?}）"))
            }
            other => ControlError::Store(other),
        }
    }
}

pub type ControlResult<T> = Result<T, ControlError>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MailboxDelivery {
    pub delivered: bool,
    pub queued: bool,
}

fn now() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

pub fn send_mailbox(
    store: &mut Store,
    run_id: RunId,
    task_id: TaskId,
    text: &str,
    mailbox: &MailboxRegistry,
) -> ControlResult<MailboxDelivery> {
    if store.task_state(run_id, task_id)?.is_none() {
        return Err(ControlError::NotFound(format!("任务 {task_id} 不存在")));
    }
    let message = store.enqueue_mailbox(run_id, task_id, text)?;
    let delivered = store.task_state(run_id, task_id)? == Some(TaskState::Running)
        && mailbox.deliver(run_id, task_id, text).is_ok();
    if delivered {
        store.mark_mailbox_delivered(run_id, task_id, message.seq, now())?;
    }
    Ok(MailboxDelivery {
        delivered,
        queued: true,
    })
}

/// 取消整次运行：所有非终态任务 → Cancelled，Run → Cancelled。
///
/// 幂等：已 Cancelled 再调用直接返回 Ok。
pub fn cancel(
    store: &mut Store,
    run_id: RunId,
    reason: &str,
    cancels: &CancelRegistry,
) -> ControlResult<()> {
    cancels.cancel_run(run_id);
    store.cancel_run_atomic(run_id, reason, now())?;
    Ok(())
}

/// 暂停：Running → Pausing。在跑的任务结束后由引擎收敛到 Paused。
pub fn pause(store: &mut Store, run_id: RunId) -> ControlResult<()> {
    let current = store
        .run_state(run_id)?
        .ok_or_else(|| ControlError::NotFound(format!("run {run_id} 不存在")))?;
    match current {
        RunState::Pausing | RunState::Paused => return Ok(()),
        RunState::Running | RunState::Ready | RunState::Blocked => {}
        other => {
            return Err(ControlError::NotAllowed(format!(
                "只有运行中的 Run 能暂停（当前 {other:?}）"
            )))
        }
    }
    store.transition_run_atomic(
        run_id,
        RunState::Pausing,
        "user",
        "run.paused",
        serde_json::json!({}),
        now(),
    )?;
    Ok(())
}

/// 继续：Paused/Pausing → Running。
pub fn resume(store: &mut Store, run_id: RunId) -> ControlResult<()> {
    let current = store
        .run_state(run_id)?
        .ok_or_else(|| ControlError::NotFound(format!("run {run_id} 不存在")))?;
    if !matches!(current, RunState::Paused | RunState::Pausing) {
        return Err(ControlError::NotAllowed(format!(
            "只有 Paused/Pausing 能继续（当前 {current:?}）"
        )));
    }
    store.transition_run_atomic(
        run_id,
        RunState::Running,
        "user",
        "run.resumed",
        serde_json::json!({}),
        now(),
    )?;
    Ok(())
}

/// 在跑任务全部结束后，把 Pausing 收敛为 Paused。
pub fn settle_pausing(store: &mut Store, run_id: RunId) -> ControlResult<bool> {
    if store.run_state(run_id)? != Some(RunState::Pausing) {
        return Ok(false);
    }
    if store
        .task_states(run_id)?
        .iter()
        .any(|(_, state)| *state == TaskState::Running)
    {
        return Ok(false);
    }
    store.transition_run_atomic(
        run_id,
        RunState::Paused,
        "core",
        "run.paused",
        serde_json::json!({}),
        now(),
    )?;
    Ok(true)
}

/// 放行一个人工门禁：写入绑定当前 attempt 的 `HumanApproval`。
///
/// 只改证据与任务状态，不触发引擎检查（控制面与执行面分离）。
pub fn approve(
    store: &mut Store,
    run_id: RunId,
    task_id: TaskId,
    approved_by: &str,
    reason: Option<&str>,
) -> ControlResult<()> {
    store.approve_task_atomic(run_id, task_id, approved_by, reason, now())?;

    // 暂停中的 Run 保持暂停：放行只持久化任务状态，恢复仍只走 resume，
    // 与 Engine::update_run_state 里 current == Pausing 的早退防护对称。
    let current = store.run_state(run_id)?;
    if matches!(current, Some(RunState::Pausing) | Some(RunState::Paused)) {
        return Ok(());
    }

    // 放行后按任务状态统一收敛 Run：
    // 仍有任务等待人工输入时保持 Blocked，全部结束后进入 Reviewing 或 Failed。
    let states = store.task_states(run_id)?;
    let next = crate::domain::converge_run_state(states.iter().map(|(_, state)| *state));
    if current != Some(next) {
        store.transition_run_atomic(
            run_id,
            next,
            "user",
            "run.state_changed",
            serde_json::json!({ "from": current, "to": next, "after": "approval" }),
            now(),
        )?;
    }
    Ok(())
}

/// 验收：Reviewing → Accepted。
pub fn accept(store: &mut Store, run_id: RunId) -> ControlResult<()> {
    let current = store
        .run_state(run_id)?
        .ok_or_else(|| ControlError::NotFound(format!("run {run_id} 不存在")))?;
    if current != RunState::Reviewing {
        return Err(ControlError::NotAllowed(format!(
            "Run 不在待验收状态（当前 {current:?}）"
        )));
    }
    let states = store.task_states(run_id)?;
    if let Some((id, state)) = states.iter().find(|(_, s)| !s.is_terminal()) {
        return Err(ControlError::NotAllowed(format!(
            "还有未完成任务 {id}（{state:?}），不能验收"
        )));
    }
    if let Some((id, state)) = states.iter().find(|(_, s)| s.is_failure()) {
        return Err(ControlError::NotAllowed(format!(
            "任务 {id} 失败（{state:?}），不能验收"
        )));
    }
    store.transition_run_atomic(
        run_id,
        RunState::Accepted,
        "user",
        "run.accepted",
        serde_json::json!({}),
        now(),
    )?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::Access;
    use crate::plan::{Plan, TaskSpec};

    fn setup() -> (Store, RunId, TaskId) {
        let mut store = Store::open_in_memory().unwrap();
        let plan = Plan {
            objective: "o".into(),
            workflow: "w".into(),
            workflow_version: 1,
            tasks: vec![TaskSpec::new("t", "dev", Access::Read)],
            max_parallel: 1,
        };
        let run = RunId::new();
        store.create_run(run, &plan, RunState::Draft).unwrap();
        let task = plan.tasks[0].id;
        (store, run, task)
    }

    /// 控制面不依赖 Engine：直接操作 Store 即可取消。
    #[test]
    fn cancel_works_without_engine() {
        let (mut store, run, task) = setup();
        store
            .transition_run_atomic(
                run,
                RunState::Running,
                "core",
                "t",
                serde_json::json!({}),
                0,
            )
            .unwrap();
        store
            .transition_task_atomic_stub(run, task, TaskState::Running)
            .unwrap();

        cancel(
            &mut store,
            run,
            "用户中止",
            &crate::executor::CancelRegistry::default(),
        )
        .unwrap();

        assert_eq!(store.run_state(run).unwrap(), Some(RunState::Cancelled));
        assert_eq!(
            store.task_state(run, task).unwrap(),
            Some(TaskState::Cancelled)
        );
    }

    /// 取消幂等。
    #[test]
    fn cancel_is_idempotent() {
        let (mut store, run, _task) = setup();
        store
            .transition_run_atomic(
                run,
                RunState::Running,
                "core",
                "t",
                serde_json::json!({}),
                0,
            )
            .unwrap();
        let cancels = crate::executor::CancelRegistry::default();
        cancel(&mut store, run, "a", &cancels).unwrap();
        cancel(&mut store, run, "b", &cancels).unwrap();
        let n = store
            .events(run)
            .unwrap()
            .into_iter()
            .filter(|e| e.kind == "run.cancelled")
            .count();
        assert_eq!(n, 1, "取消事件只应写一次");
    }

    /// 控制面取消必须触达同进程内注册的活动执行令牌。
    #[test]
    fn cancel_triggers_registered_cancel_tokens() {
        let (mut store, run, task) = setup();
        store
            .transition_run_atomic(
                run,
                RunState::Running,
                "core",
                "t",
                serde_json::json!({}),
                0,
            )
            .unwrap();
        store
            .transition_task_atomic_stub(run, task, TaskState::Running)
            .unwrap();

        let token = crate::executor::CancelToken::new();
        let cancels = crate::executor::CancelRegistry::default();
        let _registration = cancels.register(run, task, token.clone());
        cancel(&mut store, run, "用户中止", &cancels).unwrap();

        assert!(token.is_cancelled(), "控制面取消应触发已注册 token");
    }

    /// 暂停不再因为"有任务在跑"而失败。
    #[test]
    fn pause_succeeds_while_task_running() {
        let (mut store, run, task) = setup();
        store
            .transition_run_atomic(
                run,
                RunState::Running,
                "core",
                "t",
                serde_json::json!({}),
                0,
            )
            .unwrap();
        store
            .transition_task_atomic_stub(run, task, TaskState::Running)
            .unwrap();

        pause(&mut store, run).unwrap();
        assert_eq!(store.run_state(run).unwrap(), Some(RunState::Pausing));

        assert!(!settle_pausing(&mut store, run).unwrap());
        store
            .transition_task_atomic_stub(run, task, TaskState::Succeeded)
            .unwrap();
        assert!(settle_pausing(&mut store, run).unwrap());
        assert_eq!(store.run_state(run).unwrap(), Some(RunState::Paused));

        resume(&mut store, run).unwrap();
        assert_eq!(store.run_state(run).unwrap(), Some(RunState::Running));
    }

    #[test]
    fn resume_cancels_pausing() {
        let (mut store, run, _task) = setup();
        store
            .transition_run_atomic(
                run,
                RunState::Running,
                "core",
                "t",
                serde_json::json!({}),
                0,
            )
            .unwrap();
        pause(&mut store, run).unwrap();
        resume(&mut store, run).unwrap();
        assert_eq!(store.run_state(run).unwrap(), Some(RunState::Running));
    }

    /// 放行写入 HumanApproval，并把任务推到 Succeeded。
    #[test]
    fn approve_records_attempt_scoped_approval() {
        let (mut store, run, task) = setup();
        store
            .transition_run_atomic(
                run,
                RunState::Running,
                "core",
                "t",
                serde_json::json!({}),
                0,
            )
            .unwrap();
        store
            .transition_task_atomic_stub(run, task, TaskState::Running)
            .unwrap();
        let exec = store.begin_execution(run, task).unwrap();
        store
            .commit_execution_parts(
                &exec,
                TaskState::AwaitingInput,
                &crate::domain::AgentEvidence::default(),
                &crate::domain::AgentEvidence::default(),
                &[],
                "core",
                "t",
                serde_json::json!({}),
                0,
            )
            .unwrap();

        approve(&mut store, run, task, "ui", Some("看起来对")).unwrap();

        assert_eq!(
            store.task_state(run, task).unwrap(),
            Some(TaskState::Succeeded)
        );
        let ev = store.evidence(run, task).unwrap();
        let approval = ev.human_approved.expect("应有放行记录");
        assert_eq!(approval.attempt, exec.attempt);
        assert_eq!(approval.approved_by, "ui");
    }

    #[test]
    fn approve_keeps_run_blocked_while_another_task_awaits_input() {
        let mut store = Store::open_in_memory().unwrap();
        let plan = Plan {
            objective: "o".into(),
            workflow: "w".into(),
            workflow_version: 1,
            tasks: vec![
                TaskSpec::new("a", "dev", Access::Read),
                TaskSpec::new("b", "dev", Access::Read),
            ],
            max_parallel: 1,
        };
        let run = RunId::new();
        store.create_run(run, &plan, RunState::Draft).unwrap();
        let first = plan.tasks[0].id;
        let second = plan.tasks[1].id;
        store
            .transition_run_atomic(
                run,
                RunState::Running,
                "core",
                "t",
                serde_json::json!({}),
                0,
            )
            .unwrap();
        for task in [first, second] {
            store
                .transition_task_atomic_stub(run, task, TaskState::Running)
                .unwrap();
            let exec = store.begin_execution(run, task).unwrap();
            store
                .commit_execution_parts(
                    &exec,
                    TaskState::AwaitingInput,
                    &crate::domain::AgentEvidence::default(),
                    &crate::domain::AgentEvidence::default(),
                    &[],
                    "core",
                    "task.state_changed",
                    serde_json::json!({}),
                    0,
                )
                .unwrap();
        }
        store
            .transition_run_atomic(
                run,
                RunState::Blocked,
                "core",
                "run.state_changed",
                serde_json::json!({}),
                0,
            )
            .unwrap();

        approve(&mut store, run, first, "ui", None).unwrap();

        assert_eq!(
            store.task_state(run, second).unwrap(),
            Some(TaskState::AwaitingInput)
        );
        assert_eq!(store.run_state(run).unwrap(), Some(RunState::Blocked));
    }

    #[test]
    fn approve_keeps_run_paused() {
        let mut store = Store::open_in_memory().unwrap();
        let plan = Plan {
            objective: "o".into(),
            workflow: "w".into(),
            workflow_version: 1,
            tasks: vec![
                TaskSpec::new("a", "dev", Access::Read),
                TaskSpec::new("b", "dev", Access::Read),
            ],
            max_parallel: 1,
        };
        let run = RunId::new();
        store.create_run(run, &plan, RunState::Draft).unwrap();
        let first = plan.tasks[0].id;
        store
            .transition_run_atomic(
                run,
                RunState::Running,
                "core",
                "t",
                serde_json::json!({}),
                0,
            )
            .unwrap();
        store
            .transition_task_atomic_stub(run, first, TaskState::Running)
            .unwrap();
        let exec = store.begin_execution(run, first).unwrap();
        store
            .commit_execution_parts(
                &exec,
                TaskState::AwaitingInput,
                &crate::domain::AgentEvidence::default(),
                &crate::domain::AgentEvidence::default(),
                &[],
                "core",
                "task.state_changed",
                serde_json::json!({}),
                0,
            )
            .unwrap();
        pause(&mut store, run).unwrap();
        assert!(settle_pausing(&mut store, run).unwrap());
        assert_eq!(store.run_state(run).unwrap(), Some(RunState::Paused));

        approve(&mut store, run, first, "ui", None).unwrap();

        assert_eq!(
            store.task_state(run, first).unwrap(),
            Some(TaskState::Succeeded)
        );
        assert_eq!(store.run_state(run).unwrap(), Some(RunState::Paused));
    }

    #[test]
    fn approve_rejects_non_awaiting_state_without_writing_approval() {
        let (mut store, run, task) = setup();

        let err = approve(&mut store, run, task, "ui", None).unwrap_err();

        assert!(matches!(err, ControlError::NotAllowed(_)), "{err}");
        assert_eq!(
            store.task_state(run, task).unwrap(),
            Some(TaskState::Pending)
        );
        assert_eq!(store.evidence(run, task).unwrap().human_approved, None);
        assert!(store
            .events(run)
            .unwrap()
            .iter()
            .all(|event| event.kind != "task.approved"));
    }

    #[test]
    fn cancel_writes_task_and_run_changes_in_one_transaction() {
        let (mut store, run, task) = setup();
        store
            .transition_run_atomic(
                run,
                RunState::Running,
                "core",
                "t",
                serde_json::json!({}),
                0,
            )
            .unwrap();
        store
            .transition_task_atomic_stub(run, task, TaskState::Running)
            .unwrap();

        store.cancel_run_atomic(run, "用户中止", 1).unwrap();

        assert_eq!(store.run_state(run).unwrap(), Some(RunState::Cancelled));
        assert_eq!(
            store.task_state(run, task).unwrap(),
            Some(TaskState::Cancelled)
        );
        let events = store.events(run).unwrap();
        assert!(events.iter().any(|event| event.kind == "run.cancelled"));
        assert!(events
            .iter()
            .any(|event| { event.task_id == Some(task) && event.kind == "task.state_changed" }));
    }

    /// 验收要求状态为 Reviewing，且没有失败/未完成任务。
    #[test]
    fn accept_requires_reviewing() {
        let (mut store, run, _task) = setup();
        let err = accept(&mut store, run).expect_err("草稿状态不能验收");
        assert!(matches!(err, ControlError::NotAllowed(_)), "{err}");
    }
}
