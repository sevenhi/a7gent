use super::*;
use crate::domain::{RunState, TaskState};
use crate::store::Store;

/// G9 回归：`Engine::new` 不得误杀另一个实例正在执行的任务。
///
/// 真实场景：CLI 正在跑长任务（Running），用户在 UI 点"暂停"——
/// `server.rs` 会构造一个 Engine。修复前这会把任务判成 Failed。
#[test]
fn engine_new_does_not_kill_running_task() {
    let mut store = Store::open_in_memory().unwrap();
    let plan = crate::workflow::investigation("x");
    let run = RunId::new();
    store.create_run(run, &plan, RunState::Draft).unwrap();
    let task = plan.tasks[0].id;

    // 模拟：worker A 正在执行
    store
        .transition_task_atomic_stub(run, task, TaskState::Running)
        .unwrap();

    // 模拟：worker B（UI 的写操作）构造了一个 Engine
    {
        let _engine_b = Engine::new(&mut store, run).unwrap();
    }

    let after = store.task_state(run, task).unwrap();
    assert_eq!(
        after,
        Some(TaskState::Running),
        "构造 Engine 不应改动他人正在执行的任务"
    );
}

/// 显式 `recover_stale` 才恢复遗留任务，且状态与事件同事务。
#[test]
fn explicit_recover_settles_stale_task_with_event() {
    let mut store = Store::open_in_memory().unwrap();
    let plan = crate::workflow::investigation("x");
    let run = RunId::new();
    store.create_run(run, &plan, RunState::Draft).unwrap();
    let task = plan.tasks[0].id;

    // 遗留的 Running（上个进程崩溃时留下的）
    store
        .transition_task_atomic_stub(run, task, TaskState::Running)
        .unwrap();

    {
        let _engine = Engine::recover_stale(&mut store, run, None).unwrap();
    }

    assert_eq!(
        store.task_state(run, task).unwrap(),
        Some(TaskState::Failed)
    );
    // 必须有对应事件，不能只改状态（G8）
    let has_event = store
        .events(run)
        .unwrap()
        .iter()
        .any(|e| e.kind == "task.recovered_as_failed");
    assert!(has_event, "恢复动作必须留下事件");
}

#[test]
fn recover_rejects_another_owner_unexpired_lease() {
    let mut store = Store::open_in_memory().unwrap();
    let plan = crate::workflow::investigation("x");
    let run = RunId::new();
    store.create_run(run, &plan, RunState::Draft).unwrap();
    let task = plan.tasks[0].id;
    store
        .transition_task_atomic_stub(run, task, TaskState::Running)
        .unwrap();
    crate::lease::acquire(&mut store, run, "worker-a", now_millis(), 30_000).unwrap();

    let err = match Engine::recover_stale(&mut store, run, Some("worker-b")) {
        Ok(_) => panic!("不应恢复他人持有租约的 Run"),
        Err(err) => err,
    };

    assert!(err.to_string().contains("worker-a"), "{err}");
    assert_eq!(
        store.task_state(run, task).unwrap(),
        Some(TaskState::Running)
    );
}

#[test]
fn recover_allows_current_owner_unexpired_lease() {
    let mut store = Store::open_in_memory().unwrap();
    let plan = crate::workflow::investigation("x");
    let run = RunId::new();
    store.create_run(run, &plan, RunState::Draft).unwrap();
    let task = plan.tasks[0].id;
    store
        .transition_task_atomic_stub(run, task, TaskState::Running)
        .unwrap();
    crate::lease::acquire(&mut store, run, "worker-a", now_millis(), 30_000).unwrap();

    Engine::recover_stale(&mut store, run, Some("worker-a")).unwrap();

    assert_eq!(
        store.task_state(run, task).unwrap(),
        Some(TaskState::Failed)
    );
}

#[test]
fn recover_allows_another_owner_after_lease_expires() {
    let mut store = Store::open_in_memory().unwrap();
    let plan = crate::workflow::investigation("x");
    let run = RunId::new();
    store.create_run(run, &plan, RunState::Draft).unwrap();
    let task = plan.tasks[0].id;
    store
        .transition_task_atomic_stub(run, task, TaskState::Running)
        .unwrap();
    crate::lease::acquire(&mut store, run, "worker-a", 1_000, 1_000).unwrap();

    Engine::recover_stale(&mut store, run, Some("worker-b")).unwrap();

    assert_eq!(
        store.task_state(run, task).unwrap(),
        Some(TaskState::Failed)
    );
}
