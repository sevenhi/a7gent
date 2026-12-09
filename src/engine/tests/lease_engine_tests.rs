use super::*;
use crate::domain::{Access, RunState, TaskState};
use crate::plan::{Plan, TaskSpec};
use crate::store::Store;

fn setup() -> (Store, RunId) {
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
    (store, run)
}

/// 两个 Engine 抢同一把租约：只有一个能拿到。
#[test]
fn two_engines_cannot_both_hold_lease() {
    let (mut store, run) = setup();
    {
        let mut a = Engine::new(&mut store, run).unwrap();
        a.acquire_lease("worker-a", 30_000).unwrap();
    }
    // a 仍持有（未释放）
    let mut b = Engine::new(&mut store, run).unwrap();
    let err = b.acquire_lease("worker-b", 30_000).unwrap_err();
    assert!(err.to_string().contains("其他实例持有"), "{err}");
}

/// 释放后另一实例可拿到。
#[test]
fn released_lease_can_be_acquired() {
    let (mut store, run) = setup();
    {
        let mut a = Engine::new(&mut store, run).unwrap();
        a.acquire_lease("a", 30_000).unwrap();
        a.release_lease().unwrap();
    }
    let mut b = Engine::new(&mut store, run).unwrap();
    b.acquire_lease("b", 30_000).unwrap();
}

/// 被接管后，旧租约持有的执行结果被栅栏拒绝。
#[test]
fn takeover_invalidates_previous_worker_results() {
    let (mut store, run) = setup();
    // 必须用 plan 里那个任务的 id，而不是新建一个 TaskSpec。
    let task = store.load_plan(run).unwrap().unwrap().tasks[0].id;

    // worker A 在 t=1000 拿到短租约（到 2000 过期）并派发任务
    let (exec_a, gen_a) = {
        let mut a = Engine::new(&mut store, run).unwrap();
        a.acquire_lease_at("A", 1_000, 1_000).unwrap();
        let lease_gen = a.lease_info().unwrap().generation;
        a.set_task_state_stub(task, TaskState::Running).unwrap();
        let mut exec = a.store_mut().begin_execution(run, task).unwrap();
        exec.generation = lease_gen;
        (exec, lease_gen)
    };

    // t=5000 时租约已过期，worker B 接管（generation 递增）
    let gen_b = {
        let mut b = Engine::new(&mut store, run).unwrap();
        b.acquire_lease_at("B", 5_000, 30_000).unwrap();
        b.lease_info().unwrap().generation
    };
    assert!(gen_b > gen_a, "接管必须递增代际");

    // A 的迟到提交必须被拒
    let accepted = {
        let mut b = Engine::new(&mut store, run).unwrap();
        let mut report = b.empty_report();
        b.commit_task(
            &exec_a,
            TaskState::Succeeded,
            &crate::domain::AgentEvidence::default(),
            &crate::domain::AgentEvidence::default(),
            &[],
            "迟到",
            &mut report,
        )
        .unwrap()
    };
    assert!(!accepted, "被接管后旧 worker 的结果必须被拒绝");
}

#[test]
fn takeover_rejects_previous_worker_dispatch_and_commit() {
    use crate::executor::ScriptedExecutor;

    let (mut store, run) = setup();
    let task = store.load_plan(run).unwrap().unwrap().tasks[0].id;
    let mut a = Engine::new(&mut store, run).unwrap();
    a.approve_plan().unwrap();
    a.acquire_lease_at("A", 1_000, 1_000).unwrap();
    a.set_task_state_stub(task, TaskState::Running).unwrap();
    let old_execution = a.store_mut().begin_execution(run, task).unwrap();
    a.set_task_state_stub(task, TaskState::Failed).unwrap();
    a.set_task_state_stub(task, TaskState::Pending).unwrap();

    crate::lease::acquire(a.store_mut(), run, "B", 5_000, 30_000).unwrap();

    let error = a.step(&mut ScriptedExecutor::new()).unwrap_err();
    assert!(matches!(error, EngineError::LeaseHeld(owner) if owner == "B"));
    assert_eq!(
        a.store.task_state(run, task).unwrap(),
        Some(TaskState::Ready)
    );

    a.set_task_state_stub(task, TaskState::Running).unwrap();
    let error = a
        .commit_task(
            &old_execution,
            TaskState::Succeeded,
            &crate::domain::AgentEvidence::default(),
            &crate::domain::AgentEvidence::default(),
            &[],
            "旧 owner 提交",
            &mut StepReport {
                started: Vec::new(),
                succeeded: Vec::new(),
                failed: Vec::new(),
                skipped: Vec::new(),
                awaiting_human: Vec::new(),
                run_state: RunState::Running,
                events: Vec::new(),
            },
        )
        .unwrap_err();
    assert!(matches!(error, EngineError::LeaseHeld(owner) if owner == "B"));
}

#[test]
fn leased_execution_can_commit() {
    let (mut store, run) = setup();
    let task = store.load_plan(run).unwrap().unwrap().tasks[0].id;
    let mut engine = Engine::new(&mut store, run).unwrap();
    engine.acquire_lease("worker", 30_000).unwrap();
    let generation = engine.lease_info().unwrap().generation;
    engine
        .set_task_state_stub(task, TaskState::Running)
        .unwrap();
    let mut exec = engine.store_mut().begin_execution(run, task).unwrap();
    exec.generation = generation;

    let mut report = engine.empty_report();
    let committed = engine
        .commit_task(
            &exec,
            TaskState::Succeeded,
            &crate::domain::AgentEvidence::default(),
            &crate::domain::AgentEvidence::default(),
            &[],
            "门禁通过",
            &mut report,
        )
        .unwrap();
    assert!(committed, "持有租约的正常提交必须成功: {report:?}");
}

/// R4/D1：过期租约不能派发，即使 owner/generation 仍然匹配。
#[test]
fn expired_lease_cannot_begin_execution() {
    let (mut store, run) = setup();
    let task = store.load_plan(run).unwrap().unwrap().tasks[0].id;
    let mut engine = Engine::new(&mut store, run).unwrap();
    engine.approve_plan().unwrap();
    engine.acquire_lease_at("worker", 1_000, 1_000).unwrap();
    engine.set_task_state_stub(task, TaskState::Ready).unwrap();

    let err = engine.begin_execution(task).unwrap_err();
    assert!(
        matches!(err, EngineError::LeaseHeld(ref owner) if owner == "worker"),
        "{err}"
    );
    assert_eq!(
        engine.store.task_state(run, task).unwrap(),
        Some(TaskState::Ready)
    );
    assert_eq!(engine.store.attempts(run, task).unwrap(), 0);
}

/// R4/D9：过期租约也不能提交，即使 owner/generation 仍然匹配。
#[test]
fn expired_lease_cannot_commit() {
    let (mut store, run) = setup();
    let task = store.load_plan(run).unwrap().unwrap().tasks[0].id;
    let mut engine = Engine::new(&mut store, run).unwrap();
    engine.approve_plan().unwrap();
    engine.acquire_lease_at("worker", 1_000, 1_000).unwrap();
    let generation = engine.lease_info().unwrap().generation;
    engine
        .set_task_state_stub(task, TaskState::Running)
        .unwrap();
    let mut exec = engine.store_mut().begin_execution(run, task).unwrap();
    exec.generation = generation;

    let mut report = engine.empty_report();
    let err = engine
        .commit_task(
            &exec,
            TaskState::Succeeded,
            &crate::domain::AgentEvidence::default(),
            &crate::domain::AgentEvidence::default(),
            &[],
            "过期租约提交",
            &mut report,
        )
        .unwrap_err();
    assert!(
        matches!(err, EngineError::LeaseHeld(ref owner) if owner == "worker"),
        "{err}"
    );
    assert_ne!(
        engine.store.task_state(run, task).unwrap(),
        Some(TaskState::Succeeded)
    );
}
