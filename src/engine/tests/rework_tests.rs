use super::*;
use crate::domain::{Access, RunState, TaskState};
use crate::executor::ScriptedExecutor;
use crate::plan::{Gate, Plan, TaskSpec};
use crate::store::Store;

fn setup(plan: Plan) -> (Store, RunId) {
    let mut store = Store::open_in_memory().unwrap();
    let run = RunId::new();
    store.create_run(run, &plan, RunState::Draft).unwrap();
    (store, run)
}

/// M6 核心：级联重置覆盖**全部后代**，不只是通往失败点的路径。
#[test]
fn rework_resets_all_descendants_including_siblings() {
    // root -> a -> b（失败点）
    //      \-> c（旁支，已成功，也必须重置）
    let root = TaskSpec::new("root", "dev", Access::Read);
    let root_id = root.id;
    let a = TaskSpec::new("a", "dev", Access::Read).depends_on(root_id);
    let a_id = a.id;
    let b = TaskSpec::new("b", "dev", Access::Read).depends_on(a_id);
    let b_id = b.id;
    let c = TaskSpec::new("c", "dev", Access::Read).depends_on(root_id);

    let plan = Plan {
        objective: "o".into(),
        workflow: "w".into(),
        workflow_version: 1,
        tasks: vec![root, a, b, c],
        max_parallel: 1,
    };

    let desc = plan.descendants_of(root_id);
    assert!(desc.contains(&a_id));
    assert!(desc.contains(&b_id), "跨层后代也要重置");
    assert!(
        desc.iter().any(|id| *id == plan.tasks[3].id),
        "旁支下游必须包含在内"
    );
}

/// 预算耗尽：转人工而不是判失败。
#[test]
fn rework_budget_exhaustion_does_not_fail_the_run() {
    let root = TaskSpec::new("root", "dev", Access::Read);
    let root_id = root.id;
    let mut child = TaskSpec::new("child", "dev", Access::Read).depends_on(root_id);
    child.reject_to = Some(root_id);
    child.max_reworks = 1;

    let plan = Plan {
        objective: "o".into(),
        workflow: "w".into(),
        workflow_version: 1,
        tasks: vec![root, child],
        max_parallel: 1,
    };
    let (mut store, run) = setup(plan.clone());
    let mut engine = Engine::new(&mut store, run).unwrap();
    engine.approve_plan().unwrap();

    // 预算记在"提出返工的任务"（child）上。
    let child_id = plan.tasks[1].id;
    let mut report = engine.empty_report();
    // 第一次返工成功（max_reworks = 1）
    assert!(engine
        .rework_from(child_id, root_id, "第一次", &mut report)
        .unwrap());
    // 第二次超预算：返回 false，但不报错
    assert!(!engine
        .rework_from(child_id, root_id, "第二次", &mut report)
        .unwrap());

    let exhausted = engine
        .store_mut()
        .events(run)
        .unwrap()
        .into_iter()
        .any(|e| e.kind == "rework.exhausted");
    assert!(exhausted, "预算耗尽必须留痕");
}

/// 级联重置幂等：重复调用不重复记事件。
#[test]
fn rework_cascade_is_idempotent() {
    let root = TaskSpec::new("root", "dev", Access::Read);
    let root_id = root.id;
    let child = TaskSpec::new("child", "dev", Access::Read).depends_on(root_id);
    let plan = Plan {
        objective: "o".into(),
        workflow: "w".into(),
        workflow_version: 1,
        tasks: vec![root, child],
        max_parallel: 1,
    };
    let (mut store, run) = setup(plan);
    let mut engine = Engine::new(&mut store, run).unwrap();
    engine.approve_plan().unwrap();

    let mut report = engine.empty_report();
    engine.rework(root_id, "第一次", &mut report).unwrap();
    let n1 = engine
        .store_mut()
        .events(run)
        .unwrap()
        .into_iter()
        .filter(|e| e.kind == "task.rework_reset")
        .count();

    engine.rework(root_id, "第二次", &mut report).unwrap();
    let n2 = engine
        .store_mut()
        .events(run)
        .unwrap()
        .into_iter()
        .filter(|e| e.kind == "task.rework_reset")
        .count();
    assert_eq!(n1, n2, "已重置的任务不应重复记事件");
}

#[test]
fn rework_does_not_reuse_attempt() {
    let root = TaskSpec::new("root", "dev", Access::Read);
    let root_id = root.id;
    let plan = Plan {
        objective: "o".into(),
        workflow: "w".into(),
        workflow_version: 1,
        tasks: vec![root],
        max_parallel: 1,
    };
    let (mut store, run) = setup(plan);
    let mut engine = Engine::new(&mut store, run).unwrap();
    engine.approve_plan().unwrap();
    engine
        .set_task_state_stub(root_id, TaskState::Running)
        .unwrap();
    let before = engine.store_mut().begin_execution(run, root_id).unwrap();

    let mut report = engine.empty_report();
    engine.rework(root_id, "重新执行", &mut report).unwrap();
    engine
        .set_task_state_stub(root_id, TaskState::Running)
        .unwrap();
    let after = engine.store_mut().begin_execution(run, root_id).unwrap();

    assert!(
        after.attempt > before.attempt,
        "返工后的执行不得复用旧 attempt: before={before:?}, after={after:?}"
    );
}

/// 端到端：失败任务有 reject_to 时，走上游返工而不是自身重试。
#[test]
fn failed_task_with_reject_to_triggers_rework() {
    let root = TaskSpec::new("root", "dev", Access::Read);
    let root_id = root.id;
    let mut child = TaskSpec::new("child", "dev", Access::Read)
        .depends_on(root_id)
        .gate(Gate::ArtifactRequired {
            kind: "never".into(),
        });
    child.reject_to = Some(root_id);
    child.max_reworks = 2;

    let plan = Plan {
        objective: "o".into(),
        workflow: "w".into(),
        workflow_version: 1,
        tasks: vec![root, child],
        max_parallel: 1,
    };
    let (mut store, run) = setup(plan);

    let mut exec = ScriptedExecutor::new();
    let mut engine = Engine::new(&mut store, run).unwrap();
    engine.approve_plan().unwrap();
    engine.step(&mut exec).unwrap(); // root 完成
    let report = engine.step(&mut exec).unwrap(); // child 失败 -> 返工

    let rework_events: Vec<_> = engine
        .store_mut()
        .events(run)
        .unwrap()
        .into_iter()
        .filter(|e| e.kind == "rework.applied")
        .collect();
    assert!(!rework_events.is_empty(), "应触发返工: {report:?}");

    // root 被重置为 Pending（等待重跑）
    assert_eq!(
        engine.store_mut().task_state(run, root_id).unwrap(),
        Some(TaskState::Pending)
    );
}
