use super::*;
use crate::domain::{Access, RunState, TaskState};
use crate::executor::ScriptedExecutor;
use crate::plan::{Gate, Plan, TaskSpec};
use crate::store::Store;

fn plan_one() -> Plan {
    Plan {
        objective: "o".into(),
        workflow: "w".into(),
        workflow_version: 1,
        tasks: vec![
            TaskSpec::new("t", "dev", Access::Read).gate(Gate::ArtifactRequired {
                kind: "report".into(),
            }),
        ],
        max_parallel: 1,
    }
}

/// 到期派发一次，返回 ExecutionId（通过 engine 内部 store）。
fn dispatch(engine: &mut Engine<'_>, run: RunId, task: TaskId) -> crate::domain::ExecutionId {
    let store = engine.store_mut();
    store
        .transition_task_atomic_stub(run, task, TaskState::Ready)
        .unwrap();
    store
        .transition_task_atomic_stub(run, task, TaskState::Running)
        .unwrap();
    store.begin_execution(run, task).unwrap()
}

/// 关键验收：过期执行代的提交被引擎拒绝，且状态不被覆盖。
#[test]
fn engine_commit_respects_fence() {
    let mut store = Store::open_in_memory().unwrap();
    let plan = plan_one();
    let run = RunId::new();
    store.create_run(run, &plan, RunState::Draft).unwrap();
    let task = plan.tasks[0].id;

    let mut engine = Engine::new(&mut store, run).unwrap();
    engine.approve_plan().unwrap();

    let exec1 = dispatch(&mut engine, run, task);

    // 模拟"期间被重试"：回 Pending，再派发一次
    engine
        .store_mut()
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
    let _exec2 = dispatch(&mut engine, run, task);

    // exec1 已过期：提交必须被拒
    let mut report = engine.empty_report();
    let accepted = engine
        .commit_task(
            &exec1,
            TaskState::Succeeded,
            &crate::domain::AgentEvidence::default(),
            &crate::domain::AgentEvidence::default(),
            &[],
            "迟到的成功",
            &mut report,
        )
        .unwrap();
    assert!(!accepted, "过期执行代的提交必须被引擎拒绝");
    assert_ne!(
        engine.store_mut().task_state(run, task).unwrap(),
        Some(TaskState::Succeeded)
    );

    let rejected = engine
        .store_mut()
        .events(run)
        .unwrap()
        .into_iter()
        .any(|e| e.kind == "execution.rejected");
    assert!(rejected, "被拒绝的提交必须写事件");
}

/// 正常路径：代次匹配时提交成功。
#[test]
fn engine_commit_succeeds_on_matching_execution() {
    let mut store = Store::open_in_memory().unwrap();
    let plan = plan_one();
    let run = RunId::new();
    store.create_run(run, &plan, RunState::Draft).unwrap();
    let task = plan.tasks[0].id;

    let mut engine = Engine::new(&mut store, run).unwrap();
    engine.approve_plan().unwrap();
    let exec = dispatch(&mut engine, run, task);

    let mut report = engine.empty_report();
    let ok = engine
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
    assert!(ok);
    assert_eq!(
        engine.store_mut().task_state(run, task).unwrap(),
        Some(TaskState::Succeeded)
    );
}

/// 真实 `step` 链路走栅栏后仍能正常完成。
#[test]
fn step_pipeline_uses_fence() {
    let mut store = Store::open_in_memory().unwrap();
    let plan = plan_one();
    let run = RunId::new();
    store.create_run(run, &plan, RunState::Draft).unwrap();

    let mut engine = Engine::new(&mut store, run).unwrap();
    engine.approve_plan().unwrap();
    let mut exec = ScriptedExecutor::new().with("t", crate::executor::outcome().artifact("report"));
    let report = engine.step(&mut exec).unwrap();
    assert_eq!(report.succeeded.len(), 1, "{report:?}");
    assert_eq!(
        engine.run_state().unwrap(),
        Some(RunState::Reviewing),
        "{:?}",
        report.run_state
    );
}
