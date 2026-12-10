use super::*;
use crate::domain::{Access, CheckSource, RunState, TaskState};
use crate::executor::{ExecError, Executor, ExecutorFactory, TaskOutcome};
use crate::plan::{Gate, Plan, TaskSpec};
use crate::store::Store;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

/// 记录被调用次数的执行器：用来证明 Script 节点**没有**走 Agent。
struct CountingExec {
    calls: Arc<AtomicUsize>,
}
impl Executor for CountingExec {
    fn execute_task(
        &mut self,
        _t: &TaskSpec,
        _upstream: &[UpstreamInput],
        _sink: &mut dyn crate::runtime::ProcessSink,
    ) -> Result<TaskOutcome, ExecError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(TaskOutcome::default())
    }
}

struct CountingFactory {
    calls: Arc<AtomicUsize>,
}
impl ExecutorFactory for CountingFactory {
    fn create(&self, _task: &crate::plan::TaskSpec) -> Box<dyn Executor + Send> {
        Box::new(CountingExec {
            calls: self.calls.clone(),
        })
    }
}

fn workspace() -> tempfile::TempDir {
    let d = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(d.path().join("out")).unwrap();
    d
}

/// M7 核心：Script 节点由引擎执行，**不调用 Agent**。
#[test]
fn script_node_does_not_invoke_agent() {
    let calls = Arc::new(AtomicUsize::new(0));
    let mut exec = CountingExec {
        calls: calls.clone(),
    };

    let plan = Plan {
        objective: "o".into(),
        workflow: "w".into(),
        workflow_version: 1,
        tasks: vec![TaskSpec::new("build", "dev", Access::Write)
            .script("echo built > out/r.txt", &["out/r.txt"])],
        max_parallel: 1,
    };
    let mut store = Store::open_in_memory().unwrap();
    let run = RunId::new();
    store.create_run(run, &plan, RunState::Draft).unwrap();

    let ws = workspace();
    let report = {
        let mut engine = Engine::new(&mut store, run)
            .unwrap()
            .with_workspace(ws.path());
        engine.approve_plan().unwrap();
        engine.step(&mut exec).unwrap()
    };

    assert_eq!(report.succeeded.len(), 1, "{report:?}");
    assert_eq!(
        calls.load(Ordering::SeqCst),
        0,
        "Script 节点必须不调用 Agent"
    );
    assert_eq!(engine_run_state(&mut store, run), Some(RunState::Reviewing));
}

#[test]
fn parallel_script_node_runs_in_engine_and_emits_engine_evidence() {
    let calls = Arc::new(AtomicUsize::new(0));
    let factory = CountingFactory {
        calls: calls.clone(),
    };
    let plan = Plan {
        objective: "o".into(),
        workflow: "w".into(),
        workflow_version: 1,
        tasks: vec![TaskSpec::new("build", "dev", Access::Write)
            .script("echo built > out/r.txt", &["out/r.txt"])],
        max_parallel: 1,
    };
    let mut store = Store::open_in_memory().unwrap();
    let run = RunId::new();
    store.create_run(run, &plan, RunState::Draft).unwrap();
    let task = plan.tasks[0].id;

    let ws = workspace();
    let report = {
        let mut engine = Engine::new(&mut store, run)
            .unwrap()
            .with_workspace(ws.path());
        engine.approve_plan().unwrap();
        engine
            .step_parallel(&factory, &mut crate::runtime::NoopSink, 2)
            .unwrap()
    };

    assert_eq!(report.succeeded, vec![task], "{report:?}");
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    let evidence = store.evidence(run, task).unwrap();
    let script_check = evidence
        .checks
        .iter()
        .find(|check| check.check_id == "script")
        .unwrap();
    assert!(script_check.passed);
    assert_eq!(script_check.source, CheckSource::Engine);
    assert_eq!(script_check.attempt, 1);
    assert!(ws.path().join("out/r.txt").is_file());
}

fn engine_run_state(store: &mut Store, run: RunId) -> Option<RunState> {
    store.run_state(run).unwrap()
}

/// 脚本非零退出 -> 任务失败。
#[test]
fn failing_script_fails_the_task() {
    let plan = Plan {
        objective: "o".into(),
        workflow: "w".into(),
        workflow_version: 1,
        tasks: vec![TaskSpec::new("t", "dev", Access::Read).script("exit 3", &[])],
        max_parallel: 1,
    };
    let mut store = Store::open_in_memory().unwrap();
    let run = RunId::new();
    store.create_run(run, &plan, RunState::Draft).unwrap();
    let task = plan.tasks[0].id;
    let ws = workspace();

    let report = {
        let mut engine = Engine::new(&mut store, run)
            .unwrap()
            .with_workspace(ws.path());
        engine.approve_plan().unwrap();
        let mut exec = CountingExec {
            calls: Arc::new(AtomicUsize::new(0)),
        };
        engine.step(&mut exec).unwrap()
    };
    assert!(report.succeeded.is_empty());
    assert_eq!(
        store.task_state(run, task).unwrap(),
        Some(TaskState::Failed)
    );
}

/// 声明的产出缺失 -> 任务失败（即使命令成功）。
#[test]
fn missing_declared_output_fails_the_task() {
    let plan = Plan {
        objective: "o".into(),
        workflow: "w".into(),
        workflow_version: 1,
        tasks: vec![TaskSpec::new("t", "dev", Access::Read).script("exit 0", &["out/never.txt"])],
        max_parallel: 1,
    };
    let mut store = Store::open_in_memory().unwrap();
    let run = RunId::new();
    store.create_run(run, &plan, RunState::Draft).unwrap();
    let ws = workspace();

    let report = {
        let mut engine = Engine::new(&mut store, run)
            .unwrap()
            .with_workspace(ws.path());
        engine.approve_plan().unwrap();
        let mut exec = CountingExec {
            calls: Arc::new(AtomicUsize::new(0)),
        };
        engine.step(&mut exec).unwrap()
    };
    assert!(
        report.succeeded.is_empty(),
        "缺失声明产出不应算成功: {report:?}"
    );
}

/// 脚本节点也要走门禁：可以要求额外产物。
#[test]
fn script_node_still_honours_gates() {
    let plan = Plan {
        objective: "o".into(),
        workflow: "w".into(),
        workflow_version: 1,
        tasks: vec![TaskSpec::new("t", "dev", Access::Read)
            .script("exit 0", &[])
            .gate(Gate::ArtifactRequired {
                kind: "report".into(),
            })],
        max_parallel: 1,
    };
    let mut store = Store::open_in_memory().unwrap();
    let run = RunId::new();
    store.create_run(run, &plan, RunState::Draft).unwrap();
    let ws = workspace();

    let report = {
        let mut engine = Engine::new(&mut store, run)
            .unwrap()
            .with_workspace(ws.path());
        engine.approve_plan().unwrap();
        let mut exec = CountingExec {
            calls: Arc::new(AtomicUsize::new(0)),
        };
        engine.step(&mut exec).unwrap()
    };
    assert!(
        report.succeeded.is_empty(),
        "缺少 report 产物时不应成功: {report:?}"
    );
}

/// 空脚本被计划校验拒绝。
#[test]
fn empty_script_is_rejected() {
    let plan = Plan {
        objective: "o".into(),
        workflow: "w".into(),
        workflow_version: 1,
        tasks: vec![TaskSpec::new("t", "dev", Access::Read).script("   ", &[])],
        max_parallel: 1,
    };
    let err = plan.validate().unwrap_err().to_string();
    assert!(err.contains("脚本为空"), "{err}");
}
