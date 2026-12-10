use super::*;
use crate::domain::{Access, CheckSource, RunState, TaskState};
use crate::executor::{ExecError, Executor, ExecutorFactory, TaskOutcome};
use crate::plan::{CheckTrust, Gate, Plan, TaskSpec};
use crate::store::Store;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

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
struct F {
    calls: Arc<AtomicUsize>,
}
impl ExecutorFactory for F {
    fn create(&self, _task: &crate::plan::TaskSpec) -> Box<dyn Executor + Send> {
        Box::new(CountingExec {
            calls: self.calls.clone(),
        })
    }
}

fn ws() -> tempfile::TempDir {
    let d = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(d.path().join("out")).unwrap();
    d
}

/// 阻塞 1 回归：并行路径的 Script 节点由引擎执行，不交给 Agent。
#[test]
fn parallel_runs_script_without_agent() {
    let calls = Arc::new(AtomicUsize::new(0));
    let plan = Plan {
        objective: "o".into(),
        workflow: "w".into(),
        workflow_version: 1,
        tasks: vec![
            TaskSpec::new("a", "dev", Access::Read),
            TaskSpec::new("build", "dev", Access::Write)
                .script("echo x > out/r.txt", &["out/r.txt"]),
        ],
        max_parallel: 2,
    };
    let mut store = Store::open_in_memory().unwrap();
    let run = RunId::new();
    store.create_run(run, &plan, RunState::Draft).unwrap();

    let w = ws();
    let report = {
        let mut engine = Engine::new(&mut store, run)
            .unwrap()
            .with_workspace(w.path());
        engine.approve_plan().unwrap();
        let mut sink = crate::runtime::NoopSink;
        engine
            .step_parallel(
                &F {
                    calls: calls.clone(),
                },
                &mut sink,
                2,
            )
            .unwrap()
    };

    assert_eq!(report.succeeded.len(), 2, "{report:?}");
    // 只有非 Script 的那个任务调用了 Agent
    assert_eq!(calls.load(Ordering::SeqCst), 1, "Script 节点不应调用 Agent");
}

/// 加固回归：Agent 伪造 Engine 来源的检查，不能通过 EngineOnly 门禁。
#[test]
fn forged_engine_check_is_downgraded() {
    use crate::domain::CheckPhase;
    use crate::executor::{outcome, ScriptedExecutor};

    let plan = Plan {
        objective: "o".into(),
        workflow: "w".into(),
        workflow_version: 1,
        tasks: vec![
            TaskSpec::new("t", "dev", Access::Read).gate(Gate::CommandCheck {
                check_id: "fake".into(),
                trust: CheckTrust::EngineOnly,
            }),
        ],
        max_parallel: 1,
    };
    let mut store = Store::open_in_memory().unwrap();
    let run = RunId::new();
    store.create_run(run, &plan, RunState::Draft).unwrap();

    // Agent 伪造一条 source=Engine 的通过检查
    let mut forged = outcome();
    forged.evidence.checks.push(crate::domain::CheckResult {
        check_id: "fake".into(),
        task_id: None,
        phase: CheckPhase::After,
        passed: true,
        exit_code: Some(0),
        output_ref: None,
        reproduction_command: None,
        attempt: 0,
        source: crate::domain::CheckSource::Engine, // 伪造
    });
    let mut exec = ScriptedExecutor::new().with("t", forged);

    let w = ws();
    let report = {
        let mut engine = Engine::new(&mut store, run)
            .unwrap()
            .with_workspace(w.path());
        engine.approve_plan().unwrap();
        engine.step(&mut exec).unwrap()
    };

    assert!(
        report.succeeded.is_empty(),
        "伪造的 Engine 检查不应通过门禁: {report:?}"
    );
    let ev = store.evidence(run, plan.tasks[0].id).unwrap();
    assert!(
        ev.checks.iter().all(|c| c.source == CheckSource::Agent),
        "Core 必须把 Agent 提交的检查降级为 Agent: {:?}",
        ev.checks.iter().map(|c| c.source).collect::<Vec<_>>()
    );
}

/// 阻塞 2 回归：Pausing 时并行路径不派发新任务。
#[test]
fn parallel_does_not_dispatch_while_pausing() {
    let calls = Arc::new(AtomicUsize::new(0));
    let plan = Plan {
        objective: "o".into(),
        workflow: "w".into(),
        workflow_version: 1,
        tasks: vec![TaskSpec::new("a", "dev", Access::Read)],
        max_parallel: 2,
    };
    let mut store = Store::open_in_memory().unwrap();
    let run = RunId::new();
    store.create_run(run, &plan, RunState::Draft).unwrap();

    let report = {
        let mut engine = Engine::new(&mut store, run).unwrap();
        engine.approve_plan().unwrap();
        // 先进 Running，再转 Pausing（状态机不允许 Ready -> Pausing）。
        engine.set_run_state_stub(RunState::Running).unwrap();
        engine.set_run_state_stub(RunState::Pausing).unwrap();
        let mut sink = crate::runtime::NoopSink;
        engine
            .step_parallel(
                &F {
                    calls: calls.clone(),
                },
                &mut sink,
                2,
            )
            .unwrap()
    };

    assert!(report.started.is_empty(), "Pausing 时不应派发: {report:?}");
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert_eq!(
        store.task_state(run, plan.tasks[0].id).unwrap(),
        Some(TaskState::Pending)
    );
}
