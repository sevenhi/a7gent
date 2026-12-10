use super::*;
use crate::domain::{Access, RunState};
use crate::executor::{ExecError, Executor, ExecutorFactory, TaskOutcome, UpstreamInput};
use crate::plan::{Plan, TaskSpec};
use crate::runtime::{Activity, ProcessEvent};
use crate::store::Store;
use std::time::{Duration, Instant};

struct EventFactory {
    events: usize,
    delay: Duration,
}

struct EventExec {
    events: usize,
    delay: Duration,
}

impl Executor for EventExec {
    fn execute_task(
        &mut self,
        task: &TaskSpec,
        _upstream: &[UpstreamInput],
        sink: &mut dyn crate::runtime::ProcessSink,
    ) -> Result<TaskOutcome, ExecError> {
        for seq in 0..self.events {
            sink.on_event(
                task.id,
                &ProcessEvent::new(seq as u64, Activity::Responding, format!("activity-{seq}")),
            );
        }
        if !self.delay.is_zero() {
            std::thread::sleep(self.delay);
        }
        Ok(TaskOutcome::default())
    }
}

impl ExecutorFactory for EventFactory {
    fn create(&self, _task: &TaskSpec) -> Box<dyn Executor + Send> {
        Box::new(EventExec {
            events: self.events,
            delay: self.delay,
        })
    }
}

fn plan_with_single_agent() -> Plan {
    Plan {
        objective: "o".into(),
        workflow: "w".into(),
        workflow_version: 1,
        tasks: vec![TaskSpec::new("agent", "dev", Access::Read)],
        max_parallel: 1,
    }
}

fn create_run(store: &mut Store, plan: &Plan) -> crate::domain::RunId {
    let run = crate::domain::RunId::new();
    store.create_run(run, plan, RunState::Draft).unwrap();
    run
}

/// D7：并行执行线程的事件经驱动线程唯一落库，不在 settle 再写一遍。
#[test]
fn parallel_events_are_written_exactly_once() {
    let mut store = Store::open_in_memory().unwrap();
    let plan = plan_with_single_agent();
    let run = create_run(&mut store, &plan);
    {
        let mut engine = Engine::new(&mut store, run).unwrap();
        engine.approve_plan().unwrap();
        let factory = EventFactory {
            events: 2,
            delay: Duration::ZERO,
        };
        let mut sink = crate::runtime::NoopSink;
        engine.step_parallel(&factory, &mut sink, 1).unwrap();
    }

    let activity = store
        .events(run)
        .unwrap()
        .into_iter()
        .filter(|event| event.kind == "task.activity")
        .count();
    assert_eq!(activity, 2, "过程事件应恰好落库一次");
}

/// E4-5：运行中第二连接能从同一 db 读到已落库的活动（20ms 醒隙 drain）。
#[test]
fn second_connection_reads_mid_run_activity() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("a7.db");
    let plan = plan_with_single_agent();
    let run = {
        let mut store = Store::open(&db).unwrap();
        create_run(&mut store, &plan)
    };

    let factory = EventFactory {
        events: 1,
        delay: Duration::from_millis(800),
    };
    let drive = std::thread::spawn({
        let db = db.clone();
        move || {
            let mut store = Store::open(&db).unwrap();
            let mut engine = Engine::new(&mut store, run).unwrap();
            engine.approve_plan().unwrap();
            let mut sink = crate::runtime::NoopSink;
            engine.step_parallel(&factory, &mut sink, 1).unwrap();
        }
    });

    let reader = Store::open(&db).unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut observed = 0usize;
    while Instant::now() < deadline {
        observed = reader
            .events(run)
            .unwrap()
            .into_iter()
            .filter(|event| event.kind == "task.activity")
            .count();
        if observed > 0 {
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(observed > 0, "运行中第二连接应能在 5 秒内读到活动事件");
    drive.join().expect("驱动线程应正常结束");
}
