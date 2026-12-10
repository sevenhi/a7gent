use super::*;
use crate::domain::Access;
use crate::executor::{outcome, ExecError, MailboxReceiver, TaskOutcome};
use crate::plan::{Gate, TaskSpec};
use crate::runtime::ProcessSink;
use std::sync::mpsc;
use std::time::Duration;

fn setup() -> (Store, RunId, TaskId) {
    let task = TaskSpec::new("t", "dev", Access::Read).gate(Gate::ArtifactRequired {
        kind: "report".into(),
    });
    let task_id = task.id;
    let plan = Plan {
        objective: "o".into(),
        workflow: "w".into(),
        workflow_version: 1,
        tasks: vec![task],
        max_parallel: 1,
    };
    let mut store = Store::open_in_memory().unwrap();
    let run_id = RunId::new();
    store.create_run(run_id, &plan, RunState::Draft).unwrap();
    (store, run_id, task_id)
}

struct CaptureExecutor {
    captured: mpsc::Sender<Vec<UpstreamInput>>,
    outcome: TaskOutcome,
}

impl Executor for CaptureExecutor {
    fn execute_task(
        &mut self,
        _task: &TaskSpec,
        upstream: &[UpstreamInput],
        _sink: &mut dyn crate::runtime::ProcessSink,
    ) -> Result<TaskOutcome, ExecError> {
        self.captured.send(upstream.to_vec()).unwrap();
        Ok(self.outcome.clone())
    }
}

#[test]
fn unsupported_executor_queues_message() {
    let (mut store, run_id, task_id) = setup();
    let mut engine = Engine::new(&mut store, run_id).unwrap();
    let delivery = engine.send_mailbox(task_id, "补充约束").unwrap();
    assert!(!delivery.delivered);
    assert!(delivery.queued);
    let messages = engine.store.peek_mailbox(run_id, task_id).unwrap();
    assert_eq!(messages.len(), 1);
    assert_eq!(messages[0].text, "补充约束");
    assert_eq!(messages[0].delivered_at, None);
}

#[test]
fn queued_messages_are_prefix_input_and_success_clears_queue() {
    let (mut store, run_id, task_id) = setup();
    let (captured, received) = mpsc::channel();
    {
        let mut engine = Engine::new(&mut store, run_id).unwrap();
        engine.send_mailbox(task_id, "补充约束").unwrap();
        engine.approve_plan().unwrap();
        let mut executor = CaptureExecutor {
            captured,
            outcome: outcome().artifact("report"),
        };
        engine.step(&mut executor).unwrap();
    }
    let input = received.recv().unwrap();
    assert_eq!(input[0].role, "user");
    assert_eq!(input[0].artifacts[0].1, "补充约束");
    assert_eq!(
        store.task_state(run_id, task_id).unwrap(),
        Some(TaskState::Succeeded)
    );
    assert!(store.peek_mailbox(run_id, task_id).unwrap().is_empty());
}

/// S0-#6：执行中入队、从未投递的消息不能被成功清理误删。
#[test]
fn undelivered_message_survives_task_success() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("a7.db");
    let task = TaskSpec::new("t", "dev", Access::Read).gate(Gate::ArtifactRequired {
        kind: "report".into(),
    });
    let task_id = task.id;
    let plan = Plan {
        objective: "o".into(),
        workflow: "w".into(),
        workflow_version: 1,
        tasks: vec![task],
        max_parallel: 1,
    };
    let run_id = RunId::new();
    let mailbox = MailboxRegistry::default();
    let (ready, started) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let (delivered_tx, _delivered_rx) = mpsc::channel();
    let run_mailbox = mailbox.clone();
    let execution_db = db.clone();
    {
        let mut store = Store::open(&execution_db).unwrap();
        store.create_run(run_id, &plan, RunState::Draft).unwrap();
    }
    let execution = std::thread::spawn(move || {
        let mut store = Store::open(&execution_db).unwrap();
        let mut engine = Engine::new(&mut store, run_id)
            .unwrap()
            .with_mailbox_registry(run_mailbox);
        engine.approve_plan().unwrap();
        let mut executor = LiveMailboxExecutor {
            ready,
            release: release_rx,
            delivered: delivered_tx,
        };
        engine.step(&mut executor).unwrap();
    });
    started.recv().unwrap();
    // 执行中入队一条消息，但执行器立刻返回，不消费它。
    {
        let mut store = Store::open(&db).unwrap();
        store
            .enqueue_mailbox(run_id, task_id, "执行中补充")
            .unwrap();
    }
    release_tx.send(()).unwrap();
    execution.join().unwrap();
    let store = Store::open(&db).unwrap();
    assert_eq!(
        store.task_state(run_id, task_id).unwrap(),
        Some(TaskState::Succeeded)
    );
    let pending = store.peek_mailbox(run_id, task_id).unwrap();
    assert_eq!(
        pending.len(),
        1,
        "未投递的消息必须保留给下一轮，实际: {pending:?}"
    );
    assert_eq!(pending[0].text, "执行中补充");
}

struct LiveMailboxExecutor {
    ready: mpsc::Sender<()>,
    release: mpsc::Receiver<()>,
    delivered: mpsc::Sender<String>,
}

impl Executor for LiveMailboxExecutor {
    fn execute_task(
        &mut self,
        _task: &TaskSpec,
        _upstream: &[UpstreamInput],
        _sink: &mut dyn crate::runtime::ProcessSink,
    ) -> Result<TaskOutcome, ExecError> {
        unreachable!()
    }

    fn supports_mailbox(&self) -> bool {
        true
    }

    fn deliver_mailbox(&mut self, msg: &str) -> Result<(), ExecError> {
        self.delivered.send(msg.to_string()).unwrap();
        Ok(())
    }

    fn execute_full(
        &mut self,
        _task: &TaskSpec,
        _upstream: &[UpstreamInput],
        _sink: &mut dyn ProcessSink,
        _cancel: &crate::executor::CancelToken,
        mailbox: &MailboxReceiver,
    ) -> Result<TaskOutcome, ExecError> {
        self.ready.send(()).unwrap();
        loop {
            if self.release.try_recv().is_ok() {
                return Ok(outcome().artifact("report"));
            }
            mailbox.recv_timeout(self, Duration::from_millis(5)).ok();
        }
    }
}

#[test]
fn running_supported_executor_receives_mailbox() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("a7.db");
    let task = TaskSpec::new("t", "dev", Access::Read).gate(Gate::ArtifactRequired {
        kind: "report".into(),
    });
    let task_id = task.id;
    let plan = Plan {
        objective: "o".into(),
        workflow: "w".into(),
        workflow_version: 1,
        tasks: vec![task],
        max_parallel: 1,
    };
    let run_id = RunId::new();
    let mailbox = MailboxRegistry::default();
    let (ready, started) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let (delivered_tx, delivered_rx) = mpsc::channel();
    let run_mailbox = mailbox.clone();
    let execution_db = db.clone();
    {
        let mut store = Store::open(&execution_db).unwrap();
        store.create_run(run_id, &plan, RunState::Draft).unwrap();
    }
    let execution = std::thread::spawn(move || {
        let mut store = Store::open(&execution_db).unwrap();
        let mut engine = Engine::new(&mut store, run_id)
            .unwrap()
            .with_mailbox_registry(run_mailbox);
        engine.approve_plan().unwrap();
        let mut executor = LiveMailboxExecutor {
            ready,
            release: release_rx,
            delivered: delivered_tx,
        };
        engine.step(&mut executor).unwrap();
    });
    started.recv().unwrap();
    let mut store = Store::open(&db).unwrap();
    let delivery =
        crate::control::send_mailbox(&mut store, run_id, task_id, "运行中补充", &mailbox).unwrap();
    assert!(delivery.delivered);
    assert!(delivery.queued);
    assert_eq!(delivered_rx.recv().unwrap(), "运行中补充");
    release_tx.send(()).unwrap();
    execution.join().unwrap();
    assert!(store.peek_mailbox(run_id, task_id).unwrap().is_empty());
}

#[test]
fn failed_task_keeps_queued_messages() {
    let (mut store, run_id, task_id) = setup();
    store
        .transition_task_atomic_stub(run_id, task_id, TaskState::Running)
        .unwrap();
    let mut engine = Engine::new(&mut store, run_id).unwrap();
    let delivery = engine.send_mailbox(task_id, "失败后保留").unwrap();
    assert!(!delivery.delivered);
    engine
        .store
        .transition_task_atomic_stub(run_id, task_id, TaskState::Failed)
        .unwrap();
    assert_eq!(engine.store.peek_mailbox(run_id, task_id).unwrap().len(), 1);
}
