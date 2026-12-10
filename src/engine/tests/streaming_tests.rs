use super::*;
use crate::domain::{Access, RunState, TaskState};
use crate::executor::{
    CancelToken, ExecError, Executor, ExecutorFactory, TaskOutcome, UpstreamInput,
};
use crate::plan::{Gate, Plan, TaskSpec};
use crate::store::Store;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// 慢执行器：每 10ms 检查一次取消信号，被取消就返回。
struct SlowCancelable {
    cancelled_observed: Arc<AtomicBool>,
    slow_work: Duration,
}

impl Executor for SlowCancelable {
    fn execute_task(
        &mut self,
        _t: &TaskSpec,
        _upstream: &[UpstreamInput],
        _sink: &mut dyn crate::runtime::ProcessSink,
    ) -> Result<TaskOutcome, ExecError> {
        Ok(TaskOutcome::default())
    }
    fn execute_full(
        &mut self,
        t: &TaskSpec,
        _u: &[UpstreamInput],
        _s: &mut dyn crate::runtime::ProcessSink,
        cancel: &CancelToken,
        _m: &crate::executor::MailboxReceiver,
    ) -> Result<TaskOutcome, ExecError> {
        // 非 "slow" 任务立即返回。
        if t.title != "slow" {
            return Ok(TaskOutcome::default());
        }
        let started = Instant::now();
        while started.elapsed() < self.slow_work {
            if cancel.is_cancelled() {
                self.cancelled_observed.store(true, Ordering::SeqCst);
                return Err(ExecError("已取消".into()));
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        Ok(TaskOutcome::default())
    }
}

struct F {
    cancelled: Arc<AtomicBool>,
    work: Duration,
}
impl ExecutorFactory for F {
    fn create(&self, _task: &crate::plan::TaskSpec) -> Box<dyn Executor + Send> {
        Box::new(SlowCancelable {
            cancelled_observed: self.cancelled.clone(),
            // 只有 "slow" 真的慢；其余任务立即完成，
            // 这样测的是"返工触发取消"，而不是被 root 的耗时干扰。
            slow_work: self.work,
        })
    }
}

/// S0-#9：终态 Run 拒绝返工。
#[test]
fn terminal_run_rejects_rework() {
    let store = Store::open_in_memory().unwrap();
    let mut store = store;
    let run = RunId::new();
    let mut plan = Plan {
        objective: "o".into(),
        workflow: "w".into(),
        workflow_version: 1,
        tasks: vec![TaskSpec::new("t", "dev", crate::domain::Access::Read)],
        max_parallel: 1,
    };
    plan.tasks
        .push(TaskSpec::new("d", "dev", crate::domain::Access::Read));
    store.create_run(run, &plan, RunState::Draft).unwrap();
    let mut report = StepReport {
        started: vec![],
        succeeded: vec![],
        failed: vec![],
        skipped: vec![],
        awaiting_human: vec![],
        run_state: RunState::Accepted,
        events: vec![],
    };
    {
        let mut engine = Engine::new(&mut store, run).unwrap();
        engine.set_run_state_stub(RunState::Cancelled).unwrap();
        let err = engine
            .rework(plan.tasks[0].id, "reason", &mut report)
            .unwrap_err();
        assert!(
            err.to_string().contains("终态"),
            "应明确拒绝终态返工: {err}"
        );
    }
}

/// M4 核心：某个任务门禁失败并要求返工时，
/// 仍在跑的兄弟任务应被取消，而不是等它自然跑完。
#[test]
fn rework_cancels_still_running_siblings() {
    let cancelled = Arc::new(AtomicBool::new(false));

    // root -> fast-fail(reject_to=root) 且 root -> slow
    // fast-fail 门禁不通过并打回 root；此时 slow 仍在跑，应被取消。
    let root = TaskSpec::new("root", "dev", Access::Read);
    let root_id = root.id;
    let fast = TaskSpec::new("fast-fail", "dev", Access::Read)
        .depends_on(root_id)
        .gate(Gate::ArtifactRequired {
            kind: "missing".into(),
        });
    let fast = TaskSpec {
        reject_to: Some(root_id),
        ..fast
    };
    let slow = TaskSpec::new("slow", "dev", Access::Read).depends_on(root_id);

    // 顺序敏感：`fast-fail` 必须排在 `slow` 之前，
    // 因为流式回收按计划顺序处理——先判定失败、才能取消仍在跑的 slow。
    let plan = Plan {
        objective: "o".into(),
        workflow: "w".into(),
        workflow_version: 1,
        tasks: vec![root, fast, slow],
        max_parallel: 2,
    };
    plan.validate().unwrap();

    let mut store = Store::open_in_memory().unwrap();
    let run = RunId::new();
    store.create_run(run, &plan, RunState::Draft).unwrap();

    let factory = F {
        cancelled: cancelled.clone(),
        work: Duration::from_secs(3),
    };

    let mut engine = Engine::new(&mut store, run).unwrap();
    engine.approve_plan().unwrap();
    let mut sink = crate::runtime::NoopSink;

    // 第一轮：root 完成（慢执行器 3s，但 root 只有一个）
    // 为了聚焦时序，让 root 也慢一点也没关系——关键是第二轮。
    let started = Instant::now();
    engine.step_parallel(&factory, &mut sink, 2).unwrap();
    engine.step_parallel(&factory, &mut sink, 2).unwrap();
    let elapsed = started.elapsed();

    // 若等慢任务跑完，第二轮需要 3 秒；取消生效应显著更短。
    assert!(
        elapsed < Duration::from_secs(3),
        "返工应取消慢兄弟，实际 {elapsed:?}"
    );
    assert!(cancelled.load(Ordering::SeqCst), "慢任务应观察到取消信号");
}

#[test]
fn parallel_deadline_fails_unfinished_tasks() {
    struct BlockingFactory {
        release: Arc<AtomicBool>,
    }
    struct BlockingExecutor {
        release: Arc<AtomicBool>,
    }
    impl Executor for BlockingExecutor {
        fn execute_task(
            &mut self,
            _task: &TaskSpec,
            _upstream: &[UpstreamInput],
            _sink: &mut dyn crate::runtime::ProcessSink,
        ) -> Result<TaskOutcome, ExecError> {
            while !self.release.load(Ordering::SeqCst) {
                std::thread::sleep(Duration::from_millis(5));
            }
            Ok(TaskOutcome::default())
        }
    }
    impl ExecutorFactory for BlockingFactory {
        fn create(&self, _task: &crate::plan::TaskSpec) -> Box<dyn Executor + Send> {
            Box::new(BlockingExecutor {
                release: self.release.clone(),
            })
        }
    }

    let task = TaskSpec::new("slow", "dev", Access::Read);
    let task_id = task.id;
    let plan = Plan {
        objective: "o".into(),
        workflow: "w".into(),
        workflow_version: 1,
        tasks: vec![task],
        max_parallel: 1,
    };
    let mut store = Store::open_in_memory().unwrap();
    let run = RunId::new();
    store.create_run(run, &plan, RunState::Draft).unwrap();
    let mut now = 0;
    let release = Arc::new(AtomicBool::new(false));
    let release_later = release.clone();
    let releaser = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(100));
        release_later.store(true, Ordering::SeqCst);
    });
    let report = {
        let mut engine = Engine::new(&mut store, run).unwrap();
        engine.clock = Box::new(move || {
            now += 600_001;
            now
        });
        engine.approve_plan().unwrap();
        engine
            .step_parallel_with_deadline(
                &BlockingFactory { release },
                &mut crate::runtime::NoopSink,
                1,
                600_000,
                None,
            )
            .unwrap()
    };
    releaser.join().unwrap();
    assert_eq!(report.failed.len(), 1, "{report:?}");
    assert_eq!(
        store.task_state(run, task_id).unwrap(),
        Some(TaskState::Failed)
    );
    assert_eq!(store.run_state(run).unwrap(), Some(RunState::Failed));
    assert!(store
        .events(run)
        .unwrap()
        .into_iter()
        .any(|event| event.kind == "task.state_changed"
            && event.payload["reason"] == "并行执行超过 600 秒，未返回结果"));
}

#[test]
fn parallel_deadline_cancels_and_joins_workers() {
    struct BlockingFactory {
        release: Arc<AtomicBool>,
        cancelled: Arc<std::sync::atomic::AtomicUsize>,
        finished: Arc<std::sync::atomic::AtomicUsize>,
    }
    struct BlockingExecutor {
        release: Arc<AtomicBool>,
        cancelled: Arc<std::sync::atomic::AtomicUsize>,
        finished: Arc<std::sync::atomic::AtomicUsize>,
    }
    impl Executor for BlockingExecutor {
        fn execute_task(
            &mut self,
            _task: &TaskSpec,
            _upstream: &[UpstreamInput],
            _sink: &mut dyn crate::runtime::ProcessSink,
        ) -> Result<TaskOutcome, ExecError> {
            while !self.release.load(Ordering::SeqCst) {
                std::thread::sleep(Duration::from_millis(5));
            }
            Ok(TaskOutcome::default())
        }
        fn execute_full(
            &mut self,
            _task: &TaskSpec,
            _upstream: &[UpstreamInput],
            _sink: &mut dyn crate::runtime::ProcessSink,
            cancel: &CancelToken,
            _mailbox: &crate::executor::MailboxReceiver,
        ) -> Result<TaskOutcome, ExecError> {
            loop {
                if cancel.is_cancelled() {
                    self.cancelled.fetch_add(1, Ordering::SeqCst);
                    self.finished.fetch_add(1, Ordering::SeqCst);
                    return Err(ExecError("已取消".into()));
                }
                if self.release.load(Ordering::SeqCst) {
                    self.finished.fetch_add(1, Ordering::SeqCst);
                    return Ok(TaskOutcome::default());
                }
                std::thread::sleep(Duration::from_millis(5));
            }
        }
    }
    impl ExecutorFactory for BlockingFactory {
        fn create(&self, _task: &crate::plan::TaskSpec) -> Box<dyn Executor + Send> {
            Box::new(BlockingExecutor {
                release: self.release.clone(),
                cancelled: self.cancelled.clone(),
                finished: self.finished.clone(),
            })
        }
    }

    let tasks = vec![
        TaskSpec::new("slow-a", "dev", Access::Read),
        TaskSpec::new("slow-b", "dev", Access::Read),
    ];
    let task_ids = tasks.iter().map(|task| task.id).collect::<Vec<_>>();
    let plan = Plan {
        objective: "o".into(),
        workflow: "w".into(),
        workflow_version: 1,
        tasks,
        max_parallel: 2,
    };
    let mut store = Store::open_in_memory().unwrap();
    let run = RunId::new();
    store.create_run(run, &plan, RunState::Draft).unwrap();
    let mut now = 0;
    let release = Arc::new(AtomicBool::new(false));
    let release_watchdog = release.clone();
    let watchdog = std::thread::spawn(move || {
        // 失败兜底：若取消没有生效，最多 2 秒后释放，避免测试永久挂住。
        std::thread::sleep(Duration::from_secs(2));
        release_watchdog.store(true, Ordering::SeqCst);
    });
    let cancelled = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let finished = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let report = {
        let mut engine = Engine::new(&mut store, run).unwrap();
        engine.clock = Box::new(move || {
            now += 600_001;
            now
        });
        engine.approve_plan().unwrap();
        engine
            .step_parallel_with_deadline(
                &BlockingFactory {
                    release,
                    cancelled: cancelled.clone(),
                    finished: finished.clone(),
                },
                &mut crate::runtime::NoopSink,
                2,
                600_000,
                None,
            )
            .unwrap()
    };
    watchdog.join().unwrap();
    assert_eq!(report.failed.len(), task_ids.len(), "{report:?}");
    assert_eq!(
        cancelled.load(Ordering::SeqCst),
        task_ids.len(),
        "截止时必须触发取消令牌"
    );
    assert_eq!(
        finished.load(Ordering::SeqCst),
        task_ids.len(),
        "返回前工作线程必须全部退出"
    );
    for task_id in task_ids {
        assert_eq!(
            store.task_state(run, task_id).unwrap(),
            Some(TaskState::Failed)
        );
        assert!(store.events(run).unwrap().into_iter().any(|event| {
            event.task_id == Some(task_id)
                && event.kind == "task.state_changed"
                && event.payload["reason"] == "并行执行超过 600 秒，未返回结果"
        }));
    }
    assert_eq!(store.run_state(run).unwrap(), Some(RunState::Failed));
}

#[test]
fn parallel_deadline_abandons_uncooperative_default_execute_full() {
    struct NeverFactory;
    struct Never;
    impl Executor for Never {
        fn execute_task(
            &mut self,
            _task: &TaskSpec,
            _upstream: &[UpstreamInput],
            _sink: &mut dyn crate::runtime::ProcessSink,
        ) -> Result<TaskOutcome, ExecError> {
            loop {
                std::thread::park();
            }
        }
    }
    impl ExecutorFactory for NeverFactory {
        fn create(&self, _task: &crate::plan::TaskSpec) -> Box<dyn Executor + Send> {
            Box::new(Never)
        }
    }
    let task = TaskSpec::new("uncooperative", "dev", Access::Read);
    let task_id = task.id;
    let plan = Plan {
        objective: "o".into(),
        workflow: "w".into(),
        workflow_version: 1,
        tasks: vec![task],
        max_parallel: 1,
    };
    let mut store = Store::open_in_memory().unwrap();
    let run = RunId::new();
    store.create_run(run, &plan, RunState::Draft).unwrap();
    let mut now = 0;
    let mut engine = Engine::new(&mut store, run).unwrap();
    engine.clock = Box::new(move || {
        now += 600_001;
        now
    });
    engine.approve_plan().unwrap();
    let started = Instant::now();
    let report = engine
        .step_parallel_with_deadline(
            &NeverFactory,
            &mut crate::runtime::NoopSink,
            1,
            600_000,
            None,
        )
        .unwrap();
    assert!(started.elapsed() < Duration::from_secs(5), "不得永久 join");
    assert_eq!(report.run_state, RunState::Failed);
    drop(engine);
    assert_eq!(
        store.task_state(run, task_id).unwrap(),
        Some(TaskState::Failed)
    );
    assert!(store
        .events(run)
        .unwrap()
        .iter()
        .any(|event| { event.kind == "worker.abandoned" && event.task_id == Some(task_id) }));
}

#[test]
fn parallel_deadline_reaps_real_process_tree() {
    struct ProcessFactory(std::path::PathBuf, String);
    impl ExecutorFactory for ProcessFactory {
        fn create(&self, _task: &crate::plan::TaskSpec) -> Box<dyn Executor + Send> {
            let mut exec = crate::runtime::codex_exec::CodexExecExecutor::new(&self.0);
            exec.codex_bin = self.1.clone();
            Box::new(exec)
        }
    }
    let dir = tempfile::tempdir().unwrap();
    let parent_file = dir.path().join("parent.pid");
    let grandchild_file = dir.path().join("grandchild.pid");
    let helper = crate::runtime::test_process::script(
        dir.path(),
        "deadline.sh",
        &format!(
            "echo $$ > '{}'\ntrap '' TERM\nsleep 60 &\necho $! > '{}'\nwhile :; do sleep 1; done",
            parent_file.display(),
            grandchild_file.display()
        ),
    );
    let db = dir.path().join("deadline.db");
    let task = TaskSpec::new("resident", "dev", Access::Read);
    let task_id = task.id;
    let plan = Plan {
        objective: "o".into(),
        workflow: "w".into(),
        workflow_version: 1,
        tasks: vec![task],
        max_parallel: 1,
    };
    let run = RunId::new();
    Store::open(&db)
        .unwrap()
        .create_run(run, &plan, RunState::Draft)
        .unwrap();
    let worker_db = db.clone();
    let worker_dir = dir;
    let mut now = 0;
    let worker = std::thread::spawn(move || {
        let mut store = Store::open(&worker_db).unwrap();
        let mut engine = Engine::new(&mut store, run).unwrap();
        engine.clock = Box::new(move || {
            now += 600_001;
            now
        });
        engine.approve_plan().unwrap();
        let report = engine.step_parallel_with_deadline(
            &ProcessFactory(
                worker_dir.path().to_path_buf(),
                helper.display().to_string(),
            ),
            &mut crate::runtime::NoopSink,
            1,
            600_000,
            None,
        )?;
        drop(engine);
        Ok::<_, EngineError>((report, store.task_state(run, task_id).unwrap()))
    });
    let parent = crate::runtime::test_process::wait_pid(&parent_file, Duration::from_secs(5))
        .expect("父进程未启动");
    let grandchild =
        crate::runtime::test_process::wait_pid(&grandchild_file, Duration::from_secs(5))
            .expect("孙进程未启动");
    assert!(crate::runtime::test_process::alive(parent));
    assert!(crate::runtime::test_process::alive(grandchild));
    let (report, task_state) = worker.join().unwrap().unwrap();
    assert_eq!(report.run_state, RunState::Failed);
    assert!(crate::runtime::test_process::wait_dead(
        parent,
        Duration::from_secs(2)
    ));
    assert!(crate::runtime::test_process::wait_dead(
        grandchild,
        Duration::from_secs(2)
    ));
    assert_eq!(task_state, Some(TaskState::Failed));
}

/// 串行 Script 任务的过程事件必须送达 sink（CLI 依赖它显示脚本进度行）。
#[test]
fn serial_script_event_reaches_sink() {
    let ws = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(ws.path().join("out")).unwrap();
    let task =
        TaskSpec::new("s1", "dev", Access::Write).script("echo built > out/r.txt", &["out/r.txt"]);
    let task_id = task.id;
    let plan = Plan {
        objective: "o".into(),
        workflow: "w".into(),
        workflow_version: 1,
        tasks: vec![task],
        max_parallel: 1,
    };
    let mut store = Store::open_in_memory().unwrap();
    let run = RunId::new();
    store.create_run(run, &plan, RunState::Draft).unwrap();
    let mut engine = Engine::new(&mut store, run)
        .unwrap()
        .with_workspace(ws.path());
    engine.approve_plan().unwrap();
    let mut sink = crate::runtime::CollectingSink::default();
    let mut exec = crate::executor::ScriptedExecutor::new();
    let report = engine.step_with_sink(&mut exec, &mut sink).unwrap();
    assert_eq!(report.succeeded, vec![task_id], "{report:?}");
    let script_events = sink
        .events
        .iter()
        .filter(|(id, event)| *id == task_id && event.summary.contains("脚本: s1"))
        .count();
    assert_eq!(
        script_events, 1,
        "串行 Script 过程事件必须恰好送达一次: {:?}",
        sink.events
    );
}

/// 流式回收不破坏正常并行路径。
#[test]
fn streaming_keeps_normal_completion() {
    let a =
        TaskSpec::new("a", "dev", Access::Read).gate(Gate::ArtifactRequired { kind: "r".into() });
    let b =
        TaskSpec::new("b", "dev", Access::Read).gate(Gate::ArtifactRequired { kind: "r".into() });
    let plan = Plan {
        objective: "o".into(),
        workflow: "w".into(),
        workflow_version: 1,
        tasks: vec![a, b],
        max_parallel: 2,
    };
    let mut store = Store::open_in_memory().unwrap();
    let run = RunId::new();
    store.create_run(run, &plan, RunState::Draft).unwrap();

    struct OkF;
    struct OkE;
    impl Executor for OkE {
        fn execute_task(
            &mut self,
            _t: &TaskSpec,
            _upstream: &[UpstreamInput],
            _sink: &mut dyn crate::runtime::ProcessSink,
        ) -> Result<TaskOutcome, ExecError> {
            let mut o = TaskOutcome::default();
            o.evidence.artifacts.push(crate::domain::Artifact {
                id: crate::domain::ArtifactId::new(),
                task_id: crate::domain::TaskId::default(),
                kind: "r".into(),
                reference: "x".into(),
                attempt: 0,
            });
            Ok(o)
        }
    }
    impl ExecutorFactory for OkF {
        fn create(&self, _task: &crate::plan::TaskSpec) -> Box<dyn Executor + Send> {
            Box::new(OkE)
        }
    }

    let report = {
        let mut engine = Engine::new(&mut store, run).unwrap();
        engine.approve_plan().unwrap();
        let mut sink = crate::runtime::NoopSink;
        engine.step_parallel(&OkF, &mut sink, 2).unwrap()
    };
    assert_eq!(report.succeeded.len(), 2, "{report:?}");
    assert_eq!(store.run_state(run).unwrap(), Some(RunState::Reviewing));
}

/// cancel 后执行的迟到结果不得改变状态（栅栏兜底）。
#[test]
fn cancelled_task_late_result_is_discarded() {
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

    let mut engine = Engine::new(&mut store, run).unwrap();
    engine.approve_plan().unwrap();
    engine
        .set_task_state_stub(task, TaskState::Running)
        .unwrap();
    let exec = engine.store_mut().begin_execution(run, task).unwrap();

    // 取消整个 Run（控制面，不经过 engine）
    let cancels = engine.cancel_registry();
    crate::control::cancel(engine.store_mut(), run, "test", &cancels).unwrap();

    // 迟到的成功提交必须被拒
    let mut report = engine.empty_report();
    let accepted = engine
        .commit_task(
            &exec,
            TaskState::Succeeded,
            &crate::domain::AgentEvidence::default(),
            &crate::domain::AgentEvidence::default(),
            &[],
            "迟到",
            &mut report,
        )
        .unwrap();
    assert!(!accepted);
    assert_eq!(
        engine.store_mut().task_state(run, task).unwrap(),
        Some(TaskState::Cancelled)
    );
}

/// 控制面取消通过共享注册表触达 Engine 正在执行的 token。
#[test]
fn control_cancel_reaches_engine_registered_token() {
    struct Waiting {
        started: Option<std::sync::mpsc::Sender<()>>,
        observed: Arc<AtomicBool>,
    }
    impl Executor for Waiting {
        fn execute_task(
            &mut self,
            _task: &TaskSpec,
            _upstream: &[UpstreamInput],
            _sink: &mut dyn crate::runtime::ProcessSink,
        ) -> Result<TaskOutcome, ExecError> {
            Ok(TaskOutcome::default())
        }

        fn execute_full(
            &mut self,
            _task: &TaskSpec,
            _upstream: &[UpstreamInput],
            _sink: &mut dyn crate::runtime::ProcessSink,
            cancel: &CancelToken,
            _mailbox: &crate::executor::MailboxReceiver,
        ) -> Result<TaskOutcome, ExecError> {
            if let Some(started) = self.started.take() {
                let _ = started.send(());
            }
            while !cancel.is_cancelled() {
                std::thread::sleep(Duration::from_millis(5));
            }
            self.observed.store(true, Ordering::SeqCst);
            Err(ExecError("已取消".into()))
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("cancel.db");
    let plan = Plan {
        objective: "o".into(),
        workflow: "w".into(),
        workflow_version: 1,
        tasks: vec![TaskSpec::new("t", "dev", Access::Read)],
        max_parallel: 1,
    };
    let run = RunId::new();
    {
        let mut store = Store::open(&db).unwrap();
        store.create_run(run, &plan, RunState::Draft).unwrap();
    }

    let registry = crate::executor::CancelRegistry::default();
    let observed = Arc::new(AtomicBool::new(false));
    let (started_tx, started_rx) = std::sync::mpsc::channel();
    let worker_registry = registry.clone();
    let worker_observed = observed.clone();
    let worker_db = db.clone();
    let worker = std::thread::spawn(move || {
        let mut store = Store::open(&worker_db).unwrap();
        let mut engine = Engine::recover_stale(&mut store, run, None)
            .unwrap()
            .with_cancel_registry(worker_registry);
        engine.approve_plan().unwrap();
        let mut exec = Waiting {
            started: Some(started_tx),
            observed: worker_observed,
        };
        let report = engine.step(&mut exec).expect("取消收尾必须成功");
        assert_eq!(report.run_state, RunState::Cancelled);
    });

    started_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("执行器未启动");
    let mut control_store = Store::open(&db).unwrap();
    crate::control::cancel(&mut control_store, run, "test", &registry).unwrap();
    worker.join().unwrap();

    assert!(
        observed.load(Ordering::SeqCst),
        "控制面取消必须触发 Engine 注册的 token"
    );
    let store = Store::open(&db).unwrap();
    assert_eq!(store.run_state(run).unwrap(), Some(RunState::Cancelled));
}

#[test]
fn persisted_cancel_reaches_worker_without_shared_registry() {
    struct Waiting {
        started: Option<std::sync::mpsc::Sender<()>>,
    }
    impl Executor for Waiting {
        fn execute_task(
            &mut self,
            _task: &TaskSpec,
            _upstream: &[UpstreamInput],
            _sink: &mut dyn crate::runtime::ProcessSink,
        ) -> Result<TaskOutcome, ExecError> {
            Ok(TaskOutcome::default())
        }
        fn execute_full(
            &mut self,
            _task: &TaskSpec,
            _upstream: &[UpstreamInput],
            _sink: &mut dyn crate::runtime::ProcessSink,
            cancel: &CancelToken,
            _mailbox: &crate::executor::MailboxReceiver,
        ) -> Result<TaskOutcome, ExecError> {
            if let Some(started) = self.started.take() {
                let _ = started.send(());
            }
            while !cancel.is_cancelled() {
                std::thread::sleep(Duration::from_millis(5));
            }
            Err(ExecError("已取消".into()))
        }
    }
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("cancel.db");
    let plan = Plan {
        objective: "o".into(),
        workflow: "w".into(),
        workflow_version: 1,
        tasks: vec![TaskSpec::new("t", "dev", Access::Read)],
        max_parallel: 1,
    };
    let run = RunId::new();
    Store::open(&db)
        .unwrap()
        .create_run(run, &plan, RunState::Draft)
        .unwrap();
    let worker_db = db.clone();
    let (started_tx, started_rx) = std::sync::mpsc::channel();
    let worker = std::thread::spawn(move || {
        let mut store = Store::open(&worker_db).unwrap();
        let mut engine = Engine::recover_stale(&mut store, run, None)
            .unwrap()
            .with_cancellation_db(worker_db);
        engine.approve_plan().unwrap();
        let report = engine
            .step(&mut Waiting {
                started: Some(started_tx),
            })
            .expect("取消收尾必须成功");
        drop(engine);
        let run_state = store.run_state(run).unwrap();
        let tasks = store.task_states(run).unwrap();
        assert_eq!(
            report.run_state,
            RunState::Cancelled,
            "run={run_state:?} tasks={tasks:?} report={report:?}"
        );
    });
    started_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("执行器未启动");
    let mut control_store = Store::open(&db).unwrap();
    crate::control::cancel(&mut control_store, run, "test", &Default::default()).unwrap();
    worker.join().unwrap();
    assert_eq!(
        Store::open(&db).unwrap().run_state(run).unwrap(),
        Some(RunState::Cancelled)
    );
}

#[test]
fn persisted_cancel_reaps_real_parent_and_grandchild() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("cancel.db");
    let parent_file = dir.path().join("parent.pid");
    let grandchild_file = dir.path().join("grandchild.pid");
    let helper = crate::runtime::test_process::script(
        dir.path(),
        "resident.sh",
        &format!(
            "echo $$ > '{}'\ntrap '' TERM\nsleep 60 &\necho $! > '{}'\nwhile :; do sleep 1; done",
            parent_file.display(),
            grandchild_file.display()
        ),
    );
    let plan = Plan {
        objective: "o".into(),
        workflow: "w".into(),
        workflow_version: 1,
        tasks: vec![TaskSpec::new("t", "dev", Access::Read)],
        max_parallel: 1,
    };
    let run = RunId::new();
    Store::open(&db)
        .unwrap()
        .create_run(run, &plan, RunState::Draft)
        .unwrap();
    let worker_db = db.clone();
    let helper_path = helper.display().to_string();
    let workspace = dir.path().to_path_buf();
    let worker = std::thread::spawn(move || {
        let mut store = Store::open(&worker_db).unwrap();
        let mut engine = Engine::recover_stale(&mut store, run, None)
            .unwrap()
            .with_cancellation_db(&worker_db);
        engine.approve_plan().unwrap();
        let mut exec = crate::runtime::codex_exec::CodexExecExecutor::new(workspace);
        exec.codex_bin = helper_path;
        engine.step(&mut exec).expect("取消必须干净收尾")
    });
    let parent = crate::runtime::test_process::wait_pid(&parent_file, Duration::from_secs(5))
        .expect("父进程未启动");
    let grandchild =
        crate::runtime::test_process::wait_pid(&grandchild_file, Duration::from_secs(5))
            .expect("孙进程未启动");
    assert!(crate::runtime::test_process::alive(parent));
    assert!(crate::runtime::test_process::alive(grandchild));
    crate::control::cancel(
        &mut Store::open(&db).unwrap(),
        run,
        "test",
        &Default::default(),
    )
    .unwrap();
    let report = worker.join().unwrap();
    assert_eq!(report.run_state, RunState::Cancelled);
    assert!(crate::runtime::test_process::wait_dead(
        parent,
        Duration::from_secs(2)
    ));
    assert!(crate::runtime::test_process::wait_dead(
        grandchild,
        Duration::from_secs(2)
    ));
    assert_eq!(
        Store::open(&db).unwrap().run_state(run).unwrap(),
        Some(RunState::Cancelled)
    );
}

fn cancellation_during_registration_window(parallel: bool) {
    struct Observe;
    impl Executor for Observe {
        fn execute_task(
            &mut self,
            _task: &TaskSpec,
            _upstream: &[UpstreamInput],
            _sink: &mut dyn crate::runtime::ProcessSink,
        ) -> Result<TaskOutcome, ExecError> {
            Ok(TaskOutcome::default())
        }
        fn execute_full(
            &mut self,
            _task: &TaskSpec,
            _upstream: &[UpstreamInput],
            _sink: &mut dyn crate::runtime::ProcessSink,
            cancel: &CancelToken,
            _mailbox: &crate::executor::MailboxReceiver,
        ) -> Result<TaskOutcome, ExecError> {
            assert!(cancel.is_cancelled(), "注册前取消必须在执行前可见");
            Err(ExecError("已取消".into()))
        }
    }
    struct ObserveFactory;
    impl ExecutorFactory for ObserveFactory {
        fn create(&self, _task: &crate::plan::TaskSpec) -> Box<dyn Executor + Send> {
            Box::new(Observe)
        }
    }
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("window.db");
    let plan = Plan {
        objective: "o".into(),
        workflow: "w".into(),
        workflow_version: 1,
        tasks: vec![TaskSpec::new("t", "dev", Access::Read)],
        max_parallel: 1,
    };
    let run = RunId::new();
    Store::open(&db)
        .unwrap()
        .create_run(run, &plan, RunState::Draft)
        .unwrap();
    let barrier = Arc::new(DispatchBarrier {
        registered: std::sync::Mutex::new(false),
        released: AtomicBool::new(false),
        changed: std::sync::Condvar::new(),
    });
    let registry = crate::executor::CancelRegistry::default();
    let worker_barrier = barrier.clone();
    let worker_registry = registry.clone();
    let worker_db = db.clone();
    let worker = std::thread::spawn(move || {
        let mut store = Store::open(&worker_db).unwrap();
        let mut engine = Engine::new(&mut store, run)
            .unwrap()
            .with_cancel_registry(worker_registry);
        engine.dispatch_barrier = Some(worker_barrier);
        engine.approve_plan().unwrap();
        if parallel {
            engine
                .step_parallel(&ObserveFactory, &mut crate::runtime::NoopSink, 1)
                .unwrap()
        } else {
            engine.step(&mut Observe).unwrap()
        }
    });
    let mut registered = barrier.registered.lock().unwrap();
    while !*registered {
        registered = barrier.changed.wait(registered).unwrap();
    }
    drop(registered);
    crate::control::cancel(
        &mut Store::open(&db).unwrap(),
        run,
        "registration-window",
        &registry,
    )
    .unwrap();
    barrier.released.store(true, Ordering::SeqCst);
    barrier.changed.notify_all();
    assert_eq!(worker.join().unwrap().run_state, RunState::Cancelled);
    assert_eq!(
        Store::open(&db).unwrap().run_state(run).unwrap(),
        Some(RunState::Cancelled)
    );
}

#[test]
fn serial_cancel_after_running_before_worker_execution() {
    cancellation_during_registration_window(false);
}

#[test]
fn parallel_cancel_after_running_before_worker_execution() {
    cancellation_during_registration_window(true);
}

/// 取消落在“首次读取取消状态”与“注册 token”之间：注册后的二次同步
/// 必须发现取消意图，且不得让 worker 以未取消令牌开始执行。
fn cancellation_before_registration_is_observed(parallel: bool) {
    struct NeverRun(Arc<AtomicBool>);
    impl Executor for NeverRun {
        fn execute_task(
            &mut self,
            _task: &TaskSpec,
            _upstream: &[UpstreamInput],
            _sink: &mut dyn crate::runtime::ProcessSink,
        ) -> Result<TaskOutcome, ExecError> {
            self.0.store(true, Ordering::SeqCst);
            Ok(TaskOutcome::default())
        }

        fn execute_full(
            &mut self,
            _task: &TaskSpec,
            _upstream: &[UpstreamInput],
            _sink: &mut dyn crate::runtime::ProcessSink,
            _cancel: &CancelToken,
            _mailbox: &crate::executor::MailboxReceiver,
        ) -> Result<TaskOutcome, ExecError> {
            self.0.store(true, Ordering::SeqCst);
            Ok(TaskOutcome::default())
        }
    }
    struct NeverRunFactory(Arc<AtomicBool>);
    impl ExecutorFactory for NeverRunFactory {
        fn create(&self, _task: &crate::plan::TaskSpec) -> Box<dyn Executor + Send> {
            Box::new(NeverRun(self.0.clone()))
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("before-register.db");
    let plan = Plan {
        objective: "o".into(),
        workflow: "w".into(),
        workflow_version: 1,
        tasks: vec![TaskSpec::new("t", "dev", Access::Read)],
        max_parallel: 1,
    };
    let run = RunId::new();
    Store::open(&db)
        .unwrap()
        .create_run(run, &plan, RunState::Draft)
        .unwrap();
    let barrier = Arc::new(DispatchBarrier {
        registered: std::sync::Mutex::new(false),
        released: AtomicBool::new(false),
        changed: std::sync::Condvar::new(),
    });
    let ran = Arc::new(AtomicBool::new(false));
    let worker_barrier = barrier.clone();
    let worker_db = db.clone();
    let worker_ran = ran.clone();
    let worker = std::thread::spawn(move || {
        let mut store = Store::open(&worker_db).unwrap();
        let mut engine = Engine::new(&mut store, run)
            .unwrap()
            .with_cancellation_db(&worker_db);
        engine.pre_registration_barrier = Some(worker_barrier);
        engine.approve_plan().unwrap();
        if parallel {
            engine
                .step_parallel(
                    &NeverRunFactory(worker_ran),
                    &mut crate::runtime::NoopSink,
                    1,
                )
                .unwrap()
        } else {
            engine.step(&mut NeverRun(worker_ran)).unwrap()
        }
    });
    let mut registered = barrier.registered.lock().unwrap();
    while !*registered {
        registered = barrier.changed.wait(registered).unwrap();
    }
    drop(registered);
    crate::control::cancel(
        &mut Store::open(&db).unwrap(),
        run,
        "before-register",
        &Default::default(),
    )
    .unwrap();
    barrier.released.store(true, Ordering::SeqCst);
    barrier.changed.notify_all();
    assert_eq!(worker.join().unwrap().run_state, RunState::Cancelled);
    assert!(
        !ran.load(Ordering::SeqCst),
        "注册前取消不得让 worker 以未取消令牌开始执行"
    );
    assert_eq!(
        Store::open(&db).unwrap().run_state(run).unwrap(),
        Some(RunState::Cancelled)
    );
}

#[test]
fn serial_cancel_before_registration_is_observed() {
    cancellation_before_registration_is_observed(false);
}

#[test]
fn parallel_cancel_before_registration_is_observed() {
    cancellation_before_registration_is_observed(true);
}

#[test]
fn rejected_commit_does_not_persist_evidence() {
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
    store
        .transition_task_atomic_stub(run, task, TaskState::Running)
        .unwrap();
    let mut exec = store.begin_execution(run, task).unwrap();
    let mut evidence = crate::domain::AgentEvidence::default();
    evidence.artifacts.push(
        crate::executor::outcome()
            .artifact("stale")
            .evidence
            .artifacts
            .remove(0),
    );
    exec.generation += 1;

    let result = store.commit_execution_parts(
        &exec,
        TaskState::Succeeded,
        &evidence,
        &crate::domain::AgentEvidence::default(),
        &[],
        "core",
        "task.state_changed",
        serde_json::json!({}),
        0,
    );
    assert!(matches!(
        result,
        Ok(crate::domain::CommitOutcome::Rejected { .. })
    ));
    assert!(store.evidence(run, task).unwrap().artifacts.is_empty());
}

/// `reject_to` 必须是祖先（M6 的前置校验，已在 plan 里实现）。
#[test]
fn reject_to_must_be_ancestor() {
    let a = TaskSpec::new("a", "dev", Access::Read);
    let b = TaskSpec::new("b", "dev", Access::Read);
    // b 与 a 无依赖关系，b.reject_to = a 不是祖先
    let b = TaskSpec {
        reject_to: Some(a.id),
        ..b
    };
    let plan = Plan {
        objective: "o".into(),
        workflow: "w".into(),
        workflow_version: 1,
        tasks: vec![a, b],
        max_parallel: 1,
    };
    let err = plan.validate().unwrap_err().to_string();
    assert!(err.contains("祖先"), "{err}");
}

/// 合法的祖先返工被接受。
#[test]
fn reject_to_ancestor_is_accepted() {
    let a = TaskSpec::new("a", "dev", Access::Read);
    let a_id = a.id;
    let b = TaskSpec::new("b", "dev", Access::Read).depends_on(a_id);
    let b = TaskSpec {
        reject_to: Some(a_id),
        ..b
    };
    let plan = Plan {
        objective: "o".into(),
        workflow: "w".into(),
        workflow_version: 1,
        tasks: vec![a, b],
        max_parallel: 1,
    };
    plan.validate().unwrap();
}
