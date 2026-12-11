use super::*;
use crate::domain::{Access, CheckPhase, Verdict};
use crate::executor::{outcome, ScriptedExecutor};
use crate::plan::TaskSpec;
use crate::workflow;
use std::collections::BTreeMap;

fn store_with(plan: &Plan) -> (Store, RunId) {
    let mut store = Store::open_in_memory().unwrap();
    let run = RunId::new();
    store.create_run(run, plan, RunState::Draft).unwrap();
    (store, run)
}

fn relax_diff_artifacts(plan: &mut Plan) {
    for task in &mut plan.tasks {
        for gate in &mut task.gates {
            if let crate::plan::Gate::ArtifactRequired { kind } = gate {
                if kind == "diff" {
                    *kind = "diff_differential".into();
                }
            }
        }
    }
}

#[test]
fn drive_parallel_with_sink_runs_multi_wave_plan_to_completion() {
    // 三波次：root → (a, b) → join
    let root = TaskSpec::new("root", "dev", Access::Read);
    let a = TaskSpec::new("a", "dev", Access::Read).depends_on(root.id);
    let b = TaskSpec::new("b", "dev", Access::Read).depends_on(root.id);
    let join = TaskSpec::new("join", "dev", Access::Read)
        .depends_on(a.id)
        .depends_on(b.id);
    let plan = Plan {
        objective: "o".into(),
        workflow: "w".into(),
        workflow_version: 1,
        tasks: vec![root, a, b, join],
        max_parallel: 2,
    };
    plan.validate().unwrap();
    let (mut store, run) = store_with(&plan);
    let factory = crate::executor::ScriptedFactory::new(crate::executor::TaskOutcome::default());
    let mut engine = Engine::new(&mut store, run).unwrap();
    engine.approve_plan().unwrap();
    let reports = drive_parallel_with_sink(
        &mut engine,
        &factory,
        &mut crate::runtime::NoopSink,
        2,
        32,
        None,
    )
    .unwrap();
    assert!(
        reports.len() >= 3,
        "多波次计划应经多轮 step 才能完成，实际 {} 轮：{reports:?}",
        reports.len()
    );
    assert_eq!(
        reports.last().unwrap().run_state,
        RunState::Reviewing,
        "drive_parallel_with_sink 必须推进到终态（Reviewing 为执行完成态）"
    );
    assert!(
        engine
            .store_mut()
            .task_states(run)
            .unwrap()
            .iter()
            .all(|(_, state)| *state == TaskState::Succeeded),
        "全部任务应成功"
    );
}

#[test]
fn pausing_waits_for_running_task_without_dispatching_downstream() {
    let a = TaskSpec::new("a", "dev", Access::Read);
    let b = TaskSpec::new("b", "dev", Access::Read).depends_on(a.id);
    let plan = Plan {
        objective: "o".into(),
        workflow: "w".into(),
        workflow_version: 1,
        tasks: vec![a, b],
        max_parallel: 1,
    };
    let (mut store, run) = store_with(&plan);
    let mut engine = Engine::new(&mut store, run).unwrap();
    engine.approve_plan().unwrap();
    engine
        .set_task_state_stub(plan.tasks[0].id, TaskState::Running)
        .unwrap();
    engine.set_run_state_stub(RunState::Running).unwrap();
    engine.pause().unwrap();
    let mut exec = ScriptedExecutor::new();

    let report = engine.step(&mut exec).unwrap();
    assert!(report.started.is_empty());
    assert_eq!(report.run_state, RunState::Pausing);

    engine
        .set_task_state_stub(plan.tasks[0].id, TaskState::Succeeded)
        .unwrap();
    let report = engine.step(&mut exec).unwrap();
    assert!(report.started.is_empty());
    assert_eq!(report.run_state, RunState::Paused);
    let report = engine.step(&mut exec).unwrap();
    assert!(report.started.is_empty());
    assert_eq!(report.run_state, RunState::Paused);
    assert_eq!(engine.run_state().unwrap(), Some(RunState::Paused));

    engine.resume().unwrap();
    assert_eq!(engine.run_state().unwrap(), Some(RunState::Running));
}

#[test]
fn parallel_pausing_does_not_dispatch_ready_task() {
    let plan = Plan {
        objective: "o".into(),
        workflow: "w".into(),
        workflow_version: 1,
        tasks: vec![TaskSpec::new("a", "dev", Access::Read)],
        max_parallel: 1,
    };
    let (mut store, run) = store_with(&plan);
    let mut engine = Engine::new(&mut store, run).unwrap();
    engine.approve_plan().unwrap();
    engine.set_run_state_stub(RunState::Running).unwrap();
    engine.pause().unwrap();
    let factory = crate::executor::ScriptedFactory::new(crate::executor::TaskOutcome::default());

    let report = engine
        .step_parallel(&factory, &mut crate::runtime::NoopSink, 1)
        .unwrap();
    assert!(report.started.is_empty());
    assert_eq!(report.run_state, RunState::Paused);
    assert_eq!(
        engine
            .store_mut()
            .task_state(run, plan.tasks[0].id)
            .unwrap(),
        Some(TaskState::Pending)
    );
}

#[test]
fn self_report_without_evidence_does_not_succeed() {
    let plan = Plan {
        objective: "o".into(),
        workflow: "w".into(),
        workflow_version: 1,
        tasks: vec![TaskSpec::new("a", "dev", Access::Read).gate(
            crate::plan::Gate::ArtifactRequired {
                kind: "report".into(),
            },
        )],
        max_parallel: 1,
    };
    let (mut store, run) = store_with(&plan);
    let task_id = plan.tasks[0].id;
    let mut engine = Engine::new(&mut store, run).unwrap();
    engine.approve_plan().unwrap();
    let mut exec = ScriptedExecutor::new().with("a", outcome().reporting("我做完了，信我"));

    let report = engine.step(&mut exec).unwrap();
    assert!(report
        .failed
        .iter()
        .any(|(id, reason)| *id == task_id && reason.contains("artifact")));
    assert_eq!(
        engine.store.task_state(run, task_id).unwrap(),
        Some(TaskState::Failed)
    );
}

#[test]
fn evidence_satisfying_gates_marks_success() {
    let plan = Plan {
        objective: "o".into(),
        workflow: "w".into(),
        workflow_version: 1,
        tasks: vec![TaskSpec::new("a", "dev", Access::Read).gate(
            crate::plan::Gate::ArtifactRequired {
                kind: "report".into(),
            },
        )],
        max_parallel: 1,
    };
    let (mut store, run) = store_with(&plan);
    let task_id = plan.tasks[0].id;
    let mut engine = Engine::new(&mut store, run).unwrap();
    engine.approve_plan().unwrap();
    let mut exec = ScriptedExecutor::new().with("a", outcome().artifact("report"));
    let report = engine.step(&mut exec).unwrap();
    assert_eq!(report.succeeded, vec![task_id]);
    assert_eq!(
        engine.store.run_state(run).unwrap(),
        Some(RunState::Reviewing)
    );
    engine.accept().unwrap();
    assert_eq!(
        engine.store.run_state(run).unwrap(),
        Some(RunState::Accepted)
    );
}

#[test]
fn dependency_order_is_respected() {
    let a = TaskSpec::new("a", "dev", Access::Read);
    let a_id = a.id;
    let b = TaskSpec::new("b", "dev", Access::Read).depends_on(a_id);
    let b_id = b.id;
    let plan = Plan {
        objective: "o".into(),
        workflow: "w".into(),
        workflow_version: 1,
        tasks: vec![a, b],
        max_parallel: 2,
    };
    let (mut store, run) = store_with(&plan);
    let mut engine = Engine::new(&mut store, run).unwrap();
    engine.approve_plan().unwrap();
    let mut exec = ScriptedExecutor::new();

    let first = engine.step(&mut exec).unwrap();
    assert_eq!(first.succeeded, vec![a_id]);
    assert!(!first.succeeded.contains(&b_id));

    let second = engine.step(&mut exec).unwrap();
    assert_eq!(second.succeeded, vec![b_id]);
}

#[test]
fn failed_dependency_skips_downstream_and_fails_run() {
    let a = TaskSpec::new("a", "dev", Access::Read).gate(crate::plan::Gate::ArtifactRequired {
        kind: "diff".into(),
    });
    let a_id = a.id;
    let b = TaskSpec::new("b", "dev", Access::Read).depends_on(a_id);
    let b_id = b.id;
    let plan = Plan {
        objective: "o".into(),
        workflow: "w".into(),
        workflow_version: 1,
        tasks: vec![a, b],
        max_parallel: 1,
    };
    let (mut store, run) = store_with(&plan);
    let mut engine = Engine::new(&mut store, run).unwrap();
    engine.approve_plan().unwrap();
    let mut exec = ScriptedExecutor::new();
    let reports = drive(&mut engine, &mut exec, 5).unwrap();
    assert!(reports.last().unwrap().run_state == RunState::Failed);
    assert_eq!(
        engine.store.task_state(run, b_id).unwrap(),
        Some(TaskState::Skipped)
    );
}

#[test]
fn human_gate_blocks_then_approve_completes() {
    let mut plan = workflow::bug_fix("fix scroll");
    relax_diff_artifacts(&mut plan);

    let (mut store, run) = store_with(&plan);
    let tasks: BTreeMap<String, TaskId> =
        plan.tasks.iter().map(|t| (t.title.clone(), t.id)).collect();

    let mut exec = ScriptedExecutor::new()
        .with(
            "复现问题",
            outcome()
                .check("repro", CheckPhase::Before, false)
                .reproduction_command("repro", "true")
                .check("repro", CheckPhase::After, true),
        )
        .with("定位根因", outcome().artifact("root_cause"))
        .with(
            "实施修复",
            outcome()
                .artifact("diff_differential")
                .check("repro", CheckPhase::After, true),
        )
        .with("独立审查", outcome().review("reviewer", Verdict::Pass));

    // 模板现在要求引擎自己跑 `cargo test`（EngineOnly）。用临时目录 +
    // 一个必然通过的空项目，避免这条测试去跑 a7gent 自己的全量测试。
    let ws = tempfile::tempdir().unwrap();
    std::fs::write(
        ws.path().join("Cargo.toml"),
        "[package]\nname=\"t\"\nversion=\"0.1.0\"\nedition=\"2021\"\n",
    )
    .unwrap();
    std::fs::create_dir(ws.path().join("src")).unwrap();
    std::fs::write(ws.path().join("src/lib.rs"), "").unwrap();

    let mut engine = Engine::new(&mut store, run)
        .unwrap()
        .with_workspace(ws.path());
    engine.approve_plan().unwrap();
    let mut reports = drive(&mut engine, &mut exec, 10).unwrap();
    assert_eq!(
        reports.last().unwrap().awaiting_human,
        vec![tasks["独立审查"]]
    );
    engine.approve(tasks["独立审查"]).unwrap();
    reports.extend(drive(&mut engine, &mut exec, 10).unwrap());
    let last = reports.last().unwrap();
    assert_eq!(last.run_state, RunState::Blocked, "应停在人工验收");
    assert_eq!(last.awaiting_human, vec![tasks["用户验收"]]);

    engine.approve(tasks["用户验收"]).unwrap();
    assert_eq!(engine.run_state().unwrap(), Some(RunState::Reviewing));
    engine.accept().unwrap();
    assert_eq!(
        engine.store.run_state(run).unwrap(),
        Some(RunState::Accepted)
    );
    assert_eq!(
        engine.store.task_state(run, tasks["用户验收"]).unwrap(),
        Some(TaskState::Succeeded)
    );
}

#[test]
fn retry_happens_when_attempts_remain() {
    let mut a = TaskSpec::new("a", "dev", Access::Read).gate(crate::plan::Gate::ArtifactRequired {
        kind: "diff".into(),
    });
    a.max_attempts = 2;
    let a_id = a.id;
    let plan = Plan {
        objective: "o".into(),
        workflow: "w".into(),
        workflow_version: 1,
        tasks: vec![a],
        max_parallel: 1,
    };
    let (mut store, run) = store_with(&plan);
    let mut engine = Engine::new(&mut store, run).unwrap();
    engine.approve_plan().unwrap();
    let mut exec = ScriptedExecutor::new();

    let first = engine.step(&mut exec).unwrap();
    assert!(first.failed.iter().any(|(id, _)| *id == a_id));
    // 重试后回到 Ready，下一轮会重新派发；而不是悄悄退回 Pending。
    assert_eq!(
        engine.store.task_state(run, a_id).unwrap(),
        Some(TaskState::Ready)
    );

    let second = engine.step(&mut exec).unwrap();
    assert!(second.failed.iter().any(|(id, _)| *id == a_id));
    assert_eq!(
        engine.store.task_state(run, a_id).unwrap(),
        Some(TaskState::Failed)
    );
}

#[test]
fn events_are_persisted_with_monotonic_sequence() {
    let plan = workflow::investigation("look");
    let (mut store, run) = store_with(&plan);
    let mut exec = ScriptedExecutor::new()
        .with("调查现状", outcome().artifact("investigation_report"))
        .with("汇总结论", outcome().artifact("conclusion"));
    {
        let mut engine = Engine::new(&mut store, run).unwrap();
        engine.approve_plan().unwrap();
        drive(&mut engine, &mut exec, 6).unwrap();
    }
    let events = store.events(run).unwrap();
    assert!(!events.is_empty());
    let seqs: Vec<u64> = events.iter().map(|e| e.sequence).collect();
    let mut sorted = seqs.clone();
    sorted.sort_unstable();
    assert_eq!(seqs, sorted);
    assert!(seqs.windows(2).all(|w| w[0] < w[1]));
}

#[test]
fn engine_rejects_invalid_plan() {
    let a = TaskSpec::new("a", "dev", Access::Read);
    let a_id = a.id;
    let b = TaskSpec::new("b", "dev", Access::Read).depends_on(a_id);
    let b_id = b.id;
    let mut a = a;
    a.depends_on.push(b_id);
    let plan = Plan {
        objective: "o".into(),
        workflow: "w".into(),
        workflow_version: 1,
        tasks: vec![a, b],
        max_parallel: 1,
    };
    let (mut store, run) = store_with(&plan);
    let err = Engine::new(&mut store, run)
        .err()
        .expect("cycle must be rejected");
    assert!(matches!(err, EngineError::InvalidPlan(_)));
}

// ---- 复现用例（只复现，不修复）；测试名统一以 repro_ 开头 ----
//
// 这些是回归用例：钉住已修复的缺陷，断言的是**正确行为**；修复前它们会失败。
// 驻留 helper 一律 `sleep 6` 自行退出，避免缺陷把测试卡死。

/// 构造一个“复现 → 修复 → Script 复验”的计划，复现命令永远失败。
fn repro_r1_plan() -> (Plan, TaskId, TaskId) {
    let reproduce = TaskSpec::new("repro", "dev", Access::Read).reproduction_baseline("repro");
    let reproduce_id = reproduce.id;
    let fix = TaskSpec::new("fix", "dev", Access::Write).depends_on(reproduce_id);
    let fix_id = fix.id;
    let verify = TaskSpec::new("verify", "dev", Access::Read)
        .depends_on(fix_id)
        .depends_on(reproduce_id)
        .reproduction_source(reproduce_id)
        .script("true", &[])
        .gate(crate::plan::Gate::ReproductionChanged {
            check_id: "repro".into(),
        });
    let verify_id = verify.id;
    let plan = Plan {
        objective: "o".into(),
        workflow: "w".into(),
        workflow_version: 1,
        tasks: vec![reproduce, fix, verify],
        max_parallel: 1,
    };
    plan.validate().unwrap();
    (plan, reproduce_id, verify_id)
}

fn repro_repro_outcome() -> crate::executor::TaskOutcome {
    outcome()
        .check("repro", CheckPhase::Before, false)
        .reproduction_command("repro", "false")
}

/// 某任务所有 `task.state_changed` 事件的原因（按时间线顺序）。
fn repro_state_change_reasons(store: &Store, run: RunId, task_id: TaskId) -> Vec<String> {
    store
        .events(run)
        .unwrap()
        .into_iter()
        .filter(|event| event.task_id == Some(task_id) && event.kind == "task.state_changed")
        .filter_map(|event| event.payload["reason"].as_str().map(str::to_string))
        .collect()
}

/// R1 串行：Script 复验节点的合成 After 不能顶替引擎对链接命令的重跑。
#[test]
fn repro_r1_serial_script_verify_bypasses_rerun() {
    let ws = tempfile::tempdir().unwrap();
    let (plan, reproduce_id, verify_id) = repro_r1_plan();
    let mut store = Store::open_in_memory().unwrap();
    let run = RunId::new();
    store.create_run(run, &plan, RunState::Draft).unwrap();
    let mut engine = Engine::new(&mut store, run)
        .unwrap()
        .with_workspace(ws.path());
    engine.approve_plan().unwrap();
    let mut exec = ScriptedExecutor::new()
        .with("repro", repro_repro_outcome())
        .with("fix", outcome().artifact("diff"));
    let reports = drive(&mut engine, &mut exec, 8).unwrap();
    drop(engine);
    let after: Vec<_> = store
        .evidence(run, verify_id)
        .unwrap()
        .checks
        .iter()
        .filter(|check| check.check_id == "repro" && check.phase == CheckPhase::After)
        .map(|check| (check.passed, check.exit_code, check.source))
        .collect();
    assert_eq!(
        store.task_state(run, verify_id).unwrap(),
        Some(TaskState::Failed),
        "R1：被链接的复现命令仍失败（`false`），复验任务必须 Failed；\
         repro={:?} verify 的 After={after:?} 最后一轮={:?}",
        store.task_state(run, reproduce_id).unwrap(),
        reports.last()
    );
    let engine_after: Vec<_> = after
        .iter()
        .filter(|(_, _, source)| *source == crate::domain::CheckSource::Engine)
        .copied()
        .collect();
    assert_eq!(
        engine_after,
        vec![(false, Some(1), crate::domain::CheckSource::Engine)],
        "R1：verify 应恰有一条引擎重跑的 After，且 passed=false；实际={engine_after:?}"
    );
    let reasons = repro_state_change_reasons(&store, run, verify_id);
    assert!(
        reasons
            .iter()
            .any(|reason| reason.contains("修复后仍然失败")),
        "R1：verify 的失败原因应包含「修复后仍然失败」；实际={reasons:?}"
    );
}

/// R1 并行：同上，走 step_parallel。
#[test]
fn repro_r1_parallel_script_verify_bypasses_rerun() {
    let ws = tempfile::tempdir().unwrap();
    let (plan, _, verify_id) = repro_r1_plan();
    let mut store = Store::open_in_memory().unwrap();
    let run = RunId::new();
    store.create_run(run, &plan, RunState::Draft).unwrap();
    let factory = crate::executor::ScriptedFactory::new(outcome().artifact("diff"));
    let mut last = None;
    {
        let mut engine = Engine::new(&mut store, run)
            .unwrap()
            .with_workspace(ws.path());
        engine.approve_plan().unwrap();
        let mut serial = ScriptedExecutor::new().with("repro", repro_repro_outcome());
        engine.step(&mut serial).unwrap();
        for _ in 0..8 {
            let report = engine
                .step_parallel(&factory, &mut crate::runtime::NoopSink, 2)
                .unwrap();
            let done = report.run_state == RunState::Reviewing || report.run_state.is_terminal();
            last = Some(report);
            if done {
                break;
            }
        }
    }
    let after: Vec<_> = store
        .evidence(run, verify_id)
        .unwrap()
        .checks
        .iter()
        .filter(|check| check.check_id == "repro" && check.phase == CheckPhase::After)
        .map(|check| (check.passed, check.exit_code, check.source))
        .collect();
    assert_eq!(
        store.task_state(run, verify_id).unwrap(),
        Some(TaskState::Failed),
        "R1（并行）：被链接的复现命令仍失败，复验任务必须 Failed；\
         verify 的 After={after:?} 最后一轮={:?}",
        last
    );
    let engine_after: Vec<_> = after
        .iter()
        .filter(|(_, _, source)| *source == crate::domain::CheckSource::Engine)
        .copied()
        .collect();
    assert_eq!(
        engine_after,
        vec![(false, Some(1), crate::domain::CheckSource::Engine)],
        "R1（并行）：verify 应恰有一条引擎重跑的 After，且 passed=false；实际={engine_after:?}"
    );
    let reasons = repro_state_change_reasons(&store, run, verify_id);
    assert!(
        reasons
            .iter()
            .any(|reason| reason.contains("修复后仍然失败")),
        "R1（并行）：verify 的失败原因应包含「修复后仍然失败」；实际={reasons:?}"
    );
}

/// 可协作执行器：标题为 `hold` 的任务轮询取消令牌，收到后立即返回；
/// 其余任务按 `results` 立即返回固定结果。`released` 记录 hold 任务退出。
struct ReproCoop {
    results: std::collections::BTreeMap<String, crate::executor::TaskOutcome>,
    hold_title: String,
    released: Option<std::sync::Arc<std::sync::atomic::AtomicBool>>,
}

impl ReproCoop {
    fn factory(
        results: std::collections::BTreeMap<String, crate::executor::TaskOutcome>,
        hold_title: &str,
        released: std::sync::Arc<std::sync::atomic::AtomicBool>,
    ) -> impl crate::executor::ExecutorFactory {
        struct F {
            results: std::collections::BTreeMap<String, crate::executor::TaskOutcome>,
            hold_title: String,
            released: std::sync::Arc<std::sync::atomic::AtomicBool>,
        }
        impl crate::executor::ExecutorFactory for F {
            fn create(&self, _task: &crate::plan::TaskSpec) -> Box<dyn Executor + Send> {
                Box::new(ReproCoop {
                    results: self.results.clone(),
                    hold_title: self.hold_title.clone(),
                    released: Some(self.released.clone()),
                })
            }
        }
        F {
            results,
            hold_title: hold_title.to_string(),
            released,
        }
    }
}

impl Executor for ReproCoop {
    fn execute_task(
        &mut self,
        _task: &TaskSpec,
        _upstream: &[UpstreamInput],
        _sink: &mut dyn crate::runtime::ProcessSink,
    ) -> Result<crate::executor::TaskOutcome, crate::executor::ExecError> {
        Ok(crate::executor::TaskOutcome::default())
    }

    fn execute_full(
        &mut self,
        task: &TaskSpec,
        _upstream: &[UpstreamInput],
        _sink: &mut dyn crate::runtime::ProcessSink,
        cancel: &crate::executor::CancelToken,
        _mailbox: &crate::executor::MailboxReceiver,
    ) -> Result<crate::executor::TaskOutcome, crate::executor::ExecError> {
        if task.title == self.hold_title {
            // 协作 worker：最多等 6 秒，收到取消立即返回。
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(6);
            while !cancel.is_cancelled() {
                if std::time::Instant::now() >= deadline {
                    break;
                }
                std::thread::sleep(std::time::Duration::from_millis(5));
            }
            if let Some(released) = self.released.as_ref() {
                released.store(true, std::sync::atomic::Ordering::SeqCst);
            }
            return Err(crate::executor::ExecError("已取消".into()));
        }
        Ok(self.results.get(&task.title).cloned().unwrap_or_default())
    }
}

/// R2：返工取消兄弟任务后，在回收窗口内退出的协作 worker 不应被记 worker.abandoned。
/// root → A（门禁失败，reject_to=root）；root → hold（协作 worker，被取消后立刻返回）。
#[test]
fn repro_r2_reaped_cooperative_worker_is_not_abandoned() {
    let root = TaskSpec::new("root", "dev", Access::Read);
    let root_id = root.id;
    let a = TaskSpec::new("A", "dev", Access::Read)
        .depends_on(root_id)
        .gate(crate::plan::Gate::ArtifactRequired {
            kind: "missing".into(),
        });
    let a = TaskSpec {
        reject_to: Some(root_id),
        ..a
    };
    let a_id = a.id;
    let hold = TaskSpec::new("hold", "dev", Access::Read).depends_on(root_id);
    let hold_id = hold.id;
    let plan = Plan {
        objective: "o".into(),
        workflow: "w".into(),
        workflow_version: 1,
        tasks: vec![root, a, hold],
        max_parallel: 2,
    };
    plan.validate().unwrap();
    let released = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let mut results = std::collections::BTreeMap::new();
    results.insert("root".to_string(), crate::executor::TaskOutcome::default());
    results.insert("A".to_string(), crate::executor::TaskOutcome::default());
    let factory = ReproCoop::factory(results, "hold", released.clone());
    let mut store = Store::open_in_memory().unwrap();
    let run = RunId::new();
    store.create_run(run, &plan, RunState::Draft).unwrap();
    {
        let mut engine = Engine::new(&mut store, run).unwrap();
        engine.approve_plan().unwrap();
        let first = engine
            .step_parallel(&factory, &mut crate::runtime::NoopSink, 2)
            .unwrap();
        assert_eq!(first.succeeded, vec![root_id], "第一轮只有 root");
        let second = engine
            .step_parallel(&factory, &mut crate::runtime::NoopSink, 2)
            .unwrap();
        assert!(
            second.failed.iter().any(|(id, _)| *id == a_id),
            "第二轮必须由 A 触发返工：{second:?}"
        );
        let rework_events = engine
            .store_mut()
            .events(run)
            .unwrap()
            .into_iter()
            .filter(|event| event.kind == "rework.triggered")
            .count();
        assert_eq!(rework_events, 1, "返工必须实际触发");
    }
    assert!(
        released.load(std::sync::atomic::Ordering::SeqCst),
        "协作 worker 必须在 step 返回前观察到取消并退出"
    );
    let abandoned = store
        .events(run)
        .unwrap()
        .into_iter()
        .filter(|event| event.kind == "worker.abandoned" && event.task_id == Some(hold_id))
        .count();
    assert_eq!(
        abandoned, 0,
        "R2 复现：协作 worker 已在回收窗口内退出，仍被记了 worker.abandoned"
    );
}

/// R3①：返工生效时，无关兄弟 B 被取消并退出后应落到一个可继续推进的状态，
/// 不能卡在 Running。
///
/// 结构：root → U1 → A（门禁失败，reject_to=U1）；root → U2 → B。
/// B 只依赖 U2，与 U1/A 没有任何依赖关系。第三轮 A 与 B 同时派发（max_parallel=2），
/// A 的门禁失败触发返工 U1 并取消仍在跑的 B；级联只重置 U1 及其后代，B 不在其内。
fn repro_r3_body() {
    let root = TaskSpec::new("root", "dev", Access::Read);
    let root_id = root.id;
    let u1 = TaskSpec::new("U1", "dev", Access::Read).depends_on(root_id);
    let u1_id = u1.id;
    let u2 = TaskSpec::new("U2", "dev", Access::Read).depends_on(root_id);
    let u2_id = u2.id;
    let a = TaskSpec::new("A", "dev", Access::Read)
        .depends_on(u1_id)
        .gate(crate::plan::Gate::ArtifactRequired {
            kind: "missing".into(),
        })
        .reject_to(u1_id);
    let a_id = a.id;
    let b = TaskSpec::new("B", "dev", Access::Read).depends_on(u2_id);
    let b_id = b.id;
    // 计划顺序：root, U1, U2, A, B；A 排在 B 前，保证先处理 A 的失败再取消 B。
    let plan = Plan {
        objective: "o".into(),
        workflow: "w".into(),
        workflow_version: 1,
        tasks: vec![root, u1, u2, a, b],
        max_parallel: 2,
    };
    plan.validate().unwrap();
    let released = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let mut results = std::collections::BTreeMap::new();
    results.insert("root".to_string(), crate::executor::TaskOutcome::default());
    results.insert("U1".to_string(), crate::executor::TaskOutcome::default());
    results.insert("U2".to_string(), crate::executor::TaskOutcome::default());
    results.insert("A".to_string(), crate::executor::TaskOutcome::default());
    let factory = ReproCoop::factory(results, "B", released.clone());
    let mut store = Store::open_in_memory().unwrap();
    let run = RunId::new();
    store.create_run(run, &plan, RunState::Draft).unwrap();
    {
        let mut engine = Engine::new(&mut store, run).unwrap();
        engine.approve_plan().unwrap();
        // 前置轮：root → U1/U2 即时完成。
        for _ in 0..4 {
            if engine.store.task_state(run, u2_id).unwrap() == Some(TaskState::Succeeded) {
                break;
            }
            let report = engine
                .step_parallel(&factory, &mut crate::runtime::NoopSink, 2)
                .unwrap();
            assert!(report.failed.is_empty(), "前置轮不应失败：{report:?}");
        }
        assert_eq!(
            engine.store.task_state(run, u1_id).unwrap(),
            Some(TaskState::Succeeded)
        );
        assert_eq!(
            engine.store.task_state(run, u2_id).unwrap(),
            Some(TaskState::Succeeded)
        );
        assert_eq!(
            engine.store.task_state(run, b_id).unwrap(),
            Some(TaskState::Pending),
            "B 必须尚未派发"
        );
        // 第三轮：A 与 B 同时派发；A 的门禁失败 → 返工 U1 → 取消仍在跑的 B。
        let third = engine
            .step_parallel(&factory, &mut crate::runtime::NoopSink, 2)
            .unwrap();
        assert_eq!(third.started.len(), 2, "A 与 B 必须同轮派发：{third:?}");
        assert!(
            third.failed.iter().any(|(id, _)| *id == a_id),
            "第三轮必须由 A 触发返工：{third:?}"
        );
        assert!(
            released.load(std::sync::atomic::Ordering::SeqCst),
            "协作 worker B 必须在 step 返回前观察到取消并退出"
        );
        let state_b = engine.store.task_state(run, b_id).unwrap();
        let runnable = matches!(state_b, Some(TaskState::Pending) | Some(TaskState::Ready));
        let settled = matches!(state_b, Some(s) if s.is_terminal());
        assert!(
            runnable || settled,
            "R3 复现：无关分支 B 在返工后卡在 {state_b:?}（既不是终态，也不是可重新派发的 Pending/Ready）"
        );
        // 正确行为下，继续推进应能到终态。
        for _ in 0..6 {
            let report = engine
                .step_parallel(&factory, &mut crate::runtime::NoopSink, 2)
                .unwrap();
            if report.run_state.is_terminal() {
                break;
            }
        }
    }
    let final_state = store.run_state(run).unwrap();
    assert!(
        matches!(final_state, Some(s) if s.is_terminal()),
        "R3 复现：后续 step 无法把 Run 推进到终态（run={final_state:?} B={:?}）",
        store.task_state(run, b_id).unwrap()
    );
}

/// R3①：无关兄弟 B 在返工发生时仍在运行，被取消后退出。
#[test]
fn repro_r3_parallel_rework_leaves_unrelated_sibling_stuck() {
    repro_r3_body();
}

/// 驻留 helper：忽略 TERM，写出 PID 后 `sleep 6` 自行退出。
fn repro_resident_body(pid_file: &std::path::Path) -> String {
    format!("trap '' TERM; echo $$ > '{}'; sleep 6", pid_file.display())
}

fn repro_wait_pid(pid_file: &std::path::Path) -> u32 {
    crate::runtime::test_process::wait_pid(pid_file, std::time::Duration::from_secs(5))
        .expect("驻留 helper 未启动")
}

fn repro_wait_dead(pid: u32, what: &str) {
    assert!(
        crate::runtime::test_process::wait_dead(pid, std::time::Duration::from_secs(5)),
        "{what}：取消后 helper 进程 {pid} 仍存活"
    );
}

/// R4a：串行 Script 节点必须能被取消。
#[test]
fn repro_r4a_serial_script_is_cancellable() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("cancel.db");
    let pid_file = dir.path().join("helper.pid");
    let task =
        TaskSpec::new("resident", "dev", Access::Read).script(&repro_resident_body(&pid_file), &[]);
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
    let registry = crate::executor::CancelRegistry::default();
    let worker_db = db.clone();
    let worker_registry = registry.clone();
    let worker_ws = dir.path().to_path_buf();
    let worker = std::thread::spawn(move || {
        let mut store = Store::open(&worker_db).unwrap();
        let mut engine = Engine::recover_stale(&mut store, run, None)
            .unwrap()
            .with_cancel_registry(worker_registry)
            .with_cancellation_db(&worker_db)
            .with_workspace(worker_ws);
        engine.approve_plan().unwrap();
        let started = std::time::Instant::now();
        let mut exec = ScriptedExecutor::new();
        let result = engine.step(&mut exec);
        (result, started.elapsed())
    });
    let pid = repro_wait_pid(&pid_file);
    assert!(
        crate::runtime::test_process::alive(pid),
        "取消前 helper 必须存活"
    );
    crate::control::cancel(&mut Store::open(&db).unwrap(), run, "test", &registry).unwrap();
    let (result, elapsed) = worker.join().unwrap();
    let report = result.expect("R4a：取消后串行 step 应返回 Ok，而不是 Err");
    assert!(
        elapsed < std::time::Duration::from_secs(5),
        "R4a 复现：取消后串行 step 等脚本自然结束才返回（{elapsed:?}）"
    );
    assert_eq!(report.run_state, RunState::Cancelled);
    repro_wait_dead(pid, "R4a");
    assert_eq!(
        Store::open(&db).unwrap().run_state(run).unwrap(),
        Some(RunState::Cancelled)
    );
}

/// R4b：并行 Script 节点必须能通过 DB 轮询被跨进程取消。
#[test]
fn repro_r4b_parallel_script_is_cancellable_across_process() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("cancel.db");
    let pid_file = dir.path().join("helper.pid");
    let task =
        TaskSpec::new("resident", "dev", Access::Read).script(&repro_resident_body(&pid_file), &[]);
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
    let worker_ws = dir.path().to_path_buf();
    let worker = std::thread::spawn(move || {
        let mut store = Store::open(&worker_db).unwrap();
        let mut engine = Engine::recover_stale(&mut store, run, None)
            .unwrap()
            .with_cancellation_db(&worker_db)
            .with_workspace(worker_ws);
        engine.approve_plan().unwrap();
        let started = std::time::Instant::now();
        let factory =
            crate::executor::ScriptedFactory::new(crate::executor::TaskOutcome::default());
        let result = engine.step_parallel(&factory, &mut crate::runtime::NoopSink, 1);
        (result, started.elapsed())
    });
    let pid = repro_wait_pid(&pid_file);
    assert!(
        crate::runtime::test_process::alive(pid),
        "取消前 helper 必须存活"
    );
    // 另一个 Store 连接把 Run 置为 Cancelled（模拟另一个进程）。
    crate::control::cancel(
        &mut Store::open(&db).unwrap(),
        run,
        "test",
        &Default::default(),
    )
    .unwrap();
    let (result, elapsed) = worker.join().unwrap();
    let report = result.expect("R4b：取消后并行 step 应返回 Ok，而不是 Err");
    assert!(
        elapsed < std::time::Duration::from_secs(5),
        "R4b 复现：取消后并行 step 等脚本自然结束才返回（{elapsed:?}）"
    );
    assert_eq!(report.run_state, RunState::Cancelled);
    repro_wait_dead(pid, "R4b");
    assert_eq!(
        Store::open(&db).unwrap().run_state(run).unwrap(),
        Some(RunState::Cancelled)
    );
}

/// R4c：引擎检查（run_check）在运行期间必须能被取消。
#[test]
fn repro_r4c_engine_check_is_cancellable() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("cancel.db");
    let pid_file = dir.path().join("helper.pid");
    let command = repro_resident_body(&pid_file);
    let reproduce = TaskSpec::new("repro", "dev", Access::Read).reproduction_baseline("repro");
    let reproduce_id = reproduce.id;
    // verify 直接依赖复现任务，reproduction_source 指向它 → 引擎重跑 `command`。
    let verify = TaskSpec::new("verify", "dev", Access::Read)
        .depends_on(reproduce_id)
        .reproduction_source(reproduce_id)
        .gate(crate::plan::Gate::ReproductionChanged {
            check_id: "repro".into(),
        });
    let verify_id = verify.id;
    let plan = Plan {
        objective: "o".into(),
        workflow: "w".into(),
        workflow_version: 1,
        tasks: vec![reproduce, verify],
        max_parallel: 1,
    };
    plan.validate().unwrap();
    let run = RunId::new();
    Store::open(&db)
        .unwrap()
        .create_run(run, &plan, RunState::Draft)
        .unwrap();
    let registry = crate::executor::CancelRegistry::default();
    let worker_db = db.clone();
    let worker_registry = registry.clone();
    let worker_ws = dir.path().to_path_buf();
    let (started_tx, started_rx) = std::sync::mpsc::channel::<()>();
    let worker = std::thread::spawn(move || {
        let mut store = Store::open(&worker_db).unwrap();
        let mut engine = Engine::recover_stale(&mut store, run, None)
            .unwrap()
            .with_cancel_registry(worker_registry)
            .with_cancellation_db(&worker_db)
            .with_workspace(worker_ws);
        engine.approve_plan().unwrap();
        let mut repro_exec = ScriptedExecutor::new().with(
            "repro",
            outcome()
                .check("repro", CheckPhase::Before, false)
                .reproduction_command("repro", &command),
        );
        // 第一步：复现任务，由执行器记录 Before 基线（不真的运行 command）。
        engine.step(&mut repro_exec).unwrap();
        let started = std::time::Instant::now();
        let _ = started_tx.send(());
        let mut verify_exec = ScriptedExecutor::new();
        let result = engine.step(&mut verify_exec);
        (result, started.elapsed())
    });
    let pid = repro_wait_pid(&pid_file);
    assert!(
        crate::runtime::test_process::alive(pid),
        "取消前 helper 必须存活"
    );
    started_rx
        .recv_timeout(std::time::Duration::from_secs(5))
        .expect("verify 未开始");
    crate::control::cancel(&mut Store::open(&db).unwrap(), run, "test", &registry).unwrap();
    let (result, elapsed) = worker.join().unwrap();
    let report = result.expect("R4c：取消后 step 应返回 Ok，而不是 Err");
    assert!(
        elapsed < std::time::Duration::from_secs(5),
        "R4c 复现：取消后 step 等引擎检查自然结束才返回（{elapsed:?}）"
    );
    assert_eq!(report.run_state, RunState::Cancelled);
    repro_wait_dead(pid, "R4c");
    assert_eq!(
        Store::open(&db)
            .unwrap()
            .task_state(run, verify_id)
            .unwrap(),
        Some(TaskState::Cancelled),
        "R4c：取消后 verify 应为 Cancelled"
    );
    assert_eq!(
        Store::open(&db).unwrap().run_state(run).unwrap(),
        Some(RunState::Cancelled)
    );
}

/// R4d：串行 step 只靠 DB 轮询（不共享 registry）也必须能停下脚本节点。
#[test]
fn repro_r4d_serial_db_only_cancellation_stops_script() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("cancel.db");
    let pid_file = dir.path().join("helper.pid");
    let task =
        TaskSpec::new("resident", "dev", Access::Read).script(&repro_resident_body(&pid_file), &[]);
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
    let worker_ws = dir.path().to_path_buf();
    let worker = std::thread::spawn(move || {
        let mut store = Store::open(&worker_db).unwrap();
        // 不传共享 registry：只依赖 cancellation_db 轮询发现取消。
        let mut engine = Engine::recover_stale(&mut store, run, None)
            .unwrap()
            .with_cancellation_db(&worker_db)
            .with_workspace(worker_ws);
        engine.approve_plan().unwrap();
        let started = std::time::Instant::now();
        let mut exec = ScriptedExecutor::new();
        let result = engine.step(&mut exec);
        (result, started.elapsed())
    });
    let pid = repro_wait_pid(&pid_file);
    assert!(
        crate::runtime::test_process::alive(pid),
        "取消前 helper 必须存活"
    );
    crate::control::cancel(
        &mut Store::open(&db).unwrap(),
        run,
        "test",
        &crate::executor::CancelRegistry::default(),
    )
    .unwrap();
    let (result, elapsed) = worker.join().unwrap();
    let report = result.expect("R4d：取消后串行 step 应返回 Ok，而不是 Err");
    assert!(
        elapsed < std::time::Duration::from_secs(5),
        "R4d：取消后串行 step 等脚本自然结束才返回（{elapsed:?}）"
    );
    assert_eq!(report.run_state, RunState::Cancelled);
    repro_wait_dead(pid, "R4d");
    assert_eq!(
        Store::open(&db).unwrap().run_state(run).unwrap(),
        Some(RunState::Cancelled)
    );
}

/// R4e：并行路径在「引擎重跑复现检查」期间被取消后，不得再触发返工，
/// 否则 rework_cascade 会把已 Cancelled / Succeeded 的任务重置为 Pending。
#[test]
fn repro_r4e_parallel_cancel_during_check_does_not_rework_cancelled_tasks() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("cancel.db");
    let ws = dir.path().join("ws");
    std::fs::create_dir_all(&ws).unwrap();
    let pid_file = dir.path().join("helper.pid");
    let resident_body = repro_resident_body(&pid_file);
    let repro = TaskSpec::new("repro", "dev", Access::Read).reproduction_baseline("repro");
    let repro_id = repro.id;
    let verify = TaskSpec::new("verify", "dev", Access::Read)
        .depends_on(repro_id)
        .reproduction_source(repro_id)
        .reject_to(repro_id)
        .gate(crate::plan::Gate::ReproductionChanged {
            check_id: "repro".into(),
        });
    let verify_id = verify.id;
    let plan = Plan {
        objective: "o".into(),
        workflow: "w".into(),
        workflow_version: 1,
        tasks: vec![repro, verify],
        max_parallel: 2,
    };
    plan.validate().unwrap();
    let run = RunId::new();
    Store::open(&db)
        .unwrap()
        .create_run(run, &plan, RunState::Draft)
        .unwrap();
    let registry = crate::executor::CancelRegistry::default();
    let worker_db = db.clone();
    let worker_registry = registry.clone();
    let (parallel_tx, parallel_rx) = std::sync::mpsc::channel::<()>();
    let worker = std::thread::spawn(move || {
        let mut store = Store::open(&worker_db).unwrap();
        let mut engine = Engine::recover_stale(&mut store, run, None)
            .unwrap()
            .with_cancel_registry(worker_registry)
            .with_cancellation_db(&worker_db)
            .with_workspace(ws);
        engine.approve_plan().unwrap();
        // 先在串行路径跑完 repro：执行器只记录 Before 基线，不真的执行命令。
        let mut repro_exec = ScriptedExecutor::new().with(
            "repro",
            outcome()
                .check("repro", CheckPhase::Before, false)
                .reproduction_command("repro", &resident_body),
        );
        engine.step(&mut repro_exec).unwrap();
        let _ = parallel_tx.send(());
        // 并行轮派发 verify：执行器立即返回，随后引擎重跑驻留的复现命令。
        let factory =
            crate::executor::ScriptedFactory::new(crate::executor::TaskOutcome::default());
        let started = std::time::Instant::now();
        let result = engine.step_parallel(&factory, &mut crate::runtime::NoopSink, 2);
        (result, started.elapsed())
    });
    parallel_rx
        .recv_timeout(std::time::Duration::from_secs(5))
        .expect("未进入并行 step");
    // 等驻留进程出现，确认引擎检查确实已经开始。
    let pid = repro_wait_pid(&pid_file);
    assert!(
        crate::runtime::test_process::alive(pid),
        "取消前 helper 必须存活"
    );
    crate::control::cancel(&mut Store::open(&db).unwrap(), run, "test", &registry).unwrap();
    let (result, _elapsed) = worker.join().unwrap();
    let report = result.expect("R4e：取消后并行 step 应返回 Ok，而不是 Err");
    assert_eq!(report.run_state, RunState::Cancelled);
    let store = Store::open(&db).unwrap();
    assert_eq!(store.run_state(run).unwrap(), Some(RunState::Cancelled));
    assert_eq!(
        store.task_state(run, repro_id).unwrap(),
        Some(TaskState::Succeeded),
        "R4e：检查期间取消 Run 后，已 Succeeded 的 repro 被 rework_cascade 重置"
    );
    assert_eq!(
        store.task_state(run, verify_id).unwrap(),
        Some(TaskState::Cancelled),
        "R4e：检查期间取消 Run 后，verify 应为 Cancelled"
    );
    let rework_kinds = ["rework.triggered", "rework.applied", "task.rework_reset"];
    let found: Vec<String> = store
        .events(run)
        .unwrap()
        .into_iter()
        .filter(|event| rework_kinds.contains(&event.kind.as_str()))
        .map(|event| event.kind)
        .collect();
    assert!(
        found.is_empty(),
        "R4e：取消之后不得再出现返工事件：{found:?}"
    );
    repro_wait_dead(pid, "R4e");
}

/// R3b/R3c 共用的执行器：
/// - U：立即返回；
/// - A：等到 `marker` 出现后再等 `a_delay`，然后返回不带证据的结果（门禁恒失败）；
/// - 其他任务（含 Script 的 B）：立即返回默认结果（Script 节点不经过执行器）。
struct ReproMarkerExecutor {
    marker: std::path::PathBuf,
    a_delay: std::time::Duration,
}

impl crate::executor::ExecutorFactory for std::sync::Arc<ReproMarkerExecutor> {
    fn create(&self, _task: &crate::plan::TaskSpec) -> Box<dyn Executor + Send> {
        Box::new(ReproMarkerExecutor {
            marker: self.marker.clone(),
            a_delay: self.a_delay,
        })
    }
}

impl Executor for ReproMarkerExecutor {
    fn execute_task(
        &mut self,
        task: &TaskSpec,
        _upstream: &[UpstreamInput],
        _sink: &mut dyn crate::runtime::ProcessSink,
    ) -> Result<crate::executor::TaskOutcome, crate::executor::ExecError> {
        if task.title == "A" {
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
            while !self.marker.exists() {
                assert!(
                    std::time::Instant::now() < deadline,
                    "B 的脚本应在 5 秒内写出 marker"
                );
                std::thread::sleep(std::time::Duration::from_millis(5));
            }
            // 让 B 的结果先于 A 的结果到达引擎。
            std::thread::sleep(self.a_delay);
        }
        Ok(crate::executor::TaskOutcome::default())
    }
}

/// 计划顺序 [U, A, B]；A、B 都依赖 U；A 门禁恒失败且 reject_to(U)；B 是脚本节点。
fn repro_r3bc_plan(max_reworks: u32, b_body: &str) -> (Plan, TaskId, TaskId, TaskId) {
    let u = TaskSpec::new("U", "dev", Access::Read);
    let u_id = u.id;
    let mut a = TaskSpec::new("A", "dev", Access::Read)
        .depends_on(u_id)
        .gate(crate::plan::Gate::ArtifactRequired {
            kind: "missing".into(),
        })
        .reject_to(u_id);
    a.max_reworks = max_reworks;
    let a_id = a.id;
    let b = TaskSpec::new("B", "dev", Access::Read)
        .depends_on(u_id)
        .script(b_body, &[]);
    let b_id = b.id;
    let plan = Plan {
        objective: "o".into(),
        workflow: "w".into(),
        workflow_version: 1,
        tasks: vec![u, a, b],
        max_parallel: 2,
    };
    plan.validate().unwrap();
    (plan, u_id, a_id, b_id)
}

/// R3b：返工决定后，同一轮里已经到达的下游结果（B）不应导致 step 以
/// “非法状态迁移 Pending -> Succeeded”中止；B 应能被重新派发。
#[test]
fn repro_r3b_rework_then_arrived_sibling_result_aborts_step() {
    let ws = tempfile::tempdir().unwrap();
    let marker = ws.path().join("b-done");
    let (plan, u_id, _a_id, b_id) = repro_r3bc_plan(2, &format!("touch '{}'", marker.display()));
    let factory = std::sync::Arc::new(ReproMarkerExecutor {
        marker: marker.clone(),
        a_delay: std::time::Duration::from_millis(300),
    });
    let mut store = Store::open_in_memory().unwrap();
    let run = RunId::new();
    store.create_run(run, &plan, RunState::Draft).unwrap();
    {
        let mut engine = Engine::new(&mut store, run)
            .unwrap()
            .with_workspace(ws.path());
        engine.approve_plan().unwrap();
        let first = engine
            .step_parallel(&factory, &mut crate::runtime::NoopSink, 2)
            .unwrap();
        assert_eq!(first.succeeded, vec![u_id], "第一轮只有 U：{first:?}");
        // 第二轮：A 与 B 同轮派发；B 先返回。
        let second = engine
            .step_parallel(&factory, &mut crate::runtime::NoopSink, 2)
            .unwrap_or_else(|error| {
                panic!("R3b 复现：返工后处理已到达的兄弟结果导致 step 报错：{error}")
            });
        assert!(
            second.failed.iter().any(|(id, _)| *id != b_id),
            "A 应失败并触发返工：{second:?}"
        );
        // 正确行为：B 被重新派发并完成。
        let mut b_done = false;
        for _ in 0..6 {
            if engine.store.task_state(run, b_id).unwrap() == Some(TaskState::Succeeded) {
                b_done = true;
                break;
            }
            engine
                .step_parallel(&factory, &mut crate::runtime::NoopSink, 2)
                .unwrap();
        }
        assert!(b_done, "R3b：返工后 B 应能被重新派发并完成");
    }
}

/// R3c：返工预算耗尽时，在途的兄弟任务 B 不应永久停在 Running。
#[test]
fn repro_r3c_rework_budget_exhausted_leaves_sibling_running() {
    let ws = tempfile::tempdir().unwrap();
    let marker = ws.path().join("b-done");
    // B 第一次执行立即返回（写出 marker）；返工重置后的第二次执行驻留，
    // 使预算耗尽那一轮 A 先失败、B 仍在途。
    let count = ws.path().join("b-count");
    let b_body = format!(
        "if [ -f '{count}' ]; then sleep 4; else touch '{count}'; fi; touch '{marker}'",
        count = count.display(),
        marker = marker.display()
    );
    let (plan, _u_id, _a_id, b_id) = repro_r3bc_plan(1, &b_body);
    let factory = std::sync::Arc::new(ReproMarkerExecutor {
        marker: marker.clone(),
        a_delay: std::time::Duration::ZERO,
    });
    let mut store = Store::open_in_memory().unwrap();
    let run = RunId::new();
    store.create_run(run, &plan, RunState::Draft).unwrap();
    let mut last = None;
    {
        let mut engine = Engine::new(&mut store, run)
            .unwrap()
            .with_workspace(ws.path());
        engine.approve_plan().unwrap();
        let mut step_errors = Vec::new();
        for _ in 0..10 {
            // 第一次返工可能因 R3b 的缺陷返回 Err；这里记录后继续推进，
            // 以便到达“返工预算耗尽”的那一轮。
            let report = match engine.step_parallel(&factory, &mut crate::runtime::NoopSink, 2) {
                Ok(report) => report,
                Err(error) => {
                    step_errors.push(error.to_string());
                    continue;
                }
            };
            let done = report.run_state.is_terminal() || report.run_state == RunState::Reviewing;
            last = Some(report);
            if done {
                break;
            }
        }
    }
    let states = store.task_states(run).unwrap();
    let b_state = states
        .iter()
        .find(|(id, _)| *id == b_id)
        .map(|(_, state)| *state);
    let running: Vec<_> = states
        .iter()
        .filter(|(_, state)| *state == TaskState::Running)
        .map(|(id, _)| *id)
        .collect();
    let run_state = store.run_state(run).unwrap();
    let exhausted = store
        .events(run)
        .unwrap()
        .iter()
        .filter(|event| event.kind == "rework.budget_exhausted")
        .count();
    assert!(
        matches!(run_state, Some(state) if state.is_terminal()),
        "R3c 复现：返工预算耗尽后 Run 停在 {run_state:?}；B 状态={b_state:?}；budget_exhausted 事件数={exhausted}；最后一轮={:?}",
        last
    );
    assert!(
        running.is_empty(),
        "R3c 复现：返工预算耗尽后仍有任务停在 Running：{running:?}（B={b_id} 状态={b_state:?}，budget_exhausted 事件数={exhausted}）"
    );
}
/// R6：reproduction_source 指向祖父节点时必须在计划校验期被拒绝，
/// 不能等执行期才因找不到链接而让任务停在 Running。
#[test]
fn repro_r6_grandparent_reproduction_source_is_rejected_by_validate() {
    let reproduce = TaskSpec::new("repro", "dev", Access::Read).reproduction_baseline("repro");
    let reproduce_id = reproduce.id;
    let fix = TaskSpec::new("fix", "dev", Access::Write).depends_on(reproduce_id);
    let fix_id = fix.id;
    let verify = TaskSpec::new("verify", "dev", Access::Read)
        .depends_on(fix_id)
        .reproduction_source(reproduce_id);
    let plan = Plan {
        objective: "o".into(),
        workflow: "w".into(),
        workflow_version: 1,
        tasks: vec![reproduce, fix, verify],
        max_parallel: 1,
    };
    let error = plan
        .validate()
        .expect_err("R6：指向祖父的 reproduction_source 应被 validate 拒绝");
    assert!(
        error.0.contains("直接依赖"),
        "R6：错误文案应体现来源必须是直接依赖，实际：{}",
        error.0
    );
}

/// R7：未声明 reproduction_source 的 Agent 复验任务，自报的 After 不能通过门禁。
#[test]
fn repro_r7_self_reported_after_cannot_pass_reproduction_gate() {
    let ws = tempfile::tempdir().unwrap();
    let reproduce = TaskSpec::new("repro", "dev", Access::Read).reproduction_baseline("repro");
    let reproduce_id = reproduce.id;
    let verify = TaskSpec::new("verify", "dev", Access::Read)
        .depends_on(reproduce_id)
        .gate(crate::plan::Gate::ReproductionChanged {
            check_id: "repro".into(),
        });
    let verify_id = verify.id;
    let plan = Plan {
        objective: "o".into(),
        workflow: "w".into(),
        workflow_version: 1,
        tasks: vec![reproduce, verify],
        max_parallel: 1,
    };
    plan.validate().unwrap();
    let mut store = Store::open_in_memory().unwrap();
    let run = RunId::new();
    store.create_run(run, &plan, RunState::Draft).unwrap();
    let mut engine = Engine::new(&mut store, run)
        .unwrap()
        .with_workspace(ws.path());
    engine.approve_plan().unwrap();
    let mut exec = ScriptedExecutor::new()
        .with("repro", repro_repro_outcome())
        .with("verify", outcome().check("repro", CheckPhase::After, true));
    drive(&mut engine, &mut exec, 5).unwrap();
    drop(engine);
    let state = store.task_state(run, verify_id).unwrap();
    let evidence = store.evidence(run, verify_id).unwrap();
    assert_eq!(
        state,
        Some(TaskState::Failed),
        "R7：只有 Agent 自报 After 时复验任务不应通过门禁（links={}）",
        evidence.reproduction_links.len()
    );
    assert_eq!(
        evidence.reproduction_links.len(),
        1,
        "R7：verify 依赖 reproduction_baseline 任务，应保留 1 条复验链接"
    );
    let reasons = repro_state_change_reasons(&store, run, verify_id);
    assert!(
        reasons
            .iter()
            .any(|reason| reason.contains("只有 Agent 报告的复验结果")),
        "R7：verify 的失败原因应包含「只有 Agent 报告的复验结果」；实际={reasons:?}"
    );
    let engine_after = evidence
        .checks
        .iter()
        .filter(|check| {
            check.source == crate::domain::CheckSource::Engine && check.phase == CheckPhase::After
        })
        .count();
    assert_eq!(
        engine_after, 0,
        "R7：未声明 reproduction_source 时引擎不会重跑，不应有 Engine 来源的 After"
    );
}

/// R10：串行 step 期间取消 Run，step 必须以 Ok(Cancelled) 收尾。
#[test]
fn repro_r10_serial_step_cancelled_midway_returns_ok() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("cancel.db");
    let pid_file = dir.path().join("helper.pid");
    let resident =
        TaskSpec::new("resident", "dev", Access::Read).script(&repro_resident_body(&pid_file), &[]);
    let second = TaskSpec::new("second", "dev", Access::Read);
    let plan = Plan {
        objective: "o".into(),
        workflow: "w".into(),
        workflow_version: 1,
        tasks: vec![resident, second],
        // 串行 step 一次算好就绪列表；max_parallel=2 才能让两个任务同轮就绪。
        max_parallel: 2,
    };
    let run = RunId::new();
    Store::open(&db)
        .unwrap()
        .create_run(run, &plan, RunState::Draft)
        .unwrap();
    let registry = crate::executor::CancelRegistry::default();
    let worker_db = db.clone();
    let worker_registry = registry.clone();
    let worker_ws = dir.path().to_path_buf();
    let worker = std::thread::spawn(move || {
        let mut store = Store::open(&worker_db).unwrap();
        let mut engine = Engine::recover_stale(&mut store, run, None)
            .unwrap()
            .with_cancel_registry(worker_registry)
            .with_cancellation_db(&worker_db)
            .with_workspace(worker_ws);
        engine.approve_plan().unwrap();
        let mut exec = ScriptedExecutor::new();
        engine.step(&mut exec)
    });
    let pid = repro_wait_pid(&pid_file);
    assert!(
        crate::runtime::test_process::alive(pid),
        "取消前 helper 必须存活"
    );
    crate::control::cancel(&mut Store::open(&db).unwrap(), run, "test", &registry).unwrap();
    let result = worker.join().unwrap();
    repro_wait_dead(pid, "R10");
    let report = result.expect("R10 复现：取消发生在第一个任务执行期间，串行 step 以 Err 收尾");
    assert_eq!(report.run_state, RunState::Cancelled);
}

/// 真实适配器只能把最终回复登记为 `report`。模板声明的语义化产物
/// （investigation_report 等）必须按该种类登记，否则真实执行必然卡产物门禁。
#[test]
fn runtime_report_is_registered_under_declared_artifact_kind() {
    let plan = Plan {
        objective: "o".into(),
        workflow: "investigation".into(),
        workflow_version: 1,
        tasks: vec![
            TaskSpec::new("调查现状", "investigator", Access::Read).gate(
                crate::plan::Gate::ArtifactRequired {
                    kind: "investigation_report".into(),
                },
            ),
        ],
        max_parallel: 1,
    };
    plan.validate().unwrap();
    let (mut store, run) = store_with(&plan);
    let task_id = plan.tasks[0].id;
    let mut engine = Engine::new(&mut store, run).unwrap();
    engine.approve_plan().unwrap();
    let mut exec = ScriptedExecutor::new().with(
        "调查现状",
        outcome().artifact("report").reporting("调查结论"),
    );
    let reports = drive(&mut engine, &mut exec, 4).unwrap();
    assert_eq!(
        engine.store.task_state(run, task_id).unwrap(),
        Some(TaskState::Succeeded),
        "report 应按任务声明的 investigation_report 登记并通过门禁：{reports:?}"
    );
    let evidence = engine.store.evidence(run, task_id).unwrap();
    assert!(evidence
        .artifacts
        .iter()
        .any(|artifact| artifact.kind == "investigation_report"));
}

/// 复现基线由引擎自跑：Agent 谎报 Before 通过（`; echo $?` 就能做到）无效，
/// 且基线命令不按 After 重跑。
#[test]
fn engine_runs_reproduction_baseline_and_ignores_agent_claim() {
    let mut reproduce =
        TaskSpec::new("复现问题", "investigator", Access::Read).reproduction_baseline("repro");
    reproduce.checks.push(crate::plan::CheckSpec {
        check_id: "repro".into(),
        command: "false".into(),
        timeout_secs: 30,
        env_whitelist: None,
    });
    let reproduce_id = reproduce.id;
    let plan = Plan {
        objective: "o".into(),
        workflow: "w".into(),
        workflow_version: 1,
        tasks: vec![reproduce],
        max_parallel: 1,
    };
    plan.validate().unwrap();
    let ws = tempfile::tempdir().unwrap();
    let (mut store, run) = store_with(&plan);
    let mut engine = Engine::new(&mut store, run)
        .unwrap()
        .with_workspace(ws.path());
    engine.approve_plan().unwrap();
    let mut exec = ScriptedExecutor::new().with(
        "复现问题",
        outcome()
            .check("repro", CheckPhase::Before, true)
            .reproduction_command("repro", "false"),
    );
    let reports = drive(&mut engine, &mut exec, 4).unwrap();
    assert_eq!(
        engine.store.task_state(run, reproduce_id).unwrap(),
        Some(TaskState::Succeeded),
        "{reports:?}"
    );

    let checks: Vec<_> = engine
        .store
        .evidence(run, reproduce_id)
        .unwrap()
        .checks
        .into_iter()
        .filter(|check| check.check_id == "repro")
        .collect();
    let before: Vec<_> = checks
        .iter()
        .filter(|check| check.phase == CheckPhase::Before)
        .collect();
    assert_eq!(
        before.len(),
        1,
        "Agent 自报的 Before 应以引擎结果为准：{checks:?}"
    );
    assert_eq!(before[0].source, crate::domain::CheckSource::Engine);
    assert!(!before[0].passed, "命令 false 应判基线失败");
    assert!(
        checks.iter().all(|check| check.phase == CheckPhase::Before),
        "基线不应按 After 重跑：{checks:?}"
    );
}
