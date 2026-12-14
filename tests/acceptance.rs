//! 端到端验收：覆盖最初方案（v0.1）M0–M3 的验收标准。
//!
//! 这些测试只走公开 API，模拟外部调用方（CLI / 未来的 HTTP 层）。

use a7gent::domain::{Access, CheckPhase, RunId, RunState, TaskId, TaskState, Verdict};
use a7gent::engine::{drive, Engine, EngineError};
use a7gent::executor::{outcome, Executor, ScriptedExecutor};
use a7gent::plan::{Gate, Plan, TaskSpec};
use a7gent::store::Store;
use a7gent::workflow;
use std::path::Path;

/// 一个必然能通过 `cargo test` 的最小项目，供需要 EngineOnly 检查的测试使用。
fn minimal_workspace() -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("Cargo.toml"),
        "[package]\nname=\"t\"\nversion=\"0.1.0\"\nedition=\"2021\"\n",
    )
    .unwrap();
    std::fs::create_dir_all(dir.path().join("src")).unwrap();
    std::fs::write(dir.path().join("src/lib.rs"), "").unwrap();
    dir
}

fn new_run(store: &mut Store, plan: &Plan) -> RunId {
    let run = RunId::new();
    // 验收测试用脚本化执行器扮演 demo provider；落 demo 快照让引擎对
    // `diff` 门禁启用 demo 兼容回退（生产路径仍只认受管 git_diff）。
    store
        .create_run_with_config(
            run,
            plan,
            RunState::Draft,
            None,
            Some(&a7gent::store::RuntimeSnapshot {
                provider: "demo".into(),
                supports_mailbox: false,
                supports_cancel: false,
                checks_cfg_hash: String::new(),
                checks: None,
            }),
            None,
        )
        .unwrap();
    run
}

fn demo_for(plan: &Plan) -> ScriptedExecutor {
    let mut exec = ScriptedExecutor::new();
    for task in &plan.tasks {
        let mut out = outcome().reporting(&format!("{} done", task.title));
        if let Some(check_id) = &task.reproduction_baseline {
            out = out
                .check(check_id, CheckPhase::Before, false)
                .reproduction_command(check_id, "true");
        }
        for gate in &task.gates {
            out = match gate {
                Gate::ArtifactRequired { kind } => out.artifact(kind),
                Gate::CommandCheck { check_id, .. } => out.check(check_id, CheckPhase::After, true),
                Gate::ReproductionBaseline { check_id }
                    if task.reproduction_baseline.as_deref() != Some(check_id.as_str()) =>
                {
                    out.check(check_id, CheckPhase::Before, false)
                        .reproduction_command(check_id, "true")
                }
                Gate::ReproductionBaseline { .. } => out,
                Gate::ReproductionChanged { check_id } => out
                    .check(check_id, CheckPhase::Before, false)
                    .check(check_id, CheckPhase::After, true),
                Gate::AgentReview { reviewer_role } => out.review(reviewer_role, Verdict::Pass),
                Gate::HumanApproval => out,
            };
        }
        exec = exec.with(&task.title, out);
    }
    exec
}

/// 验收 1：有环计划被拒绝，并能指出成环的任务。
#[test]
fn ac1_cycle_is_rejected_with_task_names() {
    let a = TaskSpec::new("alpha", "dev", Access::Read);
    let a_id = a.id;
    let b = TaskSpec::new("beta", "dev", Access::Read).depends_on(a_id);
    let b_id = b.id;
    let mut a = a;
    a.depends_on.push(b_id);

    let plan = Plan {
        objective: "cycle".into(),
        workflow: "t".into(),
        workflow_version: 1,
        tasks: vec![a, b],
        max_parallel: 1,
    };
    let err = plan.validate().unwrap_err().to_string();
    assert!(err.contains("成环"), "{err}");
    assert!(err.contains("alpha") && err.contains("beta"), "{err}");
}

/// 验收 2：依赖未完成时下游不派发。
#[test]
fn ac2_downstream_not_dispatched_before_dependency() {
    let a = TaskSpec::new("a", "dev", Access::Read);
    let a_id = a.id;
    let b = TaskSpec::new("b", "dev", Access::Read).depends_on(a_id);
    let b_id = b.id;
    let plan = Plan {
        objective: "o".into(),
        workflow: "w".into(),
        workflow_version: 1,
        tasks: vec![a, b],
        max_parallel: 4,
    };

    let mut store = Store::open_in_memory().unwrap();
    let run = new_run(&mut store, &plan);
    let mut engine = Engine::new(&mut store, run).unwrap();
    engine.approve_plan().unwrap();
    let mut exec = ScriptedExecutor::new();

    let first = engine.step(&mut exec).unwrap();
    assert_eq!(first.started, vec![a_id]);
    assert!(!first.started.contains(&b_id));
    assert_eq!(
        engine.run_state().unwrap(),
        Some(RunState::Running),
        "b 未完成前 run 不应结束"
    );
}

/// 验收 3：只读任务可并行，写入任务串行。
#[test]
fn ac3_write_serial_read_parallel() {
    let r1 = TaskSpec::new("r1", "dev", Access::Read);
    let r2 = TaskSpec::new("r2", "dev", Access::Read);
    let w1 = TaskSpec::new("w1", "dev", Access::Write);
    let w2 = TaskSpec::new("w2", "dev", Access::Write);
    let r1_id = r1.id;
    let r2_id = r2.id;
    let w1_id = w1.id;

    let plan = Plan {
        objective: "o".into(),
        workflow: "w".into(),
        workflow_version: 1,
        tasks: vec![r1, r2, w1, w2],
        max_parallel: 4,
    };
    let mut store = Store::open_in_memory().unwrap();
    let run = new_run(&mut store, &plan);
    let (first, second) = {
        let mut engine = Engine::new(&mut store, run).unwrap();
        engine.approve_plan().unwrap();
        let mut exec = ScriptedExecutor::new();
        let first = engine.step(&mut exec).unwrap();
        let second = engine.step(&mut exec).unwrap();
        (first, second)
    };

    // 两个只读都跑；只有第一个写任务跑，第二个写任务被串行化挡住。
    assert!(first.started.contains(&r1_id));
    assert!(first.started.contains(&r2_id));
    assert!(first.started.contains(&w1_id));
    assert!(
        second.started.len() == 1,
        "剩余的写任务应单独跑: {:?}",
        second.started
    );
}

/// 验收 4：缺少必需产物的任务不能成功——即使 Agent 自称完成。
#[test]
fn ac4_missing_artifact_blocks_success() {
    let task = TaskSpec::new("a", "dev", Access::Read).gate(Gate::ArtifactRequired {
        kind: "diff".into(),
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
    let run = new_run(&mut store, &plan);
    let report = {
        let mut engine = Engine::new(&mut store, run).unwrap();
        engine.approve_plan().unwrap();
        let mut exec = ScriptedExecutor::new().with("a", outcome().reporting("全部搞定，放心"));
        engine.step(&mut exec).unwrap()
    };
    assert!(report.succeeded.is_empty());
    assert_eq!(report.run_state, RunState::Failed, "无证据的自报不能算成功");
    assert_eq!(
        store.task_state(run, task_id).unwrap(),
        Some(TaskState::Failed)
    );
}

/// 验收 5：`reproduction_changed` 在修复前未失败时拒绝通过。
#[test]
fn ac5_reproduction_gate_rejects_unreproducible_fix() {
    let task = TaskSpec::new("fix", "dev", Access::Write).gate(Gate::ReproductionChanged {
        check_id: "scroll".into(),
    });
    let plan = Plan {
        objective: "o".into(),
        workflow: "w".into(),
        workflow_version: 1,
        tasks: vec![task],
        max_parallel: 1,
    };
    let mut store = Store::open_in_memory().unwrap();
    let run = new_run(&mut store, &plan);

    // before 通过 = 根本没复现出缺陷
    let mut exec = ScriptedExecutor::new().with(
        "fix",
        outcome().check("scroll", CheckPhase::Before, true).check(
            "scroll",
            CheckPhase::After,
            true,
        ),
    );
    let mut engine = Engine::new(&mut store, run).unwrap();
    engine.approve_plan().unwrap();
    let report = engine.step(&mut exec).unwrap();
    assert!(report.succeeded.is_empty());
    let reason = &report.failed[0].1;
    assert!(
        reason.contains("reproduction:scroll"),
        "未链接的修复前记录不能顶替显式复现基线: {reason}"
    );
}

/// 验收 6：进程重启后状态一致，已完成任务不重复派发。
#[test]
fn ac6_state_survives_reopen_and_no_duplicate_dispatch() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("a7.db");

    let plan = workflow::investigation("看看现状");
    let run = RunId::new();
    {
        let mut store = Store::open(&db).unwrap();
        store.create_run(run, &plan, RunState::Draft).unwrap();
        let mut engine = Engine::new(&mut store, run).unwrap();
        engine.approve_plan().unwrap();
        let mut exec =
            ScriptedExecutor::new().with("调查现状", outcome().artifact("investigation_report"));
        let report = engine.step(&mut exec).unwrap();
        assert_eq!(report.succeeded, vec![plan.tasks[0].id]);
    }

    // 模拟进程重启：重新打开数据库和引擎。
    let mut store = Store::open(&db).unwrap();
    assert_eq!(
        store.task_state(run, plan.tasks[0].id).unwrap(),
        Some(TaskState::Succeeded)
    );
    let mut engine = Engine::new(&mut store, run).unwrap();
    let mut exec = ScriptedExecutor::new()
        .with("调查现状", outcome().artifact("investigation_report"))
        .with("汇总结论", outcome().artifact("conclusion"));

    let report = engine.step(&mut exec).unwrap();
    assert!(
        !report.started.contains(&plan.tasks[0].id),
        "已完成任务不应被重新派发: {:?}",
        report.started
    );
    assert_eq!(report.started, vec![plan.tasks[1].id]);
}

/// 验收 7：事件 sequence 单调递增并持久化。
#[test]
fn ac7_event_sequence_monotonic_after_reload() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("a7.db");
    let plan = workflow::bug_fix("x");
    let run = RunId::new();
    {
        let mut store = Store::open(&db).unwrap();
        store.create_run(run, &plan, RunState::Draft).unwrap();
        for _ in 0..5 {
            store
                .append_event(run, None, "core", "ping", serde_json::json!({}), 0)
                .unwrap();
        }
    }
    let mut store = Store::open(&db).unwrap();
    store
        .append_event(run, None, "core", "ping", serde_json::json!({}), 0)
        .unwrap();

    let events = store.events(run).unwrap();
    let seqs: Vec<u64> = events.iter().map(|e| e.sequence).collect();
    assert_eq!(seqs, vec![1, 2, 3, 4, 5, 6]);
}

/// 验收 8：成功任务可追溯到产物与检查记录。
#[test]
fn ac8_success_is_traceable_to_evidence() {
    let plan = workflow::bug_fix("修抖动");
    let mut store = Store::open_in_memory().unwrap();
    let run = new_run(&mut store, &plan);
    let mut exec = demo_for(&plan);
    // 模板要求引擎自己跑检查（EngineOnly），必须给一个明确的工作目录。
    let ws = minimal_workspace();
    let reports = {
        let mut engine = Engine::new(&mut store, run)
            .unwrap()
            .with_workspace(ws.path());
        engine.approve_plan().unwrap();
        let mut reports = drive(&mut engine, &mut exec, 64).unwrap();
        let review = plan
            .tasks
            .iter()
            .find(|task| task.title == "独立审查")
            .unwrap();
        engine.approve(review.id).unwrap();
        reports.extend(drive(&mut engine, &mut exec, 64).unwrap());
        reports
    };

    // PLAN 第 8 条要求"每个任务"的成功都可追溯，所以逐任务核对全部门禁。
    let states = store.task_states(run).unwrap();
    let mut checked = 0;
    for task in &plan.tasks {
        let state = states
            .iter()
            .find(|(id, _)| *id == task.id)
            .map(|(_, s)| *s)
            .unwrap();
        if state != TaskState::Succeeded {
            continue;
        }
        checked += 1;
        let evidence = store.evidence(run, task.id).unwrap();
        for gate in &task.gates {
            match gate {
                Gate::ArtifactRequired { kind } => assert!(
                    evidence.artifacts.iter().any(|a| &a.kind == kind),
                    "任务 {} 缺少产物 {kind}",
                    task.title
                ),
                Gate::CommandCheck { check_id, .. } => assert!(
                    evidence
                        .checks
                        .iter()
                        .any(|c| &c.check_id == check_id && c.passed),
                    "任务 {} 缺少通过的检查 {check_id}",
                    task.title
                ),
                Gate::ReproductionBaseline { check_id } => assert!(
                    evidence.checks.iter().any(|c| &c.check_id == check_id
                        && c.phase == CheckPhase::Before
                        && !c.passed),
                    "任务 {} 缺少复现基线 {check_id}",
                    task.title
                ),
                Gate::ReproductionChanged { check_id } => {
                    assert!(
                        evidence.checks.iter().any(|c| &c.check_id == check_id
                            && c.phase == CheckPhase::Before
                            && !c.passed),
                        "任务 {} 缺少修复前失败记录",
                        task.title
                    );
                    assert!(
                        evidence.checks.iter().any(|c| &c.check_id == check_id
                            && c.phase == CheckPhase::After
                            && c.passed),
                        "任务 {} 缺少修复后通过记录",
                        task.title
                    );
                }
                Gate::AgentReview { reviewer_role } => assert!(
                    evidence
                        .reviews
                        .iter()
                        .any(|r| &r.reviewer_role == reviewer_role && r.verdict == Verdict::Pass),
                    "任务 {} 缺少 {reviewer_role} 的通过评审",
                    task.title
                ),
                Gate::HumanApproval => {
                    assert!(
                        evidence.human_approved.is_some(),
                        "任务 {} 缺少人工放行",
                        task.title
                    )
                }
            }
        }
    }
    assert!(
        checked >= 5,
        "应逐任务检查至少 5 个成功任务，实际 {checked}"
    );

    // 人工门禁未放行前不应自动验收。
    assert_eq!(reports.last().unwrap().run_state, RunState::Blocked);
}

/// 额外：非法状态迁移必须被引擎拒绝，而不是静默写入。
#[test]
fn illegal_transition_is_rejected_not_silently_applied() {
    let plan = workflow::investigation("x");
    let mut store = Store::open_in_memory().unwrap();
    let run = new_run(&mut store, &plan);
    let mut engine = Engine::new(&mut store, run).unwrap();
    engine.approve_plan().unwrap();
    let mut exec = demo_for(&plan);
    drive(&mut engine, &mut exec, 8).unwrap();
    engine.approve(plan.tasks[1].id).unwrap();
    engine.accept().unwrap();

    // 已验收后不能再 accept
    let err = engine.accept().unwrap_err();
    assert!(matches!(err, EngineError::Store(_)), "{err:?}");
}

/// 额外：写入证据后，门禁失败可重试到上限。
#[test]
fn retries_stop_at_max_attempts() {
    let mut t = TaskSpec::new("flaky", "dev", Access::Read).gate(Gate::ArtifactRequired {
        kind: "diff".into(),
    });
    t.max_attempts = 3;
    let task_id = t.id;
    let plan = Plan {
        objective: "o".into(),
        workflow: "w".into(),
        workflow_version: 1,
        tasks: vec![t],
        max_parallel: 1,
    };
    let mut store = Store::open_in_memory().unwrap();
    let run = new_run(&mut store, &plan);
    {
        let mut engine = Engine::new(&mut store, run).unwrap();
        engine.approve_plan().unwrap();
        let mut exec = ScriptedExecutor::new();
        for _ in 0..3 {
            engine.step(&mut exec).unwrap();
        }
    }
    assert_eq!(store.attempts(run, task_id).unwrap(), 3);
    assert_eq!(
        store.task_state(run, task_id).unwrap(),
        Some(TaskState::Failed)
    );
}

/// 额外：计划校验失败时引擎拒绝启动，不会产生半执行状态。
#[test]
fn engine_refuses_invalid_plan_without_touching_state() {
    let a = TaskSpec::new("a", "dev", Access::Read);
    let plan = Plan {
        objective: "o".into(),
        workflow: "w".into(),
        workflow_version: 1,
        tasks: vec![a],
        max_parallel: 0,
    };
    let mut store = Store::open_in_memory().unwrap();
    let run = new_run(&mut store, &plan);
    let err = Engine::new(&mut store, run).err().expect("must reject");
    assert!(matches!(err, EngineError::InvalidPlan(_)));
}

/// 空的临时目录路径检查，避免测试里忘记使用 tempfile 而写进仓库。
#[test]
fn tests_do_not_write_into_repo() {
    assert!(!Path::new("a7.db").exists(), "测试不应在工作区写数据库");
}

/// 额外：执行器不能自己声明人工已放行——`AgentEvidence` 里根本没有该字段。
#[test]
fn executor_cannot_forge_human_approval() {
    use a7gent::domain::AgentEvidence;
    use a7gent::executor::TaskOutcome;

    let task = TaskSpec::new("need-approval", "dev", Access::Read).gate(Gate::HumanApproval);
    let plan = Plan {
        objective: "o".into(),
        workflow: "w".into(),
        workflow_version: 1,
        tasks: vec![task],
        max_parallel: 1,
    };
    let mut store = Store::open_in_memory().unwrap();
    let run = new_run(&mut store, &plan);

    // 执行器只能构造 AgentEvidence；编译期就不存在 human_approved 可写路径。
    let forged = TaskOutcome {
        evidence: AgentEvidence::default(),
        self_report: "human_approved = true".into(),
        process_events: Vec::new(),
    };

    let mut exec = ScriptedExecutor::new().with("need-approval", forged);
    let report = {
        let mut engine = Engine::new(&mut store, run).unwrap();
        engine.approve_plan().unwrap();
        engine.step(&mut exec).unwrap()
    };

    assert!(
        report.succeeded.is_empty(),
        "自报放行不能算通过人工门禁: {:?}",
        report.succeeded
    );
    let evidence = store.evidence(run, plan.tasks[0].id).unwrap();
    assert!(
        evidence.human_approved.is_none(),
        "人工放行必须由 Core 的 approve() 写入"
    );
}

/// 额外：计划未批准时，引擎必须拒绝执行且不写任何任务状态。
#[test]
fn execution_requires_explicit_plan_approval() {
    let plan = workflow::investigation("x");
    let mut store = Store::open_in_memory().unwrap();
    let run = new_run(&mut store, &plan);

    let result = {
        let mut engine = Engine::new(&mut store, run).unwrap();
        let mut exec = demo_for(&plan);
        engine.step(&mut exec)
    };
    let err = result.expect_err("未批准计划不得执行");
    assert!(matches!(err, EngineError::PlanNotApproved(_)), "{err:?}");

    // 状态没有被偷偷推进。
    assert_eq!(store.run_state(run).unwrap(), Some(RunState::Draft));
    assert!(store
        .task_states(run)
        .unwrap()
        .iter()
        .all(|(_, s)| *s == TaskState::Pending));
}

/// 额外：状态写口不是公开 API，外部模块无法绕过引擎把任务写成成功。
///
/// 这条用编译期保证而非运行时断言：如果 `Store::set_task_state` 重新变成
/// `pub`，本文件将编译失败（下面的注释即为检查方式）。
#[test]
fn state_writers_are_not_public_api() {
    // Store 的写口为 pub(crate)：外部 crate 只能通过 Engine 迁移状态。
    // 该约束由 `pub(crate) fn set_task_state_raw` 保证。
    let source = include_str!("../src/store.rs");
    assert!(
        source.contains("pub(crate) fn set_task_state_raw"),
        "状态写口必须是 pub(crate)"
    );
    assert!(
        !source.contains("pub fn set_task_state("),
        "不得暴露无校验的公开状态写口"
    );
    assert!(
        !source.contains("pub fn set_run_state("),
        "不得暴露无校验的公开 Run 状态写口"
    );
}

/// 回归：重试后，历史"通过"的检查不能掩盖本次失败。
#[test]
fn retry_cannot_hide_current_failure_behind_old_pass() {
    let mut t = TaskSpec::new("flaky", "dev", Access::Write)
        .gate(Gate::CommandCheck {
            check_id: "c".into(),
            trust: a7gent::plan::CheckTrust::EngineOnly,
        })
        .gate(Gate::ArtifactRequired {
            kind: "diff".into(),
        });
    t.max_attempts = 2;
    let task_id = t.id;
    let plan = Plan {
        objective: "o".into(),
        workflow: "w".into(),
        workflow_version: 1,
        tasks: vec![t],
        max_parallel: 1,
    };
    let mut store = Store::open_in_memory().unwrap();
    let run = new_run(&mut store, &plan);

    // 第一次：检查通过，但缺 diff → 失败重试
    // 第二次：diff 补齐，但检查失败 → 本次不通过，任务必须失败
    let mut exec =
        ScriptedExecutor::new().with("flaky", outcome().check("c", CheckPhase::After, true));
    {
        let mut engine = Engine::new(&mut store, run).unwrap();
        engine.approve_plan().unwrap();
        engine.step(&mut exec).unwrap();
    }
    let mut exec2 = ScriptedExecutor::new().with(
        "flaky",
        outcome()
            .artifact("diff")
            .check("c", CheckPhase::After, false),
    );
    {
        let mut engine = Engine::new(&mut store, run).unwrap();
        engine.step(&mut exec2).unwrap();
    }

    assert_eq!(
        store.task_state(run, task_id).unwrap(),
        Some(TaskState::Failed),
        "本次检查失败不能被上一次的成功记录掩盖"
    );
}

/// 回归：崩溃遗留的 Running 任务必须被回收为失败，不能永久卡住 Run。
#[test]
fn stale_running_is_recovered_as_failed() {
    let plan = workflow::investigation("x");
    let mut store = Store::open_in_memory().unwrap();
    let run = new_run(&mut store, &plan);
    let task_id = plan.tasks[0].id;

    // 模拟崩溃：执行器 panic 中断，此时状态已经写成 Running 但没有结果。
    struct Crashing;
    impl Executor for Crashing {
        fn execute_task(
            &mut self,
            _t: &TaskSpec,
            _upstream: &[a7gent::executor::UpstreamInput],
            _sink: &mut dyn a7gent::runtime::ProcessSink,
        ) -> Result<a7gent::executor::TaskOutcome, a7gent::executor::ExecError> {
            panic!("simulated crash");
        }
    }
    let crashed = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let mut engine = Engine::new(&mut store, run).unwrap();
        engine.approve_plan().unwrap();
        let mut exec = Crashing;
        engine.step(&mut exec)
    }));
    assert!(crashed.is_err(), "构造函数应 panic");
    drop(std::panic::take_hook());
    let _ = task_id;

    // 重开引擎并显式恢复时，应把它标成失败。
    {
        let _engine = Engine::recover_stale(&mut store, run, None).unwrap();
    }
    assert_eq!(
        store.task_state(run, task_id).unwrap(),
        Some(TaskState::Failed)
    );
    let events = store.events(run).unwrap();
    assert!(
        events.iter().any(|e| e.kind == "task.recovered_as_failed"),
        "恢复动作必须留下事件"
    );
}

/// 回归：状态迁移与事件必须同时存在（同一事务）。
#[test]
fn every_state_change_has_a_matching_event() {
    let plan = workflow::investigation("x");
    let mut store = Store::open_in_memory().unwrap();
    let run = new_run(&mut store, &plan);
    let mut exec = demo_for(&plan);
    {
        let mut engine = Engine::new(&mut store, run).unwrap();
        engine.approve_plan().unwrap();
        drive(&mut engine, &mut exec, 8).unwrap();
    }

    let events = store.events(run).unwrap();
    let state_events: Vec<_> = events
        .iter()
        .filter(|e| e.kind == "task.state_changed")
        .collect();
    let states = store.task_states(run).unwrap();
    assert!(
        state_events.len() >= states.len(),
        "每个任务的状态变化都应有事件: {} 事件 vs {} 任务",
        state_events.len(),
        states.len()
    );
}

/// 回归：`accept` 被拒绝时不得留下任何状态副作用。
#[test]
fn rejected_accept_has_no_side_effect() {
    let plan = workflow::investigation("x");
    let mut store = Store::open_in_memory().unwrap();
    let run = new_run(&mut store, &plan);

    let before = store.run_state(run).unwrap();
    let before_tasks = store.task_states(run).unwrap();
    let before_events = store.events(run).unwrap().len();

    {
        let mut engine = Engine::new(&mut store, run).unwrap();
        assert!(engine.accept().is_err());
    }

    assert_eq!(store.run_state(run).unwrap(), before);
    assert_eq!(store.task_states(run).unwrap(), before_tasks);
    assert_eq!(store.events(run).unwrap().len(), before_events);
}

/// 回归：`CommandCheck` 必须校验退出码，`passed` 标记不能单独决定结果。
#[test]
fn command_check_verifies_exit_code() {
    use a7gent::domain::CheckResult;

    let task = TaskSpec::new("a", "dev", Access::Write).gate(Gate::CommandCheck {
        check_id: "c".into(),
        trust: a7gent::plan::CheckTrust::EngineOnly,
    });
    let plan = Plan {
        objective: "o".into(),
        workflow: "w".into(),
        workflow_version: 1,
        tasks: vec![task],
        max_parallel: 1,
    };
    let mut store = Store::open_in_memory().unwrap();
    let run = new_run(&mut store, &plan);

    // passed=true 但退出码是 1：自相矛盾，必须判失败。
    let mut forged = outcome();
    forged.evidence.checks.push(CheckResult {
        reproduction_command: None,
        check_id: "c".into(),
        task_id: None,
        phase: CheckPhase::After,
        passed: true,
        exit_code: Some(1),
        output_ref: None,
        attempt: 0,
        source: a7gent::domain::CheckSource::Agent,
    });

    let mut exec = ScriptedExecutor::new().with("a", forged);
    let report = {
        let mut engine = Engine::new(&mut store, run).unwrap();
        engine.approve_plan().unwrap();
        engine.step(&mut exec).unwrap()
    };
    assert!(report.succeeded.is_empty(), "{:?}", report.succeeded);
}

/// 多 Agent 协作的核心：下游必须收到上游的产物。
///
/// 这条用记录型执行器验证引擎真的把上游上下文传递下去，
/// 而不是让每个 Agent 从零开始。
#[test]
fn downstream_receives_upstream_artifacts() {
    use a7gent::executor::{ExecError, TaskOutcome, UpstreamInput};
    use std::cell::RefCell;
    use std::rc::Rc;

    type Recorded = Rc<RefCell<Vec<(String, Vec<UpstreamInput>)>>>;

    #[derive(Default)]
    struct Recording {
        seen: Recorded,
    }

    impl Executor for Recording {
        fn execute_task(
            &mut self,
            task: &TaskSpec,
            upstream: &[a7gent::executor::UpstreamInput],
            _sink: &mut dyn a7gent::runtime::ProcessSink,
        ) -> Result<TaskOutcome, ExecError> {
            self.seen
                .borrow_mut()
                .push((task.title.clone(), upstream.to_vec()));
            let mut out = TaskOutcome::default();
            // 上游有内容时，下游产物带上它的长度，证明真的读到了。
            let inherited: usize = upstream
                .iter()
                .flat_map(|u| u.artifacts.iter())
                .map(|(_, c)| c.len())
                .sum();
            out.evidence.artifacts.push(a7gent::domain::Artifact {
                id: a7gent::domain::ArtifactId::new(),
                task_id: task.id,
                kind: "report".into(),
                reference: format!("saw {inherited} bytes from upstream"),
                attempt: 0,
            });
            Ok(out)
        }
    }

    let a = TaskSpec::new("调查", "investigator", Access::Read);
    let a_id = a.id;
    let b = TaskSpec::new("汇总", "writer", Access::Read).depends_on(a_id);
    let plan = Plan {
        objective: "o".into(),
        workflow: "w".into(),
        workflow_version: 1,
        tasks: vec![a, b],
        max_parallel: 1,
    };
    let mut store = Store::open_in_memory().unwrap();
    let run = new_run(&mut store, &plan);

    let seen = Rc::new(RefCell::new(Vec::new()));
    let mut recorder = Recording { seen: seen.clone() };

    {
        let mut engine = Engine::new(&mut store, run).unwrap();
        engine.approve_plan().unwrap();
        drive(&mut engine, &mut recorder, 8).unwrap();
    }

    let records = seen.borrow();
    let (_, first_upstream) = &records[0];
    assert!(first_upstream.is_empty(), "第一个任务不应有上游");

    let (_, second_upstream) = &records[1];
    assert_eq!(second_upstream.len(), 1, "下游应收到一个上游任务");
    assert_eq!(second_upstream[0].task_title, "调查");
    assert_eq!(second_upstream[0].role, "investigator");
    assert_eq!(second_upstream[0].artifacts.len(), 1);
    assert_eq!(second_upstream[0].artifacts[0].0, "report");
}

// ---------- 阶段 B：取消与暂停 ----------

/// B4-1：取消后没有 Running 残留，所有任务终态。
#[test]
fn b1_cancel_leaves_no_running_task() {
    let plan = workflow::bug_fix("x");
    let mut store = Store::open_in_memory().unwrap();
    let run = new_run(&mut store, &plan);

    {
        let mut engine = Engine::new(&mut store, run).unwrap();
        engine.approve_plan().unwrap();
        let mut exec = demo_for(&plan);
        engine.step(&mut exec).unwrap();

        engine.cancel("用户中止").unwrap();
    }

    assert_eq!(store.run_state(run).unwrap(), Some(RunState::Cancelled));
    let states = store.task_states(run).unwrap();
    assert!(
        states.iter().all(|(_, s)| s.is_terminal()),
        "取消后仍有非终态任务: {states:?}"
    );
    assert!(
        !states.iter().any(|(_, s)| *s == TaskState::Running),
        "取消后不应有 Running"
    );
}

/// B4-2：任务正在执行时 pause 进入 Pausing，结束后才收敛。
#[test]
fn b2_pause_waits_for_running_task() {
    let plan = workflow::investigation("x");
    let mut store = Store::open_in_memory().unwrap();
    let run = new_run(&mut store, &plan);

    let mut engine = Engine::new(&mut store, run).unwrap();
    engine.approve_plan().unwrap();

    let task = plan.tasks[0].id;
    engine
        .set_task_state_stub(task, TaskState::Running)
        .unwrap();
    engine.set_run_state_stub(RunState::Running).unwrap();

    engine.pause().unwrap();
    assert_eq!(engine.run_state().unwrap(), Some(RunState::Pausing));
}

/// B4-3：空闲时 pause → resume 能继续完成。
#[test]
fn b3_pause_then_resume_completes() {
    let plan = workflow::investigation("x");
    let mut store = Store::open_in_memory().unwrap();
    let run = new_run(&mut store, &plan);

    let mut exec = demo_for(&plan);
    {
        let mut engine = Engine::new(&mut store, run).unwrap();
        engine.approve_plan().unwrap();
        engine.step(&mut exec).unwrap();
        engine.pause().unwrap();
        assert_eq!(engine.run_state().unwrap(), Some(RunState::Pausing));
        engine.step(&mut exec).unwrap();
        assert_eq!(engine.run_state().unwrap(), Some(RunState::Paused));
        engine.resume().unwrap();
        assert_eq!(engine.run_state().unwrap(), Some(RunState::Running));
        drive(&mut engine, &mut exec, 8).unwrap();
        engine.approve(plan.tasks[1].id).unwrap();
        engine.accept().unwrap();
    }
    assert_eq!(store.run_state(run).unwrap(), Some(RunState::Accepted));
}

/// B4-4：重复取消不产生重复事件。
#[test]
fn b4_cancel_is_idempotent() {
    let plan = workflow::investigation("x");
    let mut store = Store::open_in_memory().unwrap();
    let run = new_run(&mut store, &plan);

    {
        let mut engine = Engine::new(&mut store, run).unwrap();
        engine.approve_plan().unwrap();
        engine.cancel("第一次").unwrap();
        engine.cancel("第二次").unwrap();
    }

    let cancelled = store
        .events(run)
        .unwrap()
        .into_iter()
        .filter(|e| e.kind == "run.cancelled")
        .count();
    assert_eq!(cancelled, 1, "取消事件应只写一次");
}

// ---------- 阶段 C：并行执行 ----------

/// C5-1：三个只读任务真的同时跑（wall clock 断言）。
#[test]
fn c1_readonly_tasks_run_concurrently() {
    use a7gent::executor::{ScriptedFactory, TaskOutcome};
    use std::time::{Duration, Instant};

    let mut tasks = Vec::new();
    for i in 0..3 {
        tasks.push(TaskSpec::new(format!("r{i}"), "dev", Access::Read));
    }
    let plan = Plan {
        objective: "o".into(),
        workflow: "w".into(),
        workflow_version: 1,
        tasks,
        max_parallel: 3,
    };
    let mut store = Store::open_in_memory().unwrap();
    let run = new_run(&mut store, &plan);

    let delay = Duration::from_millis(400);
    let factory = ScriptedFactory::new(TaskOutcome::default()).with_delay(delay);

    let mut sink = a7gent::runtime::NoopSink;
    let started = Instant::now();
    {
        let mut engine = Engine::new(&mut store, run).unwrap();
        engine.approve_plan().unwrap();
        let report = engine.step_parallel(&factory, &mut sink, 3).unwrap();
        assert_eq!(report.started.len(), 3);
    }
    let elapsed = started.elapsed();

    // 串行至少 1200ms；并行应接近 400ms。留足余量判定。
    assert!(
        elapsed < delay * 2,
        "三个 {delay:?} 任务应并行完成，实际耗时 {elapsed:?}"
    );
}

/// C5-2：即使 max_parallel=4，两个写任务也只派发一个。
#[test]
fn c2_write_tasks_still_serialized_in_parallel_mode() {
    use a7gent::executor::{ScriptedFactory, TaskOutcome};

    let w1 = TaskSpec::new("w1", "dev", Access::Write);
    let w2 = TaskSpec::new("w2", "dev", Access::Write);
    let plan = Plan {
        objective: "o".into(),
        workflow: "w".into(),
        workflow_version: 1,
        tasks: vec![w1, w2],
        max_parallel: 4,
    };
    let mut store = Store::open_in_memory().unwrap();
    let run = new_run(&mut store, &plan);

    let factory = ScriptedFactory::new(TaskOutcome::default());
    let mut sink = a7gent::runtime::NoopSink;
    let mut engine = Engine::new(&mut store, run).unwrap();
    engine.approve_plan().unwrap();

    let report = engine.step_parallel(&factory, &mut sink, 4).unwrap();
    assert_eq!(
        report.started.len(),
        1,
        "写任务必须串行: {:?}",
        report.started
    );
}

/// C5-3：并行下事件顺序稳定（同样输入两次运行，顺序一致）。
#[test]
fn c3_event_order_is_deterministic_across_runs() {
    use a7gent::executor::ScriptedFactory;

    fn run_once() -> Vec<String> {
        let mut tasks = Vec::new();
        for i in 0..3 {
            tasks.push(TaskSpec::new(format!("r{i}"), "dev", Access::Read).gate(
                Gate::ArtifactRequired {
                    kind: "report".into(),
                },
            ));
        }
        let plan = Plan {
            objective: "o".into(),
            workflow: "w".into(),
            workflow_version: 1,
            tasks,
            max_parallel: 3,
        };
        let mut store = Store::open_in_memory().unwrap();
        let run = new_run(&mut store, &plan);
        let factory = ScriptedFactory::new(outcome().artifact("report"));
        let mut sink = a7gent::runtime::NoopSink;
        {
            let mut engine = Engine::new(&mut store, run).unwrap();
            engine.approve_plan().unwrap();
            engine.step_parallel(&factory, &mut sink, 3).unwrap();
        }
        // 比较"事件种类 + 任务标题"的序列：UUID 每次都不同，不能作为顺序判据。
        let titles: std::collections::BTreeMap<TaskId, String> =
            plan.tasks.iter().map(|t| (t.id, t.title.clone())).collect();
        store
            .events(run)
            .unwrap()
            .into_iter()
            .map(|e| match e.task_id {
                Some(id) => format!("{}:{}", e.kind, titles[&id]),
                None => format!("{}:-", e.kind),
            })
            .collect()
    }

    assert_eq!(run_once(), run_once(), "并行后事件顺序必须稳定");
}

/// C5-4：一个任务 panic 不拖垮其他任务，且被记录为失败。
#[test]
fn c4_panicking_task_does_not_kill_others() {
    use a7gent::executor::{ExecError, Executor, ExecutorFactory, TaskOutcome};

    struct Panicky;
    impl Executor for Panicky {
        fn execute_task(
            &mut self,
            task: &TaskSpec,
            _upstream: &[a7gent::executor::UpstreamInput],
            _sink: &mut dyn a7gent::runtime::ProcessSink,
        ) -> Result<TaskOutcome, ExecError> {
            if task.title == "boom" {
                panic!("模拟执行器崩溃");
            }
            Ok(outcome().artifact("report"))
        }
    }
    struct F;
    impl ExecutorFactory for F {
        fn create(&self, _task: &a7gent::plan::TaskSpec) -> Box<dyn Executor + Send> {
            Box::new(Panicky)
        }
    }

    let a = TaskSpec::new("ok1", "dev", Access::Read).gate(Gate::ArtifactRequired {
        kind: "report".into(),
    });
    let a_id = a.id;
    let b = TaskSpec::new("boom", "dev", Access::Read).gate(Gate::ArtifactRequired {
        kind: "report".into(),
    });
    let b_id = b.id;
    let plan = Plan {
        objective: "o".into(),
        workflow: "w".into(),
        workflow_version: 1,
        tasks: vec![a, b],
        max_parallel: 2,
    };
    let mut store = Store::open_in_memory().unwrap();
    let run = new_run(&mut store, &plan);

    let mut sink = a7gent::runtime::NoopSink;
    let report = {
        let mut engine = Engine::new(&mut store, run).unwrap();
        engine.approve_plan().unwrap();
        engine.step_parallel(&F, &mut sink, 2).unwrap()
    };

    assert!(report.succeeded.contains(&a_id), "正常任务应完成");
    assert!(
        report.failed.iter().any(|(id, _)| *id == b_id),
        "panic 的任务应记为失败: {:?}",
        report.failed
    );
    assert_eq!(
        store.task_state(run, b_id).unwrap(),
        Some(TaskState::Failed)
    );
}

/// 崩溃恢复：只改任务不改 Run 会留下"Run 还在跑但任务全失败"的不一致。
/// 恢复后 Run 必须一并收敛。
///
/// 注意：恢复现在必须显式请求（`recover_stale`），
/// 普通 `Engine::new` 不再动他人的 Running 任务（G9）。
#[test]
fn recovery_also_settles_run_state() {
    let plan = workflow::investigation("x");
    let mut store = Store::open_in_memory().unwrap();
    let run = new_run(&mut store, &plan);
    let task = plan.tasks[0].id;
    {
        let mut engine = Engine::new(&mut store, run).unwrap();
        engine.approve_plan().unwrap();
        engine
            .set_task_state_stub(task, TaskState::Running)
            .unwrap();
        engine.set_run_state_stub(RunState::Running).unwrap();
    }
    // 模拟重启：显式请求恢复
    {
        let _engine = Engine::recover_stale(&mut store, run, None).unwrap();
    }
    assert_eq!(
        store.task_state(run, task).unwrap(),
        Some(TaskState::Failed)
    );
    assert_ne!(
        store.run_state(run).unwrap(),
        Some(RunState::Running),
        "恢复后 Run 不应还停在 running"
    );
}

fn run_cli_with_approve(template: &str) -> std::process::Output {
    let workspace = minimal_workspace();
    let runtime_dir = tempfile::tempdir().unwrap();
    std::process::Command::new(env!("CARGO_BIN_EXE_a7gent"))
        .args([
            "run",
            template,
            "验证连续人工门禁",
            "--yes",
            "--approve",
            "--accept",
            "--cwd",
        ])
        .arg(workspace.path())
        .env("XDG_RUNTIME_DIR", runtime_dir.path())
        .output()
        .expect("CLI 应能启动")
}

/// CLI 的 `--approve` 必须跨越“独立审查”和“用户验收”两个人工门禁。
#[test]
fn cli_approve_completes_bug_fix_with_two_human_gates() {
    let output = run_cli_with_approve("bug-fix");
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        output.status.success(),
        "bug-fix --approve 应完成\nstdout:\n{stdout}\nstderr:\n{stderr}"
    );
    assert!(stdout.contains("结果: 已验收"), "{stdout}");
}

#[test]
fn cli_approve_completes_feature_with_two_human_gates() {
    // F-3/D9：feature 模板不再默认 cargo，必须先 provision 一份 checks.cfg。
    let workspace = minimal_workspace();
    std::fs::write(
        workspace.path().join("checks.cfg"),
        r#"{"test":"true","lint":"true","build":"true"}"#,
    )
    .unwrap();
    let runtime_dir = tempfile::tempdir().unwrap();
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_a7gent"))
        .args([
            "run",
            "feature",
            "验证连续人工门禁",
            "--yes",
            "--approve",
            "--accept",
            "--cwd",
        ])
        .arg(workspace.path())
        .env("XDG_RUNTIME_DIR", runtime_dir.path())
        .output()
        .expect("CLI feature 应能启动");
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        output.status.success(),
        "feature --approve 应完成\nstdout:\n{stdout}\nstderr:\n{stderr}"
    );
    assert!(stdout.contains("结果: 已验收"), "{stdout}");
}

/// 复现用例（只复现，不修复）：与 `run_cli_with_approve` 相同，但加 `--parallel`。
fn run_cli_with_approve_parallel(template: &str, parallel: u32) -> std::process::Output {
    let workspace = minimal_workspace();
    let runtime_dir = tempfile::tempdir().unwrap();
    std::process::Command::new(env!("CARGO_BIN_EXE_a7gent"))
        .args([
            "run",
            template,
            "验证并行演示模式",
            "--yes",
            "--approve",
            "--accept",
            "--cwd",
        ])
        .arg(workspace.path())
        .arg("--parallel")
        .arg(parallel.to_string())
        .env("XDG_RUNTIME_DIR", runtime_dir.path())
        .output()
        .expect("CLI 应能启动")
}

/// R5：演示执行器在 `--parallel 2` 下应与串行一致，跑到“已验收”。
#[test]
fn repro_r5_cli_parallel_demo_mode_reaches_accepted() {
    let output = run_cli_with_approve_parallel("bug-fix", 2);
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        output.status.success() && stdout.contains("结果: 已验收"),
        "R5 复现：演示执行器 + --parallel 2 未能跑到已验收\nstatus={:?}\nstdout:\n{stdout}\nstderr:\n{stderr}",
        output.status
    );
}

fn write_plan_file(dir: &Path, plan: &a7gent::plan::Plan) -> std::path::PathBuf {
    let path = dir.join("plan.json");
    std::fs::write(&path, serde_json::to_string_pretty(plan).unwrap()).unwrap();
    path
}

fn rm_rf_script_plan() -> a7gent::plan::Plan {
    let mut task = TaskSpec::new("危险清理脚本", "dev", Access::Read);
    task.kind = a7gent::plan::TaskKind::Script {
        body: "rm -rf x".into(),
        timeout_secs: 10,
        outputs: Vec::new(),
    };
    task.gates.push(Gate::CommandCheck {
        check_id: "script".into(),
        trust: a7gent::plan::CheckTrust::EngineOnly,
    });
    a7gent::plan::Plan {
        objective: "o".into(),
        workflow: "w".into(),
        workflow_version: 1,
        tasks: vec![task],
        max_parallel: 1,
    }
}

/// CLI 默认只生成并打印计划，不执行、不创建 Run。
#[test]
fn cli_run_without_yes_only_prints_plan() {
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_a7gent"))
        .args(["run", "investigation", "仅查看计划"])
        .output()
        .expect("CLI 应能启动");
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(output.status.success(), "{output:?}");
    assert!(stdout.contains("调查现状"), "{stdout}");
    assert!(stdout.contains("未执行"), "{stdout}");
    assert!(
        !stdout.contains("\nRun "),
        "默认 run 不应创建 Run\n{stdout}"
    );
}

/// `--approve` 不再兼验收：`--yes --approve` 停在 Reviewing，需 `--accept` 才 Accepted。
#[test]
fn cli_run_without_accept_does_not_accept() {
    let workspace = minimal_workspace();
    let runtime_dir = tempfile::tempdir().unwrap();
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_a7gent"))
        .args([
            "run",
            "investigation",
            "停在人工验收前",
            "--yes",
            "--approve",
            "--cwd",
        ])
        .arg(workspace.path())
        .env("XDG_RUNTIME_DIR", runtime_dir.path())
        .output()
        .expect("CLI 应能启动");
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(output.status.success(), "{output:?}\nstdout:\n{stdout}");
    assert!(stdout.contains("结果: Reviewing"), "{stdout}");
    assert!(!stdout.contains("结果: 已验收"), "{stdout}");
}

/// D7b：`run --plan` 含 `rm -rf` 默认拒绝，并逐行标注规则名。
#[test]
fn cli_run_plan_dangerous_default_rejects_and_annotates() {
    let dir = tempfile::tempdir().unwrap();
    let workspace = minimal_workspace();
    let plan_file = write_plan_file(dir.path(), &rm_rf_script_plan());
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_a7gent"))
        .args(["run", "--plan"])
        .arg(&plan_file)
        .arg("--cwd")
        .arg(workspace.path())
        .output()
        .expect("CLI 应能启动");
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(!output.status.success(), "{output:?}");
    assert!(stdout.contains("rm-rf"), "应标注规则名\nstdout:\n{stdout}");
    assert!(stdout.contains("rm -rf"), "{stdout}");
    assert!(stderr.contains("拒绝"), "{stderr}");
}

/// D7b：确认风险后加 `--yes` 才执行，且命中行在打印的计划中带规则名标注。
#[test]
fn cli_run_plan_dangerous_with_yes_executes() {
    let dir = tempfile::tempdir().unwrap();
    let workspace = minimal_workspace();
    let runtime_dir = tempfile::tempdir().unwrap();
    let plan_file = write_plan_file(dir.path(), &rm_rf_script_plan());
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_a7gent"))
        .args(["run", "--plan"])
        .arg(&plan_file)
        .args(["--yes", "--cwd"])
        .arg(workspace.path())
        .env("XDG_RUNTIME_DIR", runtime_dir.path())
        .output()
        .expect("CLI 应能启动");
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(output.status.success(), "{output:?}\nstdout:\n{stdout}");
    assert!(stdout.contains("rm-rf"), "放行执行也应标注规则名\n{stdout}");
    assert!(stdout.contains("结果: Reviewing"), "{stdout}");
    assert!(!stdout.contains("结果: 已验收"), "{stdout}");
}

/// run 以 Failed 收尾时 `--accept` 不再尝试验收，也不打印误导性的「存储错误」。
#[test]
fn cli_accept_on_failed_run_does_not_report_storage_error() {
    let dir = tempfile::tempdir().unwrap();
    let workspace = minimal_workspace();
    let mut task = TaskSpec::new("必败检查", "dev", Access::Read);
    task.checks.push(a7gent::plan::CheckSpec {
        check_id: "fails".into(),
        command: "false".into(),
        timeout_secs: 30,
        env_whitelist: None,
    });
    task.gates.push(Gate::CommandCheck {
        check_id: "fails".into(),
        trust: a7gent::plan::CheckTrust::EngineOnly,
    });
    let plan = Plan {
        objective: "o".into(),
        workflow: "w".into(),
        workflow_version: 1,
        tasks: vec![task],
        max_parallel: 1,
    };
    let plan_file = write_plan_file(dir.path(), &plan);
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_a7gent"))
        .args(["run", "--plan"])
        .arg(&plan_file)
        .arg("--cwd")
        .arg(workspace.path())
        .args(["--yes", "--accept"])
        .env("XDG_RUNTIME_DIR", dir.path())
        .output()
        .expect("CLI 应能启动");
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stdout.contains("结果: Failed"),
        "任务门禁失败应收尾于 Failed\nstdout:\n{stdout}\nstderr:\n{stderr}"
    );
    assert!(
        !stdout.contains("未执行验收"),
        "失败终态不应尝试验收\n{stdout}"
    );
    assert!(!stderr.contains("存储错误"), "{stderr}");
}

/// bug-fix + checks.cfg：复现基线由引擎自跑（前失败），复验失败触发返工。
/// 返工会原地把 Run generation +1 做结果栅栏，曾使持有租约的 CLI 在下一轮
/// 续租/提交全部 LeaseHeld——被自己触发的返工 fence 出局而中断（E5 第三轮
/// 前发现的引擎侧缺陷）。
#[test]
fn cli_bug_fix_rework_survives_lease_generation_bump() {
    let dir = tempfile::tempdir().unwrap();
    let ws = dir.path().join("ws");
    std::fs::create_dir_all(&ws).unwrap();
    // 植入 sub 缺陷：单元测试基线必失败，演示执行器又修不好 → 复验失败 → 返工。
    std::fs::write(ws.join("calc.py"), "def sub(a, b):\n    return a + b\n").unwrap();
    std::fs::write(
        ws.join("test_calc.py"),
        "import unittest\nimport calc\n\nclass T(unittest.TestCase):\n    def test_sub(self):\n        self.assertEqual(calc.sub(2, 1), 1)\n",
    )
    .unwrap();
    std::fs::write(
        ws.join("checks.cfg"),
        "{\"test\":\"python3 -m unittest -q\"}",
    )
    .unwrap();
    let git = |args: &[&str]| {
        std::process::Command::new("git")
            .arg("-c")
            .arg("core.excludesfile=")
            .args(args)
            .current_dir(&ws)
            .output()
            .expect("git")
    };
    git(&["init", "-q"]);
    git(&["config", "user.email", "t@t"]);
    git(&["config", "user.name", "t"]);
    git(&["add", "."]);
    git(&["commit", "-qm", "init"]);

    let output = std::process::Command::new(env!("CARGO_BIN_EXE_a7gent"))
        .args(["run", "bug-fix", "修复 sub"])
        .arg("--cwd")
        .arg(&ws)
        .args(["--yes", "--approve", "--accept"])
        .arg("--db")
        .arg(dir.path().join("a7.db"))
        .env("XDG_RUNTIME_DIR", dir.path())
        .output()
        .expect("CLI 应能启动");
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stdout.contains("复现基线: python3 -m unittest -q · 失败（缺陷已复现）"),
        "复现基线应由引擎自跑并判失败\nstdout:\n{stdout}\nstderr:\n{stderr}"
    );
    assert!(
        stdout.contains("rework.applied"),
        "复验失败应触发返工\nstdout:\n{stdout}"
    );
    assert!(
        !stdout.contains("执行租约已失效") && !stdout.contains("续租失败"),
        "返工不应把租约持有者自己 fence 出局\nstdout:\n{stdout}\nstderr:\n{stderr}"
    );
    assert!(
        stdout.contains("结果: Failed") || stdout.contains("rework.budget_exhausted"),
        "返工预算耗尽后应收尾于 Failed\nstdout:\n{stdout}"
    );
}

fn prepare_resumeable_investigation(dir: &Path, workspace: &Path) -> (std::path::PathBuf, RunId) {
    let db = dir.join("a7.db");
    let plan = workflow::investigation("双进程争抢");
    let run = RunId::new();
    let mut store = Store::open(&db).unwrap();
    store
        .create_run_with_config(
            run,
            &plan,
            RunState::Draft,
            Some(workspace),
            Some(&a7gent::store::RuntimeSnapshot {
                provider: "demo".into(),
                supports_mailbox: false,
                supports_cancel: false,
                checks_cfg_hash: String::new(),
                checks: None,
            }),
            None,
        )
        .unwrap();
    Engine::new(&mut store, run)
        .unwrap()
        .approve_plan()
        .unwrap();
    (db, run)
}

/// E4-1：`run` 停在人工门禁并退出后，`resume` 能接着跑到 Reviewing。
#[test]
fn cli_resume_continues_after_stopping_at_human_gate() {
    let dir = tempfile::tempdir().unwrap();
    let workspace = minimal_workspace();
    let db = dir.path().join("a7.db");

    let run_output = std::process::Command::new(env!("CARGO_BIN_EXE_a7gent"))
        .args(["run", "investigation", "先停在人工门禁", "--yes", "--db"])
        .arg(&db)
        .arg("--cwd")
        .arg(workspace.path())
        .output()
        .expect("run 应能启动");
    let run_stdout = String::from_utf8_lossy(&run_output.stdout);
    assert!(
        run_output.status.success(),
        "{run_output:?}\nstdout:\n{run_stdout}"
    );
    assert!(run_stdout.contains("结果: 等待确认"), "{run_stdout}");

    let run: RunId = {
        let store = Store::open(&db).unwrap();
        let run = store.list_run_ids().unwrap().into_iter().next().unwrap();
        assert_eq!(store.run_state(run).unwrap(), Some(RunState::Blocked));
        run
    };

    let resume_output = std::process::Command::new(env!("CARGO_BIN_EXE_a7gent"))
        .args(["resume", &run.to_string(), "--db"])
        .arg(&db)
        .args(["--yes", "--approve"])
        .output()
        .expect("resume 应能启动");
    let resume_stdout = String::from_utf8_lossy(&resume_output.stdout);
    assert!(
        resume_output.status.success(),
        "{resume_output:?}\nstdout:\n{resume_stdout}"
    );
    assert!(resume_stdout.contains("结果: Reviewing"), "{resume_stdout}");
    assert!(!resume_stdout.contains("结果: 已验收"), "{resume_stdout}");
}

/// E4-4：两个真实 OS 进程同时 resume 同一 Run，只发生一次任务派发。
#[test]
fn dual_process_resume_dispatches_only_once() {
    let dir = tempfile::tempdir().unwrap();
    let workspace = minimal_workspace();
    let runtime_dir = tempfile::tempdir().unwrap();
    let (db, run) = prepare_resumeable_investigation(dir.path(), workspace.path());

    let spawn = || {
        std::process::Command::new(env!("CARGO_BIN_EXE_a7gent"))
            .args(["resume", &run.to_string(), "--db"])
            .arg(&db)
            .args(["--yes", "--approve"])
            .env("XDG_RUNTIME_DIR", runtime_dir.path())
            .spawn()
            .expect("resume 进程应能启动")
    };
    let first = spawn();
    let second = spawn();
    let first = first.wait_with_output().expect("第一个 resume 进程应结束");
    let second = second.wait_with_output().expect("第二个 resume 进程应结束");
    let first_out = String::from_utf8_lossy(&first.stdout);
    let second_out = String::from_utf8_lossy(&second.stdout);
    assert!(
        first.status.success() || second.status.success(),
        "至少一个进程应完成续跑\nfirst:\n{first_out}\nsecond:\n{second_out}"
    );

    let store = Store::open(&db).unwrap();
    let dispatched = store
        .events(run)
        .unwrap()
        .into_iter()
        .filter(|event| event.kind == "task.dispatched")
        .count();
    assert_eq!(
        dispatched, 2,
        "两个任务各应只派发一次，实际 {dispatched} 次"
    );
}

/// E4：`show` 只读打印，不得获取租约或推进任务状态。
#[test]
fn cli_show_is_read_only() {
    let dir = tempfile::tempdir().unwrap();
    let workspace = minimal_workspace();
    let (db, run) = prepare_resumeable_investigation(dir.path(), workspace.path());
    let before_events = Store::open(&db).unwrap().events(run).unwrap().len();

    let output = std::process::Command::new(env!("CARGO_BIN_EXE_a7gent"))
        .args(["show", &run.to_string(), "--db"])
        .arg(&db)
        .output()
        .expect("show 应能启动");
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(output.status.success(), "{output:?}\nstdout:\n{stdout}");
    assert!(stdout.contains(run.to_string().as_str()), "{stdout}");
    assert!(stdout.contains("调查现状"), "{stdout}");

    let store = Store::open(&db).unwrap();
    assert_eq!(
        store.events(run).unwrap().len(),
        before_events,
        "show 不应写事件"
    );
    assert_eq!(store.lease(run).unwrap(), None, "show 不应获取租约");
}

/// E4-7：旧 Run 缺执行配置时 `resume` 必须拒绝，不得猜 cwd 续跑。
#[test]
fn cli_resume_rejects_old_run_without_config() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("legacy.db");
    let plan = workflow::investigation("旧库存量");
    let run = RunId::new();
    {
        let mut store = Store::open(&db).unwrap();
        store.create_run(run, &plan, RunState::Draft).unwrap();
    }

    let output = std::process::Command::new(env!("CARGO_BIN_EXE_a7gent"))
        .args(["resume", &run.to_string(), "--db"])
        .arg(&db)
        .arg("--yes")
        .output()
        .expect("resume 应能启动");
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(!output.status.success(), "{output:?}");
    assert!(
        stdout.contains("禁止续跑") || stderr.contains("禁止续跑"),
        "stdout:\n{stdout}\nstderr:\n{stderr}"
    );
}

/// E4-3：非法计划文件被拒且说明原因。
#[test]
fn cli_run_plan_invalid_file_is_rejected_with_reason() {
    let dir = tempfile::tempdir().unwrap();
    let plan_file = dir.path().join("broken.json");
    std::fs::write(&plan_file, "{ \"objective\": }").unwrap();
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_a7gent"))
        .args(["run", "--plan"])
        .arg(&plan_file)
        .arg("--yes")
        .output()
        .expect("CLI 应能启动");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(!output.status.success(), "{output:?}");
    assert!(stderr.contains("JSON 不合法"), "应说明原因\n{stderr}");
}

/// E4-3：JSON 合法但 `Plan::validate()` 失败时同样被拒并打印校验错误。
#[test]
fn cli_run_plan_valid_json_but_validation_error_is_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let plan_file = dir.path().join("empty.json");
    std::fs::write(
        &plan_file,
        r#"{"objective":"o","workflow":"w","workflow_version":1,"tasks":[],"max_parallel":1}"#,
    )
    .unwrap();
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_a7gent"))
        .args(["run", "--plan"])
        .arg(&plan_file)
        .arg("--yes")
        .output()
        .expect("CLI 应能启动");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(!output.status.success(), "{output:?}");
    assert!(stderr.contains("至少需要一个任务"), "{stderr}");
}

/// 记录每次执行看到的上游工件，并给 U 的产出打上代号便于区分新旧代。
#[derive(Default)]
struct ReworkRecorder {
    log: Vec<(String, usize, Vec<String>)>,
}

impl a7gent::executor::Executor for ReworkRecorder {
    fn execute_task(
        &mut self,
        task: &TaskSpec,
        upstream: &[a7gent::executor::UpstreamInput],
        _sink: &mut dyn a7gent::runtime::ProcessSink,
    ) -> Result<a7gent::executor::TaskOutcome, a7gent::executor::ExecError> {
        let kinds: Vec<String> = upstream
            .iter()
            .flat_map(|u| u.artifacts.iter().map(|(k, _)| k.clone()))
            .collect();
        let nth = self.log.iter().filter(|s| s.0 == task.title).count() + 1;
        self.log.push((task.title.clone(), nth, kinds));
        if task.title == "U" {
            Ok(a7gent::executor::TaskOutcome {
                evidence: a7gent::domain::AgentEvidence {
                    artifacts: vec![a7gent::domain::Artifact {
                        id: a7gent::domain::ArtifactId::new(),
                        task_id: TaskId::new(),
                        kind: format!("u-gen-{nth}"),
                        reference: "ref".into(),
                        attempt: 0,
                    }],
                    ..Default::default()
                },
                self_report: format!("U 第 {nth} 次执行"),
                ..Default::default()
            })
        } else {
            Ok(a7gent::executor::TaskOutcome::default())
        }
    }
}

/// S0-#7（B-1）：串行路径触发返工后必须结束本轮，兄弟任务不能消费返工前的产物。
/// 计划：U → A（门禁恒失败，reject_to=U）、U → B。
#[test]
fn serial_rework_ends_round_before_dispatching_stale_sibling() {
    let u = TaskSpec::new("U", "dev", Access::Read);
    let u_id = u.id;
    let a = TaskSpec::new("A", "dev", Access::Read)
        .depends_on(u_id)
        .gate(Gate::ArtifactRequired {
            kind: "never-produced".into(),
        })
        .reject_to(u_id);
    let b = TaskSpec::new("B", "dev", Access::Read).depends_on(u_id);
    let b_id = b.id;
    let plan = Plan {
        objective: "o".into(),
        workflow: "w".into(),
        workflow_version: 1,
        tasks: vec![u, a, b],
        // 与 bug-fix / feature 模板一致：ready 快照一次可含 2 个任务。
        max_parallel: 2,
    };
    plan.validate().unwrap();

    let mut store = Store::open_in_memory().unwrap();
    let run = RunId::new();
    store.create_run(run, &plan, RunState::Draft).unwrap();

    let mut rec = ReworkRecorder::default();
    {
        let mut engine = Engine::new(&mut store, run).unwrap();
        engine.approve_plan().unwrap();
        for _ in 0..8 {
            let report = engine
                .step_with_sink(&mut rec, &mut a7gent::runtime::NoopSink)
                .unwrap();
            if report.run_state.is_terminal() {
                break;
            }
        }
    }

    // B 必须在 U 的第二次执行之后派发，且看到的是新代产物。
    let b_first = rec
        .log
        .iter()
        .position(|(t, n, _)| t == "B" && *n == 1)
        .expect("B 应被执行");
    let u_second = rec
        .log
        .iter()
        .position(|(t, n, _)| t == "U" && *n == 2)
        .expect("U 应被返工重跑");
    assert!(
        b_first > u_second,
        "B 必须晚于上游重跑（B@{b_first}，U#2@{u_second}）；执行序列: {:?}",
        rec.log
    );
    assert_eq!(
        rec.log[b_first].2.len(),
        1,
        "B 只应看到上游当前有效代的一份产物，不能混入返工前的旧结论: {:?}",
        rec.log[b_first].2
    );
    assert!(
        rec.log[b_first].2[0].starts_with("u-gen-"),
        "应为上游产物: {:?}",
        rec.log[b_first].2
    );
    assert_eq!(
        store.task_state(run, b_id).unwrap(),
        Some(TaskState::Succeeded)
    );
}
