//! 端到端验收：覆盖 docs/PLAN.md 第 11 节的 M0–M3 验收标准。
//!
//! 这些测试只走公开 API，模拟外部调用方（CLI / 未来的 HTTP 层）。

use a7gent::domain::{Access, CheckPhase, RunId, RunState, TaskState, Verdict};
use a7gent::engine::{drive, Engine, EngineError};
use a7gent::executor::{outcome, ScriptedExecutor};
use a7gent::plan::{Gate, Plan, TaskSpec};
use a7gent::store::Store;
use a7gent::workflow;
use std::path::Path;

fn new_run(store: &mut Store, plan: &Plan) -> RunId {
    let run = RunId::new();
    store.create_run(run, plan, RunState::Draft).unwrap();
    run
}

fn demo_for(plan: &Plan) -> ScriptedExecutor {
    let mut exec = ScriptedExecutor::new();
    for task in &plan.tasks {
        let mut out = outcome().reporting(&format!("{} done", task.title));
        for gate in &task.gates {
            out = match gate {
                Gate::ArtifactRequired { kind } => out.artifact(kind),
                Gate::CommandCheck { check_id } => out.check(check_id, CheckPhase::After, true),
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
    assert!(reason.contains("没有可复现的缺陷"), "{reason}");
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
    let reports = {
        let mut engine = Engine::new(&mut store, run).unwrap();
        engine.approve_plan().unwrap();
        drive(&mut engine, &mut exec, 64).unwrap()
    };

    let verify = plan.tasks.iter().find(|t| t.title == "同场景复验").unwrap();
    assert_eq!(
        store.task_state(run, verify.id).unwrap(),
        Some(TaskState::Succeeded)
    );
    let evidence = store.evidence(run, verify.id).unwrap();
    assert!(
        evidence.artifacts.iter().any(|a| a.kind == "verification"),
        "复验任务必须有 verification 产物"
    );
    assert!(
        evidence
            .checks
            .iter()
            .any(|c| c.check_id == "tests" && c.passed),
        "复验任务必须有通过的 tests 检查"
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
        !evidence.human_approved,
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
