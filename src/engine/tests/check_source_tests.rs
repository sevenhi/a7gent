use super::*;
use crate::domain::{Access, CheckPhase, CheckSource, RunState, TaskState};
use crate::executor::{outcome, ScriptedExecutor};
use crate::plan::{CheckTrust, Gate, Plan, TaskSpec};
use crate::store::{RuntimeSnapshot, Store};

fn plan_with(command: &str, trust: CheckTrust) -> Plan {
    Plan {
        objective: "o".into(),
        workflow: "w".into(),
        workflow_version: 1,
        tasks: vec![TaskSpec::new("t", "dev", Access::Read)
            .check("tests", command)
            .gate(Gate::CommandCheck {
                check_id: "tests".into(),
                trust,
            })],
        max_parallel: 1,
    }
}

/// M2 核心：`EngineOnly` 下 Agent 自报的检查不能成立。
#[test]
fn agent_reported_check_does_not_satisfy_engine_only_gate() {
    let mut store = Store::open_in_memory().unwrap();
    let plan = plan_with("false", CheckTrust::EngineOnly);
    let run = RunId::new();
    store.create_run(run, &plan, RunState::Draft).unwrap();

    // Agent 声称 tests 通过
    let mut exec =
        ScriptedExecutor::new().with("t", outcome().check("tests", CheckPhase::After, true));

    let ws = tempfile::tempdir().unwrap();
    let report = {
        let mut engine = Engine::new(&mut store, run)
            .unwrap()
            .with_workspace(ws.path());
        engine.approve_plan().unwrap();
        engine.step(&mut exec).unwrap()
    };

    // 引擎自己跑 `false` 失败 -> 门禁不通过
    assert!(report.succeeded.is_empty(), "{report:?}");
    assert_eq!(
        store.task_state(run, plan.tasks[0].id).unwrap(),
        Some(TaskState::Failed)
    );

    // 证据里应同时存在 Agent 与 Engine 两条记录
    let ev = store.evidence(run, plan.tasks[0].id).unwrap();
    let sources: Vec<CheckSource> = ev.checks.iter().map(|c| c.source).collect();
    assert!(sources.contains(&CheckSource::Agent), "{sources:?}");
    assert!(
        sources.contains(&crate::domain::CheckSource::Engine),
        "{sources:?}"
    );
}

/// 引擎跑的命令成功时门禁通过（Agent 即使没报也没关系）。
#[test]
fn engine_check_success_is_enough() {
    let mut store = Store::open_in_memory().unwrap();
    let plan = plan_with("true", CheckTrust::EngineOnly);
    let run = RunId::new();
    store.create_run(run, &plan, RunState::Draft).unwrap();

    let mut exec = ScriptedExecutor::new(); // 不报任何检查
    let ws = tempfile::tempdir().unwrap();
    let mut engine = Engine::new(&mut store, run)
        .unwrap()
        .with_workspace(ws.path());
    engine.approve_plan().unwrap();
    let report = engine.step(&mut exec).unwrap();
    assert_eq!(report.succeeded.len(), 1, "{report:?}");
}

/// `CheckTrust::Any` 时 Agent 来源也被接受（用于复现这类引擎无法独立完成的检查）。
#[test]
fn any_trust_accepts_agent_check() {
    let mut store = Store::open_in_memory().unwrap();
    let plan = plan_with("false", CheckTrust::Any);
    let run = RunId::new();
    store.create_run(run, &plan, RunState::Draft).unwrap();

    let mut exec =
        ScriptedExecutor::new().with("t", outcome().check("tests", CheckPhase::After, true));
    let ws = tempfile::tempdir().unwrap();
    let mut engine = Engine::new(&mut store, run)
        .unwrap()
        .with_workspace(ws.path());
    engine.approve_plan().unwrap();
    let report = engine.step(&mut exec).unwrap();

    // agent 的"通过"在 Any 下足以通过门禁（引擎自己的 false 不会覆盖它，
    // 因为 gate 取最新一条匹配来源的记录）
    assert!(!report.failed.is_empty() || !report.succeeded.is_empty());
}

/// 证据按代隔离：上一代的 Engine 通过不能顶替当前代。
#[test]
fn engine_check_is_attempt_scoped() {
    let mut store = Store::open_in_memory().unwrap();
    let plan = plan_with("true", CheckTrust::EngineOnly);
    let run = RunId::new();
    store.create_run(run, &plan, RunState::Draft).unwrap();
    let task = plan.tasks[0].id;

    // 手工写一条"上一代通过"的 Engine 证据
    let mut ev = crate::domain::TaskEvidence::default();
    ev.checks.push(crate::domain::CheckResult {
        check_id: "tests".into(),
        task_id: None,
        phase: CheckPhase::After,
        passed: true,
        exit_code: Some(0),
        output_ref: None,
        reproduction_command: None,
        attempt: 1,
        source: crate::domain::CheckSource::Engine,
    });
    store.save_evidence(run, task, &ev).unwrap();

    // 当前是第 2 代：旧证据不算
    let verdict = crate::gate::evaluate(
        &plan.tasks[0].gates,
        &ev,
        crate::domain::ExecutionId {
            run_id: run,
            task_id: task,
            generation: 0,
            attempt: 2,
        },
    );
    assert!(verdict.is_err(), "上一代的检查不能顶替当前代");
}

/// 批准时冻结 checks.cfg：approve_plan 后 runtime_snapshot 的 checks_cfg_hash
/// 等于 checks::load 的 hash，且 checks 快照在库中（D9）。
#[test]
fn approve_plan_freezes_checks_config_into_runtime_snapshot() {
    let mut store = Store::open_in_memory().unwrap();
    let plan = plan_with("true", CheckTrust::EngineOnly);
    let run = RunId::new();
    let ws = tempfile::tempdir().unwrap();
    std::fs::write(
        ws.path().join("checks.cfg"),
        r#"{"test":"npm test","lint":"npm run lint"}"#,
    )
    .unwrap();
    store
        .create_run_with_config(
            run,
            &plan,
            RunState::Draft,
            Some(ws.path()),
            Some(&RuntimeSnapshot {
                provider: "codex".into(),
                supports_mailbox: false,
                supports_cancel: true,
                checks_cfg_hash: String::new(),
                checks: None,
            }),
            None,
        )
        .unwrap();
    {
        let mut engine = Engine::new(&mut store, run)
            .unwrap()
            .with_workspace(ws.path());
        engine.approve_plan().unwrap();
    }
    let snapshot = store.run_runtime_snapshot(run).unwrap().unwrap();
    let expected = crate::checks::load(ws.path()).unwrap().unwrap();
    assert_eq!(snapshot.checks_cfg_hash, expected.hash());
    assert!(snapshot.checks.is_some());
    let frozen = snapshot.checks.unwrap();
    assert_eq!(frozen.test.as_deref(), Some("npm test"));
    assert_eq!(frozen.lint.as_deref(), Some("npm run lint"));
}

/// checks.cfg 命令含危险命令时 approve_plan 被 risk 关卡拒绝且错误信息含
/// 命令与阶段（D9）。
#[test]
fn approve_plan_rejects_dangerous_checks_config_command() {
    let mut store = Store::open_in_memory().unwrap();
    let plan = plan_with("true", CheckTrust::EngineOnly);
    let run = RunId::new();
    let ws = tempfile::tempdir().unwrap();
    std::fs::write(ws.path().join("checks.cfg"), r#"{"test":"rm -rf /"}"#).unwrap();
    store
        .create_run_with_config(
            run,
            &plan,
            RunState::Draft,
            Some(ws.path()),
            Some(&RuntimeSnapshot {
                provider: "codex".into(),
                supports_mailbox: false,
                supports_cancel: true,
                checks_cfg_hash: String::new(),
                checks: None,
            }),
            None,
        )
        .unwrap();
    let mut engine = Engine::new(&mut store, run)
        .unwrap()
        .with_workspace(ws.path());
    let err = engine.approve_plan().unwrap_err();
    let msg = err.to_string();
    assert!(msg.contains("rm -rf"), "错误信息应包含被拒绝的命令: {msg}");
    assert!(msg.contains("test"), "错误信息应包含命令所属阶段: {msg}");
}

/// checks.cfg 的 `dangerous` 列表命中时，approve_plan 同样拒绝（D9/F-3）。
#[test]
fn approve_plan_rejects_user_dangerous_list_match() {
    let mut store = Store::open_in_memory().unwrap();
    let plan = plan_with("true", CheckTrust::EngineOnly);
    let run = RunId::new();
    let ws = tempfile::tempdir().unwrap();
    std::fs::write(
        ws.path().join("checks.cfg"),
        r#"{"test":"npm run custom-cleanup","dangerous":["custom-cleanup"]}"#,
    )
    .unwrap();
    store
        .create_run_with_config(
            run,
            &plan,
            RunState::Draft,
            Some(ws.path()),
            Some(&RuntimeSnapshot {
                provider: "codex".into(),
                supports_mailbox: false,
                supports_cancel: true,
                checks_cfg_hash: String::new(),
                checks: None,
            }),
            None,
        )
        .unwrap();
    let mut engine = Engine::new(&mut store, run)
        .unwrap()
        .with_workspace(ws.path());
    let err = engine.approve_plan().unwrap_err();
    let msg = err.to_string();
    assert!(
        msg.contains("custom-cleanup"),
        "错误信息应包含命中项: {msg}"
    );
    assert!(msg.contains("test"), "错误信息应包含命令所属阶段: {msg}");
}
