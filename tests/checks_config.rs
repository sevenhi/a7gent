//! F-3 / D9 项目检查配置的端到端验收：不默认 Cargo、批准时冻结、非 Rust 项目可跑。

use a7gent::checks::ChecksConfig;
use a7gent::domain::{RunId, RunState, Verdict};
use a7gent::engine::{drive, Engine};
use a7gent::executor::{outcome, ScriptedExecutor};
use a7gent::store::{RuntimeSnapshot, Store};

fn feature_plan(config: Option<&ChecksConfig>) -> a7gent::plan::Plan {
    a7gent::workflow::feature_with_checks("非 Rust demo 项目检查", config).unwrap()
}

/// ① 非 Rust demo：临时 git 仓库 + `checks.cfg`，用可移植命令生成标志文件，
/// 驱动 feature 计划到验收；断言标志文件真实存在、且全程没有任何 cargo test。
#[test]
fn non_rust_feature_runs_checks_config_commands() {
    let ws = tempfile::tempdir().unwrap();
    std::fs::write(
        ws.path().join("checks.cfg"),
        r#"{"test":"sh -c 'printf ok > verified'","lint":"true","build":"true"}"#,
    )
    .unwrap();
    let config = a7gent::checks::load(ws.path()).unwrap().unwrap();
    let plan = feature_plan(Some(&config));
    let mut store = Store::open_in_memory().unwrap();
    let run = RunId::new();
    store
        .create_run_with_config(
            run,
            &plan,
            RunState::Draft,
            Some(ws.path()),
            Some(&RuntimeSnapshot {
                provider: "demo".into(),
                supports_mailbox: false,
                supports_cancel: false,
                checks_cfg_hash: config.hash(),
                checks: Some(config.clone()),
            }),
            None,
        )
        .unwrap();

    let approve_review = plan.tasks[4].id;
    let approve_accept = plan.tasks[5].id;
    {
        let mut engine = Engine::new(&mut store, run)
            .unwrap()
            .with_workspace(ws.path());
        engine.approve_plan().unwrap();
        let mut exec = ScriptedExecutor::new()
            .with("影响面分析", outcome().artifact("impact_analysis"))
            .with("技术方案", outcome().artifact("design"))
            .with("实现", outcome().artifact("diff"))
            .with("审查", outcome().review("reviewer", Verdict::Pass));
        drive(&mut engine, &mut exec, 16).unwrap();
        engine.approve(approve_review).unwrap();
        drive(&mut engine, &mut exec, 16).unwrap();
        engine.approve(approve_accept).unwrap();
        drive(&mut engine, &mut exec, 16).unwrap();
        engine.accept().unwrap();
    }

    assert_eq!(
        store.run_state(run).unwrap(),
        Some(RunState::Accepted),
        "feature 应推进到已验收"
    );
    assert!(
        ws.path().join("verified").exists(),
        "checks.cfg test 命令应真实执行并生成标志文件 {}",
        ws.path().join("verified").display()
    );
    // 全程不得执行 cargo test。
    let mut saw_cargo = false;
    for event in store.events(run).unwrap() {
        let text = format!("{:?}", event.payload);
        if text.contains("cargo test") || text.contains("cargo test --quiet") {
            saw_cargo = true;
        }
    }
    assert!(!saw_cargo, "非 Rust demo 不应执行 cargo test");
}

/// ⑤ CLI `run feature` 缺 checks.cfg 时拒绝运行并给出引导，而不是默认 Cargo。
#[test]
fn cli_run_feature_without_checks_config_is_rejected_with_guidance() {
    let ws = tempfile::tempdir().unwrap();
    std::fs::write(ws.path().join("Cargo.toml"), "[package]\nname=\"t\"\n").unwrap();
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_a7gent"))
        .args(["run", "feature", "没有检查配置", "--yes", "--cwd"])
        .arg(ws.path())
        .output()
        .expect("CLI run feature 应能启动");
    assert!(
        !output.status.success(),
        "缺 checks.cfg 应拒绝运行\nstdout:\n{}",
        String::from_utf8_lossy(&output.stdout)
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("checks.cfg"),
        "错误信息应引导放置 checks.cfg: {stderr}"
    );
}

/// 检查派生命令应带 env 白名单（由 runner 单测锁定实际约束行为）。
#[test]
fn feature_config_applies_env_whitelist_to_check_specs() {
    let config = ChecksConfig {
        test: Some("npm test".into()),
        lint: Some("npm run lint".into()),
        build: None,
        env: vec!["MARKER=whitelisted".into()],
        dangerous: Vec::new(),
    };
    let plan = feature_plan(Some(&config));
    let implement = plan.tasks.iter().find(|t| t.title == "实现").unwrap();
    assert_eq!(implement.checks.len(), 2, "test+lint 应生成 2 条检查");
    assert!(implement
        .checks
        .iter()
        .all(|c| { c.env_whitelist.as_deref() == Some(&["MARKER=whitelisted".to_string()]) }));
}
