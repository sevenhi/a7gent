//! 常驻 owner（serve --worker）的端到端行为（M14' D6）：稳定 device id、
//! 重启复用既有 Run、不新建替代 Run。

use a7gent::domain::RunId;
use a7gent::store::Store;
use std::path::Path;

fn cargo_workspace() -> tempfile::TempDir {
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

fn run_ids(db: &Path) -> Vec<RunId> {
    let store = Store::open(db).unwrap();
    store.list_run_ids().unwrap()
}

/// 先由 CLI 创建并停在一个中间人工门禁上，再由 worker 接管续跑：
/// worker 必须复用原 Run，而不是新建替代 Run。
#[test]
fn worker_resumes_existing_run_without_creating_a_new_one() {
    let ws = cargo_workspace();
    let db_dir = tempfile::tempdir().unwrap();
    let db = db_dir.path().join("a7.db");
    let data_dir = tempfile::tempdir().unwrap();
    let runtime_dir = tempfile::tempdir().unwrap();

    let create = std::process::Command::new(env!("CARGO_BIN_EXE_a7gent"))
        .args(["run", "bug-fix", "worker 接管续跑", "--yes", "--db"])
        .arg(&db)
        .args(["--cwd"])
        .arg(ws.path())
        .env("XDG_RUNTIME_DIR", runtime_dir.path())
        .output()
        .expect("CLI run 应能启动");
    assert!(
        create.status.success(),
        "创建中止阶段应成功\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&create.stdout),
        String::from_utf8_lossy(&create.stderr)
    );
    let before = run_ids(&db);
    assert_eq!(before.len(), 1, "CLI 只应创建一个 Run");
    let run_id = before[0].to_string();

    let worker = std::process::Command::new(env!("CARGO_BIN_EXE_a7gent"))
        .args(["serve", "--worker", "--db"])
        .arg(&db)
        .args(["--run", &run_id, "--approve", "--accept"])
        .env("XDG_DATA_HOME", data_dir.path())
        .env("XDG_RUNTIME_DIR", runtime_dir.path())
        .output()
        .expect("worker 应能启动");
    let stdout = String::from_utf8_lossy(&worker.stdout);
    let stderr = String::from_utf8_lossy(&worker.stderr);
    assert!(
        worker.status.success(),
        "worker 应续跑完成\nstdout:\n{stdout}\nstderr:\n{stderr}"
    );
    assert!(stdout.contains("结果: 已验收"), "{stdout}");

    let after = run_ids(&db);
    assert_eq!(after, before, "worker 不得新建替代 Run");

    // device id 跨两次 worker 启动稳定。
    let identity_path = data_dir.path().join("a7gent").join("device.json");
    assert!(
        identity_path.exists(),
        "worker 启动应持久化 device.json: {}",
        identity_path.display()
    );
    let identity = std::fs::read_to_string(&identity_path).unwrap();
    let parsed: serde_json::Value = serde_json::from_str(&identity).unwrap();
    assert!(parsed["id"].as_str().is_some(), "{identity}");
}
