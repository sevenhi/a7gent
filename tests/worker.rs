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

/// F-4 / E4-2：两个独立 `serve --worker` 进程共用同一 `XDG_DATA_HOME` 时，
/// 必须读回同一个 device id（不新建第二条身份）；后一进程注册幂等。
#[test]
fn device_id_is_stable_across_independent_worker_processes() {
    let ws_one = cargo_workspace();
    let ws_two = cargo_workspace();
    let data_dir = tempfile::tempdir().unwrap();
    let runtime_dir = tempfile::tempdir().unwrap();

    let db_one_dir = tempfile::tempdir().unwrap();
    let db_one = db_one_dir.path().join("a7.db");
    let run_one = {
        let create = std::process::Command::new(env!("CARGO_BIN_EXE_a7gent"))
            .args(["run", "bug-fix", "device 稳定性 1", "--yes", "--db"])
            .arg(&db_one)
            .args(["--cwd"])
            .arg(ws_one.path())
            .env("XDG_RUNTIME_DIR", runtime_dir.path())
            .output()
            .expect("CLI run 应能启动");
        assert!(
            create.status.success(),
            "创建首个中止阶段应成功\nstdout:\n{}",
            String::from_utf8_lossy(&create.stdout)
        );
        run_ids(&db_one)[0].to_string()
    };

    let worker_one = std::process::Command::new(env!("CARGO_BIN_EXE_a7gent"))
        .args(["serve", "--worker", "--db"])
        .arg(&db_one)
        .args(["--run", &run_one, "--approve", "--accept"])
        .env("XDG_DATA_HOME", data_dir.path())
        .env("XDG_RUNTIME_DIR", runtime_dir.path())
        .output()
        .expect("worker 1 应能启动");
    assert!(
        worker_one.status.success(),
        "worker 1 应续跑完成\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&worker_one.stdout),
        String::from_utf8_lossy(&worker_one.stderr)
    );

    let identity_path = data_dir.path().join("a7gent").join("device.json");
    let read_id = || {
        let text = std::fs::read_to_string(&identity_path).unwrap();
        let parsed: serde_json::Value = serde_json::from_str(&text).unwrap();
        parsed["id"].as_str().unwrap().to_string()
    };
    let first_id = read_id();

    // 第二个独立 worker：新的 DB / Run，但同一 XDG_DATA_HOME。
    let db_two_dir = tempfile::tempdir().unwrap();
    let db_two = db_two_dir.path().join("a7.db");
    let create_two = std::process::Command::new(env!("CARGO_BIN_EXE_a7gent"))
        .args(["run", "bug-fix", "device 稳定性 2", "--yes", "--db"])
        .arg(&db_two)
        .args(["--cwd"])
        .arg(ws_two.path())
        .env("XDG_RUNTIME_DIR", runtime_dir.path())
        .output()
        .expect("CLI run 2 应能启动");
    assert!(
        create_two.status.success(),
        "创建第二个中止阶段应成功\nstdout:\n{}",
        String::from_utf8_lossy(&create_two.stdout)
    );
    let run_two = run_ids(&db_two)[0].to_string();

    let worker_two = std::process::Command::new(env!("CARGO_BIN_EXE_a7gent"))
        .args(["serve", "--worker", "--db"])
        .arg(&db_two)
        .args(["--run", &run_two, "--approve", "--accept"])
        .env("XDG_DATA_HOME", data_dir.path())
        .env("XDG_RUNTIME_DIR", runtime_dir.path())
        .output()
        .expect("worker 2 应能启动");
    assert!(
        worker_two.status.success(),
        "worker 2 应续跑完成\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&worker_two.stdout),
        String::from_utf8_lossy(&worker_two.stderr)
    );

    let second_id = read_id();
    assert_eq!(second_id, first_id, "两个 worker 应读回同一 device id");

    // 第二个库里的设备表只有一条身份（注册幂等），且 id 一致。
    let store = Store::open(&db_two).unwrap();
    let devices = store.devices().unwrap();
    assert_eq!(devices.len(), 1, "第二个进程不得新建第二条设备身份");
    assert_eq!(devices[0].id, first_id);

    let _ = (ws_two, data_dir, runtime_dir, db_two_dir, db_one_dir);
}
