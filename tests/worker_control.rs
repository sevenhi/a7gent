//! F-2 / D5/D6 常驻 owner 控制命令应用与 HTTP 门禁续跑的真实端到端测试。
//!
//! 这些测试同时启动一个 `serve --worker` 子进程（常驻 owner）与一个进程内 HTTP
//! `serve`（控制面），两者共享同一个 SQLite 文件，验证 worker 不需要退出/重启，
//! 空闲轮询即可应用 pause、放行门禁后自动续跑至终态。

use a7gent::server::{serve, ServerConfig};
use a7gent::store::Store;
use std::io::{BufRead, BufReader, Write};
use std::net::TcpStream;
use std::path::Path;
use std::sync::atomic::AtomicBool;
use std::sync::Arc;
use std::time::{Duration, Instant};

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

/// 进程内起 HTTP 控制面（与 tests/server.rs 同口径）。
fn start_server(db: &Path) -> (u16, Arc<AtomicBool>) {
    let port = {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.local_addr().unwrap().port()
    };
    let shutdown = Arc::new(AtomicBool::new(false));
    let config = ServerConfig {
        bind: format!("127.0.0.1:{port}"),
        db_path: db.to_path_buf(),
        allow_remote_writes: false,
        driver: None,
    };
    let flag = shutdown.clone();
    std::thread::spawn(move || {
        let _ = serve(config, flag);
    });
    for _ in 0..100 {
        if TcpStream::connect(("127.0.0.1", port)).is_ok() {
            break;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    (port, shutdown)
}

fn http_post(port: u16, path: &str, body: &str) -> (u16, String) {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
    let request = format!(
        "POST {path} HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(request.as_bytes()).unwrap();
    let mut reader = BufReader::new(stream);
    let mut status = String::new();
    reader.read_line(&mut status).unwrap();
    let code = status
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    let mut content_length = 0usize;
    loop {
        let mut line = String::new();
        if reader.read_line(&mut line).unwrap_or(0) == 0 || line == "\r\n" {
            break;
        }
        if let Some(v) = line.to_ascii_lowercase().strip_prefix("content-length:") {
            content_length = v.trim().parse().unwrap_or(0);
        }
    }
    let mut buf = vec![0u8; content_length];
    if content_length > 0 {
        let _ = std::io::Read::read_exact(&mut reader, &mut buf);
    }
    (code, String::from_utf8_lossy(&buf).into_owned())
}

/// 让 worker 活着的等待循环有足够时间进入轮询，再杀进程。
fn spawn_worker(db: &Path, run_id: &str, xdg_data_home: &Path) -> std::process::Child {
    std::process::Command::new(env!("CARGO_BIN_EXE_a7gent"))
        .args(["serve", "--worker", "--db"])
        .arg(db)
        .args(["--run", run_id])
        .env("XDG_DATA_HOME", xdg_data_home)
        .spawn()
        .expect("worker 应能启动")
}

/// 等待谓词成立，带超时；失败时 panic 并打印当前状态。
fn wait_until(db: &Path, mut predicate: impl FnMut(&Store) -> bool, what: &str) {
    let deadline = Instant::now() + Duration::from_secs(15);
    while Instant::now() < deadline {
        if let Ok(store) = Store::open(db) {
            if predicate(&store) {
                return;
            }
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    panic!("等待超时：{what}");
}

/// F-2(a)：worker 在人工门禁时保持存活，空闲轮询应用 pending 的 pause。
#[test]
fn worker_stays_alive_and_applies_idle_pause() {
    let ws = cargo_workspace();
    let db_dir = tempfile::tempdir().unwrap();
    let db = db_dir.path().join("a7.db");
    let data_dir = tempfile::tempdir().unwrap();
    let runtime_dir = tempfile::tempdir().unwrap();

    let create = std::process::Command::new(env!("CARGO_BIN_EXE_a7gent"))
        .args(["run", "bug-fix", "空闲暂停", "--yes", "--db"])
        .arg(&db)
        .args(["--cwd"])
        .arg(ws.path())
        .env("XDG_RUNTIME_DIR", runtime_dir.path())
        .output()
        .expect("CLI run 应能启动");
    assert!(
        create.status.success(),
        "创建中止阶段应成功\nstdout:\n{}",
        String::from_utf8_lossy(&create.stdout)
    );
    let run_id = {
        let store = Store::open(&db).unwrap();
        store.list_run_ids().unwrap()[0].to_string()
    };

    let (port, shutdown) = start_server(&db);
    let mut worker = spawn_worker(&db, &run_id, data_dir.path());
    // 给 worker 一点时间走到轮询态；随后用 store 断言它确实持有了租约。
    // 先确认 worker 已实际接管（取到租约），再提交 pause；否则控制命令会先于
    // owner 循环落地，仍能应用但测试意图被时序掩盖。
    wait_until(
        &db,
        |store| store.lease(run_id.parse().unwrap()).unwrap().is_some(),
        "worker 取得租约",
    );

    let (code, body) = http_post(port, &format!("/runs/{run_id}/pause"), "{}");
    assert_eq!(code, 200, "{body}");

    // 空闲态 pause 必须被应用（applied），而不是挂在 accepted。
    wait_until(
        &db,
        |store| {
            store
                .control_commands_for_run(
                    run_id.parse().unwrap(),
                    a7gent::store::ControlCommandState::Applied,
                )
                .unwrap_or_default()
                .iter()
                .any(|cmd| cmd.kind == "pause")
        },
        "pause 被 worker 应用",
    );

    assert!(
        worker.try_wait().unwrap().is_none(),
        "worker 在人工门禁处应保持存活"
    );

    worker.kill().ok();
    let _ = worker.wait();
    shutdown.store(true, std::sync::atomic::Ordering::Relaxed);
}

/// F-2(b)：同一存活 worker 下，HTTP approve + accept 放行门禁后 Run 自动续跑
/// 至终态 Accepted，进程随后退出；Run id 不变、无新建替代 Run。
#[test]
fn worker_continues_after_http_approve_and_accept() {
    let ws = cargo_workspace();
    let db_dir = tempfile::tempdir().unwrap();
    let db = db_dir.path().join("a7.db");
    let data_dir = tempfile::tempdir().unwrap();
    let runtime_dir = tempfile::tempdir().unwrap();

    let create = std::process::Command::new(env!("CARGO_BIN_EXE_a7gent"))
        .args(["run", "investigation", "HTTP 放行续跑", "--yes", "--db"])
        .arg(&db)
        .args(["--cwd"])
        .arg(ws.path())
        .env("XDG_RUNTIME_DIR", runtime_dir.path())
        .output()
        .expect("CLI run 应能启动");
    assert!(
        create.status.success(),
        "创建中止阶段应成功\nstdout:\n{}",
        String::from_utf8_lossy(&create.stdout)
    );
    let store = Store::open(&db).unwrap();
    let run_id = store.list_run_ids().unwrap()[0];
    let plan = store.load_plan(run_id).unwrap().unwrap();
    let summarize = plan
        .tasks
        .iter()
        .find(|t| t.title == "汇总结论")
        .expect("investigation 模板应有汇总结论任务")
        .id;
    drop(store);

    let (port, shutdown) = start_server(&db);
    let mut worker = spawn_worker(&db, &run_id.to_string(), data_dir.path());
    std::thread::sleep(Duration::from_millis(300));

    let (code, body) = http_post(
        port,
        &format!("/runs/{run_id}/approve"),
        &format!(r#"{{"task_id":"{summarize}"}}"#),
    );
    assert_eq!(code, 200, "{body}");

    wait_until(
        &db,
        |store| store.run_state(run_id).ok().flatten() == Some(a7gent::domain::RunState::Reviewing),
        "HTTP approve 后续跑到 Reviewing",
    );

    let (code, body) = http_post(port, &format!("/runs/{run_id}/accept"), "{}");
    assert_eq!(code, 200, "{body}");

    wait_until(
        &db,
        |store| store.run_state(run_id).ok().flatten() == Some(a7gent::domain::RunState::Accepted),
        "HTTP accept 后到终态 Accepted",
    );

    let deadline = Instant::now() + Duration::from_secs(15);
    let exit_code = loop {
        if let Some(code) = worker.try_wait().unwrap() {
            break Some(code);
        }
        if Instant::now() > deadline {
            break None;
        }
        std::thread::sleep(Duration::from_millis(50));
    };
    assert!(
        exit_code.is_some() && exit_code.unwrap().success(),
        "worker 应在 Run 到终态后自动退出"
    );

    let store = Store::open(&db).unwrap();
    assert_eq!(
        store.list_run_ids().unwrap(),
        vec![run_id],
        "不得新建替代 Run"
    );
    shutdown.store(true, std::sync::atomic::Ordering::Relaxed);
}
