//! 阶段 F 验收：HTTP + SSE 事件流。
//!
//! 用真实 TCP 连接验证，不起 mock。

use a7gent::domain::{CheckPhase, RunId, RunState};
use a7gent::engine::{drive, Engine};
use a7gent::executor::{outcome, ScriptedExecutor};
use a7gent::fleet::{self, DeviceCapabilities};
use a7gent::server::{serve, serve_with_mailbox, ServerConfig};
use a7gent::store::Store;
use a7gent::workflow;
use std::io::{BufRead, BufReader, Write};
use std::net::TcpStream;
use std::sync::atomic::AtomicBool;
use std::sync::Arc;
use std::time::Duration;

/// 起一个真实服务，返回端口。
fn start_server(db: &std::path::Path) -> (u16, Arc<AtomicBool>) {
    start_server_with_driver(db, None)
}

/// 起一个真实服务；`driver` 为 `Some` 时允许页面新建 Run 后拉起执行进程。
fn start_server_with_driver(
    db: &std::path::Path,
    driver: Option<std::path::PathBuf>,
) -> (u16, Arc<AtomicBool>) {
    let port = {
        let probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        probe.local_addr().unwrap().port()
    };
    let shutdown = Arc::new(AtomicBool::new(false));
    let config = ServerConfig {
        bind: format!("127.0.0.1:{port}"),
        db_path: db.to_path_buf(),
        allow_remote_writes: false,
        driver,
    };
    let flag = shutdown.clone();
    std::thread::spawn(move || {
        let _ = serve(config, flag);
    });
    // 等端口可用。
    for _ in 0..100 {
        if TcpStream::connect(("127.0.0.1", port)).is_ok() {
            break;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    (port, shutdown)
}

fn http_get(port: u16, path: &str) -> (u16, String) {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
    stream
        .write_all(format!("GET {path} HTTP/1.1\r\nHost: localhost\r\n\r\n").as_bytes())
        .unwrap();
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
        if reader.read_line(&mut line).unwrap() == 0 || line == "\r\n" {
            break;
        }
        if let Some(v) = line.to_ascii_lowercase().strip_prefix("content-length:") {
            content_length = v.trim().parse().unwrap_or(0);
        }
    }
    let mut body = vec![0u8; content_length];
    use std::io::Read;
    if content_length > 0 {
        reader.read_exact(&mut body).unwrap();
    }
    (code, String::from_utf8_lossy(&body).into_owned())
}

fn http_post(port: u16, path: &str, body: &str) -> (u16, String) {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
    stream
        .write_all(
            format!(
                "POST {path} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
                body.len()
            )
            .as_bytes(),
        )
        .unwrap();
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
        if reader.read_line(&mut line).unwrap() == 0 || line == "\r\n" {
            break;
        }
        if let Some(v) = line.to_ascii_lowercase().strip_prefix("content-length:") {
            content_length = v.trim().parse().unwrap_or(0);
        }
    }
    let mut buf = vec![0u8; content_length];
    use std::io::Read;
    if content_length > 0 {
        reader.read_exact(&mut buf).unwrap();
    }
    (code, String::from_utf8_lossy(&buf).into_owned())
}

/// 一个必然通过 cargo test 的最小项目（供 EngineOnly 检查使用）。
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

fn seed_run(db: &std::path::Path) -> RunId {
    let plan = workflow::investigation("看现状");
    let mut store = Store::open(db).unwrap();
    let run = RunId::new();
    store.create_run(run, &plan, RunState::Draft).unwrap();
    let awaiting = {
        let mut engine = Engine::new(&mut store, run).unwrap();
        engine.approve_plan().unwrap();
        let mut exec = ScriptedExecutor::new()
            .with("调查现状", outcome().artifact("investigation_report"))
            .with("汇总结论", outcome().artifact("conclusion"));
        drive(&mut engine, &mut exec, 8).unwrap();
        engine.awaiting_tasks().unwrap_or_default()
    };
    // 走完人工验收，让 Run 进入终态——否则 SSE 不会发送 end 事件。
    {
        let mut engine = Engine::new(&mut store, run).unwrap();
        for id in awaiting {
            engine.approve(id).unwrap();
        }
        engine.accept().unwrap();
    }
    run
}

#[test]
fn m10_mailbox_endpoint_queues_message() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("a7.db");
    let task = a7gent::plan::TaskSpec::new("t", "dev", a7gent::domain::Access::Read);
    let task_id = task.id;
    let plan = a7gent::plan::Plan {
        objective: "o".into(),
        workflow: "w".into(),
        workflow_version: 1,
        tasks: vec![task],
        max_parallel: 1,
    };
    let run = RunId::new();
    let mailbox = Default::default();
    {
        let mut store = Store::open(&db).unwrap();
        store.create_run(run, &plan, RunState::Ready).unwrap();
    }
    let probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = probe.local_addr().unwrap().port();
    drop(probe);
    let shutdown = Arc::new(AtomicBool::new(false));
    let flag = shutdown.clone();
    let config = ServerConfig {
        bind: format!("127.0.0.1:{port}"),
        db_path: db.clone(),
        allow_remote_writes: false,
        driver: None,
    };
    std::thread::spawn(move || {
        serve_with_mailbox(config, flag, mailbox).unwrap();
    });
    for _ in 0..100 {
        if TcpStream::connect(("127.0.0.1", port)).is_ok() {
            break;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    let (code, body) = http_post(
        port,
        &format!("/runs/{run}/mailbox"),
        &serde_json::json!({"task_id": task_id, "text": "补充信息"}).to_string(),
    );
    assert_eq!(code, 200, "{body}");
    let value: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(
        value,
        serde_json::json!({"delivered": false, "queued": true})
    );
    let store = Store::open(&db).unwrap();
    assert_eq!(
        store.peek_mailbox(run, task_id).unwrap()[0].text,
        "补充信息"
    );
    shutdown.store(true, std::sync::atomic::Ordering::Relaxed);
}

/// E4-1: bug-fix 模板通过 HTTP 客户端放行中间人工门禁后原 Run 续跑。
/// 模拟浏览器 UI 的「查看→审批→继续」闭环（D10）。
#[test]
fn bug_fix_through_http_middle_gate_completes() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("a7.db");
    let plan = a7gent::workflow::bug_fix("HTTP 集成测试 bug-fix");
    let mut store = Store::open(&db).unwrap();
    let run = RunId::new();
    store
        .create_run_with_config(
            run,
            &plan,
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
    let awaiting = {
        let ws = minimal_workspace();
        let mut engine = Engine::new(&mut store, run)
            .unwrap()
            .with_workspace(ws.path());
        engine.approve_plan().unwrap();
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
                    .artifact("diff")
                    .check("repro", CheckPhase::After, true),
            )
            .with(
                "同场景复验",
                outcome()
                    .artifact("verification")
                    .check("repro", CheckPhase::After, true)
                    .check("tests", CheckPhase::After, true),
            )
            .with(
                "独立审查",
                outcome().review("reviewer", a7gent::domain::Verdict::Pass),
            );
        drive(&mut engine, &mut exec, 16).unwrap();
        // 审批审查者任务
        engine.approve(plan.tasks[4].id).unwrap();
        drive(&mut engine, &mut exec, 16).unwrap();
        engine.awaiting_tasks().unwrap()
    };
    assert!(!awaiting.is_empty(), "应停在人工门禁");

    // 通过 HTTP 放行人工门禁
    let (port, shutdown) = start_server(&db);
    let body = format!(r#"{{"task_id":"{}"}}"#, awaiting[0]);
    let (code, resp) = http_post(port, &format!("/runs/{run}/approve"), &body);
    assert_eq!(code, 200, "{resp}");

    // 验证 snapshot 中审批已生效
    let (code, snap) = http_get(port, &format!("/runs/{run}/snapshot"));
    assert_eq!(code, 200, "{snap}");
    let snap: serde_json::Value = serde_json::from_str(&snap).unwrap();
    assert!(
        snap["state"] != serde_json::Value::Null,
        "snapshot 应包含 run state"
    );
    // snapshot 有 owner_online 字段（即使没有 device 绑定也为 null）
    assert!(
        snap.get("owner_online").is_some(),
        "snapshot 应包含 owner_online 字段"
    );
    assert!(
        snap.get("control_commands").is_some(),
        "snapshot 应包含 control_commands 字段"
    );

    shutdown.store(true, std::sync::atomic::Ordering::Relaxed);
}

/// E4-1: feature 模板通过 HTTP 客户端放行中间人工门禁后原 Run 续跑（D10）。
#[test]
fn feature_through_http_middle_gate_completes() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("a7.db");
    let plan = a7gent::workflow::feature("HTTP 集成测试 feature");
    let mut store = Store::open(&db).unwrap();
    let run = RunId::new();
    store
        .create_run_with_config(
            run,
            &plan,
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
    let awaiting = {
        let ws = minimal_workspace();
        let mut engine = Engine::new(&mut store, run)
            .unwrap()
            .with_workspace(ws.path());
        engine.approve_plan().unwrap();
        let mut exec = ScriptedExecutor::new()
            .with("影响面分析", outcome().artifact("impact_analysis"))
            .with("技术方案", outcome().artifact("design"))
            .with(
                "实现",
                outcome()
                    .artifact("diff")
                    .check("tests", CheckPhase::After, true),
            )
            .with("验证", outcome())
            .with(
                "审查",
                outcome().review("reviewer", a7gent::domain::Verdict::Pass),
            );
        drive(&mut engine, &mut exec, 16).unwrap();
        // 审批审查者任务（tasks[4] = 审查）
        engine.approve(plan.tasks[4].id).unwrap();
        drive(&mut engine, &mut exec, 16).unwrap();
        engine.awaiting_tasks().unwrap()
    };
    assert!(!awaiting.is_empty(), "应停在人工门禁");

    let (port, shutdown) = start_server(&db);
    let body = format!(r#"{{"task_id":"{}"}}"#, awaiting[0]);
    let (code, _resp) = http_post(port, &format!("/runs/{run}/approve"), &body);
    assert_eq!(code, 200);

    let (code, snap) = http_get(port, &format!("/runs/{run}/snapshot"));
    assert_eq!(code, 200, "{snap}");
    shutdown.store(true, std::sync::atomic::Ordering::Relaxed);
}

/// F3-1：/health 返回 200 与版本。
#[test]
fn f1_health_returns_version() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("a7.db");
    seed_run(&db);
    let (port, shutdown) = start_server(&db);

    let (code, body) = http_get(port, "/health");
    assert_eq!(code, 200);
    let v: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(v["status"], "ok");
    assert!(v["version"].as_str().is_some());

    shutdown.store(true, std::sync::atomic::Ordering::Relaxed);
}

/// F3-2：snapshot 含任务状态与证据计数。
#[test]
fn f2_snapshot_contains_tasks_and_evidence() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("a7.db");
    let run = seed_run(&db);
    let (port, shutdown) = start_server(&db);

    let (code, body) = http_get(port, &format!("/runs/{run}/snapshot"));
    assert_eq!(code, 200, "{body}");
    let v: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(v["workflow"], "investigation");
    let tasks = v["tasks"].as_array().expect("tasks 数组");
    assert_eq!(tasks.len(), 2);
    assert_eq!(tasks[0]["title"], "调查现状");
    assert_eq!(tasks[0]["artifacts"], 1, "应报告产物数量");
    assert!(v["last_sequence"].as_u64().unwrap() > 0);

    shutdown.store(true, std::sync::atomic::Ordering::Relaxed);
}

/// F3-3：SSE 从 after=0 补齐历史，并在新事件后推送。
#[test]
fn f3_sse_replays_history_and_streams_new_events() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("a7.db");
    let run = seed_run(&db);
    let (port, shutdown) = start_server(&db);

    // 直接读 SSE 头部与若干事件。
    let mut stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
    stream
        .write_all(
            format!("GET /runs/{run}/events?after=0 HTTP/1.1\r\nHost: localhost\r\n\r\n")
                .as_bytes(),
        )
        .unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(2)))
        .unwrap();

    let mut reader = BufReader::new(stream);
    let mut first = String::new();
    reader.read_line(&mut first).unwrap();
    assert!(first.contains("200"), "{first}");

    let mut data_lines = Vec::new();
    let mut seen_end = false;
    for _ in 0..400 {
        let mut line = String::new();
        match reader.read_line(&mut line) {
            Ok(0) => break,
            Ok(_) => {
                if let Some(rest) = line.strip_prefix("data: ") {
                    data_lines.push(rest.trim().to_string());
                }
                if line.starts_with("event: end") {
                    seen_end = true;
                    break;
                }
            }
            Err(_) => break,
        }
    }

    assert!(!data_lines.is_empty(), "SSE 应推送历史事件");
    let first_evt: serde_json::Value = serde_json::from_str(&data_lines[0]).unwrap();
    assert_eq!(first_evt["sequence"], 1, "应从 seq=1 开始补齐");
    assert!(data_lines.len() >= 5, "历史事件太少: {}", data_lines.len());
    assert!(seen_end, "运行结束后应发送 end 事件");

    shutdown.store(true, std::sync::atomic::Ordering::Relaxed);
}

/// F3-4：未知运行返回 404；非法 id 返回 400。
#[test]
fn f4_unknown_run_and_invalid_id() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("a7.db");
    seed_run(&db);
    let (port, shutdown) = start_server(&db);

    let (code, _) = http_get(port, &format!("/runs/{}/snapshot", RunId::new()));
    assert_eq!(code, 404);

    let (code, _) = http_get(port, "/runs/not-an-id/snapshot");
    assert_eq!(code, 400);

    let (code, body) = http_get(port, "/runs");
    assert_eq!(code, 200);
    let v: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert!(!v["runs"].as_array().unwrap().is_empty());

    shutdown.store(true, std::sync::atomic::Ordering::Relaxed);
}

/// 额外：只读任务在 HTTP 层不被误报为成功。
#[test]
fn f5_snapshot_reports_pending_human_gate() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("a7.db");
    let plan = workflow::bug_fix("x");
    let mut store = Store::open(&db).unwrap();
    let run = RunId::new();
    store
        .create_run_with_config(
            run,
            &plan,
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
    {
        let ws = minimal_workspace();
        let mut engine = Engine::new(&mut store, run)
            .unwrap()
            .with_workspace(ws.path());
        engine.approve_plan().unwrap();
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
                    .artifact("diff")
                    .check("repro", CheckPhase::After, true),
            )
            .with(
                "同场景复验",
                outcome()
                    .artifact("verification")
                    .check("repro", CheckPhase::After, true)
                    .check("tests", CheckPhase::After, true),
            )
            .with(
                "独立审查",
                outcome().review("reviewer", a7gent::domain::Verdict::Pass),
            );
        drive(&mut engine, &mut exec, 16).unwrap();
        engine.approve(plan.tasks[4].id).unwrap();
        drive(&mut engine, &mut exec, 16).unwrap();
    }

    let (port, shutdown) = start_server(&db);
    let (code, body) = http_get(port, &format!("/runs/{run}/snapshot"));
    assert_eq!(code, 200);
    let v: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(v["state"], "blocked", "应停在等待人工确认");
    let accept = v["tasks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|t| t["title"] == "用户验收")
        .unwrap();
    assert_eq!(accept["state"], "awaiting_input");

    shutdown.store(true, std::sync::atomic::Ordering::Relaxed);
}

// ---------- v0.4 UI/API 验收 ----------

/// U1：GET / 返回 HTML，含 app.js 引用。
#[test]
fn u1_index_serves_html() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("a7.db");
    seed_run(&db);
    let (port, shutdown) = start_server(&db);

    let (code, body) = http_get(port, "/");
    assert_eq!(code, 200);
    assert!(body.contains("app.js"), "HTML 应引用 app.js");
    assert!(body.contains("a7gent"));

    for asset in ["/app.js", "/style.css"] {
        let (code, body) = http_get(port, asset);
        assert_eq!(code, 200, "{asset} 应可获取");
        assert!(!body.is_empty());
    }

    shutdown.store(true, std::sync::atomic::Ordering::Relaxed);
}

/// U2：snapshot 含 recent_events，首屏不必等 SSE。
#[test]
fn u2_snapshot_includes_recent_events() {
    use a7gent::executor::TaskOutcome;
    use a7gent::runtime::{Activity, ProcessEvent};

    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("a7.db");
    let plan = workflow::investigation("看现状");
    let mut store = Store::open(&db).unwrap();
    let run = RunId::new();
    store.create_run(run, &plan, RunState::Draft).unwrap();
    let awaiting = {
        let mut engine = Engine::new(&mut store, run).unwrap();
        engine.approve_plan().unwrap();
        // 带上过程事件，模拟真实执行器。
        let with_events = |kind: &str| {
            let mut o: TaskOutcome = outcome().artifact(kind);
            o.process_events = vec![
                ProcessEvent::new(1, Activity::Reading, "阅读 src/lib.rs"),
                ProcessEvent::new(2, Activity::RunningCommand, "运行命令: cargo test"),
            ];
            o
        };
        let mut exec = ScriptedExecutor::new()
            .with("调查现状", with_events("investigation_report"))
            .with("汇总结论", with_events("conclusion"));
        drive(&mut engine, &mut exec, 8).unwrap();
        engine.awaiting_tasks().unwrap()
    };
    {
        let mut engine = Engine::new(&mut store, run).unwrap();
        for id in awaiting {
            engine.approve(id).unwrap();
        }
        engine.accept().unwrap();
    }

    let (port, shutdown) = start_server(&db);

    let (code, body) = http_get(port, &format!("/runs/{run}/snapshot"));
    assert_eq!(code, 200);
    let v: serde_json::Value = serde_json::from_str(&body).unwrap();
    let recent = v["recent_events"]
        .as_array()
        .expect("recent_events 必须是数组");
    assert!(!recent.is_empty(), "首屏应有活动事件");
    // 只带活动事件，不放状态机迁移
    for e in recent {
        assert!(e.get("activity").is_some(), "recent_events 应是活动事件");
    }

    shutdown.store(true, std::sync::atomic::Ordering::Relaxed);
}

/// U3：POST /approve 能放行人工门禁，状态随之更新。
#[test]
fn u3_approve_advances_state() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("a7.db");
    let plan = workflow::bug_fix("x");
    let mut store = Store::open(&db).unwrap();
    let run = RunId::new();
    store
        .create_run_with_config(
            run,
            &plan,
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
    let awaiting = {
        let ws = minimal_workspace();
        let mut engine = Engine::new(&mut store, run)
            .unwrap()
            .with_workspace(ws.path());
        engine.approve_plan().unwrap();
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
                    .artifact("diff")
                    .check("repro", CheckPhase::After, true),
            )
            .with(
                "同场景复验",
                outcome()
                    .artifact("verification")
                    .check("repro", CheckPhase::After, true)
                    .check("tests", CheckPhase::After, true),
            )
            .with(
                "独立审查",
                outcome().review("reviewer", a7gent::domain::Verdict::Pass),
            );
        drive(&mut engine, &mut exec, 16).unwrap();
        engine.approve(plan.tasks[4].id).unwrap();
        drive(&mut engine, &mut exec, 16).unwrap();
        engine.awaiting_tasks().unwrap()
    };
    assert_eq!(awaiting.len(), 1, "应停在一个人工门禁");

    let (port, shutdown) = start_server(&db);
    let body = format!(r#"{{"task_id":"{}"}}"#, awaiting[0]);
    let (code, resp) = http_post(port, &format!("/runs/{run}/approve"), &body);
    assert_eq!(code, 200, "{resp}");

    let (code, snap) = http_get(port, &format!("/runs/{run}/snapshot"));
    assert_eq!(code, 200);
    let v: serde_json::Value = serde_json::from_str(&snap).unwrap();
    assert_eq!(v["state"], "reviewing", "放行后应进入待验收");

    // 再验收
    let (code, _) = http_post(port, &format!("/runs/{run}/accept"), "{}");
    assert_eq!(code, 200);
    let (_, snap) = http_get(port, &format!("/runs/{run}/snapshot"));
    let v: serde_json::Value = serde_json::from_str(&snap).unwrap();
    assert_eq!(v["state"], "accepted");

    shutdown.store(true, std::sync::atomic::Ordering::Relaxed);
}

/// U4：POST /cancel 后 Run=cancelled，且没有 Running 残留。
#[test]
fn u4_cancel_ends_run() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("a7.db");
    let plan = workflow::investigation("x");
    let mut store = Store::open(&db).unwrap();
    let run = RunId::new();
    store.create_run(run, &plan, RunState::Draft).unwrap();
    {
        let mut engine = Engine::new(&mut store, run).unwrap();
        engine.approve_plan().unwrap();
        let mut exec = ScriptedExecutor::new()
            .with("调查现状", outcome().artifact("investigation_report"))
            .with("汇总结论", outcome().artifact("conclusion"));
        drive(&mut engine, &mut exec, 8).unwrap();
    }

    let (port, shutdown) = start_server(&db);
    let (code, resp) = http_post(
        port,
        &format!("/runs/{run}/cancel"),
        r#"{"reason":"测试取消"}"#,
    );
    assert_eq!(code, 200, "{resp}");

    let (_, snap) = http_get(port, &format!("/runs/{run}/snapshot"));
    let v: serde_json::Value = serde_json::from_str(&snap).unwrap();
    assert_eq!(v["state"], "cancelled");
    for t in v["tasks"].as_array().unwrap() {
        assert_ne!(t["state"], "running", "取消后不应有 Running: {t}");
    }

    shutdown.store(true, std::sync::atomic::Ordering::Relaxed);
}

/// U5：非法状态的操作返回 409，且不改变状态。
#[test]
fn u5_invalid_operation_returns_409() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("a7.db");
    let run = seed_run(&db); // 已完成
    let (port, shutdown) = start_server(&db);

    let (code, resp) = http_post(port, &format!("/runs/{run}/pause"), "{}");
    assert_eq!(code, 409, "已结束的运行不能暂停: {resp}");

    let (_, snap) = http_get(port, &format!("/runs/{run}/snapshot"));
    let v: serde_json::Value = serde_json::from_str(&snap).unwrap();
    assert_eq!(v["state"], "accepted", "失败的操作不得改变状态");

    shutdown.store(true, std::sync::atomic::Ordering::Relaxed);
}

/// U6：非回环 bind 且未显式允许时，写端点 403。
#[test]
fn u6_remote_bind_blocks_writes_by_default() {
    // 直接用 0.0.0.0 绑定不方便测，改为构造非回环的 ctx 语义：
    // 用 allow_remote_writes=false + 非回环 bind 启动（端口仍可连到本机）。
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("a7.db");
    let run = seed_run(&db);

    let port = {
        let probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        probe.local_addr().unwrap().port()
    };
    let shutdown = Arc::new(AtomicBool::new(false));
    let flag = shutdown.clone();
    let db2 = db.clone();
    std::thread::spawn(move || {
        let _ = serve(
            ServerConfig {
                bind: format!("0.0.0.0:{port}"),
                db_path: db2,
                allow_remote_writes: false,
                driver: None,
            },
            flag,
        );
    });
    for _ in 0..100 {
        if TcpStream::connect(("127.0.0.1", port)).is_ok() {
            break;
        }
        std::thread::sleep(Duration::from_millis(20));
    }

    let (code, body) = http_post(port, &format!("/runs/{run}/pause"), "{}");
    assert_eq!(code, 403, "非回环默认应拒绝写操作: {body}");
    assert!(body.contains("allow-remote-writes"), "{body}");

    shutdown.store(true, std::sync::atomic::Ordering::Relaxed);
}

/// U5b：CORS 预检返回 204 与允许的方法。
#[test]
fn u5b_cors_preflight_is_handled() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("a7.db");
    seed_run(&db);
    let (port, shutdown) = start_server(&db);

    let mut stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
    stream
        .write_all(
            b"OPTIONS /runs/x/pause HTTP/1.1\r\nHost: localhost\r\nOrigin: http://localhost:5173\r\n\r\n",
        )
        .unwrap();
    let mut reader = BufReader::new(stream);
    let mut status = String::new();
    reader.read_line(&mut status).unwrap();
    assert!(status.contains("204"), "{status}");

    shutdown.store(true, std::sync::atomic::Ordering::Relaxed);
}

// ---------- M3：控制面与执行面分离 ----------

/// M3 核心：任务正在执行时，控制操作仍应成功（不再抢执行锁）。
#[test]
fn m3_pause_succeeds_while_task_is_running() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("a7.db");
    let plan = workflow::investigation("x");
    let mut store = Store::open(&db).unwrap();
    let run = RunId::new();
    store.create_run(run, &plan, RunState::Draft).unwrap();
    let task = plan.tasks[0].id;

    // 模拟"执行者正在跑这个任务"：用引 provolone 公开接口到达 Running。
    // 先批准计划 → Ready/Running，再把任务置为 Running。
    {
        let mut engine = Engine::new(&mut store, run).unwrap();
        engine.approve_plan().unwrap();
        engine
            .set_task_state_stub(task, a7gent::domain::TaskState::Running)
            .unwrap();
        engine.set_run_state_stub(RunState::Running).unwrap();
    }

    let (port, shutdown) = start_server(&db);
    let (code, body) = http_post(port, &format!("/runs/{run}/pause"), "{}");
    assert_eq!(code, 200, "任务运行中 pause 必须成功，实际: {body}");
    let response: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(response["command"]["state"], "accepted");

    let (_, snap) = http_get(port, &format!("/runs/{run}/snapshot"));
    let v: serde_json::Value = serde_json::from_str(&snap).unwrap();
    assert_eq!(v["state"], "running", "pause 入队后由 owner 驱动循环应用");

    // 模拟 owner 驱动循环 drain 已接受的控制命令。
    {
        let mut store = Store::open(&db).unwrap();
        a7gent::control::apply_pending(&mut store, run).unwrap();
    }
    let (_, snap) = http_get(port, &format!("/runs/{run}/snapshot"));
    let v: serde_json::Value = serde_json::from_str(&snap).unwrap();
    assert_eq!(v["state"], "pausing");

    shutdown.store(true, std::sync::atomic::Ordering::Relaxed);
}

/// 控制面拒绝非法状态时返回 409，且不改变状态。
#[test]
fn m3_control_rejects_invalid_state_with_409() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("a7.db");
    let run = seed_run(&db); // 已 accepted
    let (port, shutdown) = start_server(&db);

    let (code, body) = http_post(port, &format!("/runs/{run}/resume"), "{}");
    assert_eq!(code, 409, "{body}");

    let (_, snap) = http_get(port, &format!("/runs/{run}/snapshot"));
    let v: serde_json::Value = serde_json::from_str(&snap).unwrap();
    assert_eq!(v["state"], "accepted");

    shutdown.store(true, std::sync::atomic::Ordering::Relaxed);
}

/// M11：设备端点返回完整能力，未绑定与已绑定 Run 均返回明确结构。
#[test]
fn m11_device_endpoints_return_devices_and_run_binding() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("a7.db");
    let run = seed_run(&db);
    let device = {
        let mut store = Store::open(&db).unwrap();
        let device = fleet::register_device(&mut store, "worker-a").unwrap();
        let capabilities = DeviceCapabilities {
            can_run_agents: true,
            max_concurrency: 3,
            providers: vec!["codex".into()],
        };
        store
            .set_device_capabilities(&device.id, &capabilities)
            .unwrap();
        device
    };
    let (port, shutdown) = start_server(&db);

    let (code, body) = http_get(port, "/devices");
    assert_eq!(code, 200, "{body}");
    let response: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(response["devices"][0]["id"], device.id);
    assert_eq!(response["devices"][0]["name"], "worker-a");
    assert_eq!(response["devices"][0]["capabilities"]["max_concurrency"], 3);
    assert_eq!(
        response["devices"][0]["capabilities"]["providers"][0],
        "codex"
    );

    let (code, body) = http_get(port, &format!("/runs/{run}/device"));
    assert_eq!(code, 200, "{body}");
    let response: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert!(response["device"].is_null());

    let mut store = Store::open(&db).unwrap();
    fleet::bind_run_to_device(&mut store, run, &device.id).unwrap();
    let (code, body) = http_get(port, &format!("/runs/{run}/device"));
    assert_eq!(code, 200, "{body}");
    let response: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(response["device"]["id"], device.id);
    assert_eq!(response["device"]["capabilities"]["max_concurrency"], 3);

    shutdown.store(true, std::sync::atomic::Ordering::Relaxed);
}

// ---------------------------------------------------------------------------
// M15' 切片 2：SSE 断线重连（Last-Event-ID）、事件分页、保留水位。
// ---------------------------------------------------------------------------

/// 发送一个带自定义请求头的 GET，返回原始响应状态行与 SSE 数据行。
fn sse_get(
    port: u16,
    path: &str,
    headers: &[(&str, &str)],
    read_timeout: Duration,
) -> (String, Vec<String>) {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
    let mut request = format!("GET {path} HTTP/1.1\r\nHost: localhost\r\n");
    for (name, value) in headers {
        request.push_str(&format!("{name}: {value}\r\n"));
    }
    request.push_str("\r\n");
    stream.write_all(request.as_bytes()).unwrap();
    stream.set_read_timeout(Some(read_timeout)).unwrap();

    let mut reader = BufReader::new(stream);
    let mut status = String::new();
    reader.read_line(&mut status).unwrap();
    let mut data_lines = Vec::new();
    loop {
        let mut line = String::new();
        match reader.read_line(&mut line) {
            Ok(0) => break,
            Ok(_) => {
                if let Some(rest) = line.strip_prefix("data: ") {
                    data_lines.push(rest.trim().to_string());
                }
                if line.starts_with("event: end") {
                    break;
                }
            }
            Err(_) => break,
        }
    }
    (status, data_lines)
}

/// 重连只收增量：Last-Event-ID 头优先于 ?after=，不重复回放全量历史。
#[test]
fn m15_sse_last_event_id_wins_over_after_and_replays_only_increment() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("a7.db");
    let run = seed_run(&db);
    let last = {
        let store = Store::open(&db).unwrap();
        store.last_event_sequence(run).unwrap()
    };
    assert!(last > 1);
    let (port, shutdown) = start_server(&db);

    // 头带 last-1、查询串故意带 after=0：以头为准，只收到最后一条。
    let (status, data) = sse_get(
        port,
        &format!("/runs/{run}/events?after=0"),
        &[("Last-Event-ID", &(last - 1).to_string())],
        Duration::from_secs(2),
    );
    assert!(status.contains("200"), "{status}");
    assert_eq!(data.len(), 1, "只应收到增量一条，实际 {data:?}");
    let event: serde_json::Value = serde_json::from_str(&data[0]).unwrap();
    assert_eq!(event["sequence"], last);

    shutdown.store(true, std::sync::atomic::Ordering::Relaxed);
}

/// live：无 Last-Event-ID 也无 after 时从尾部起播，不回放历史。
#[test]
fn m15_sse_without_cursor_starts_from_tail() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("a7.db");
    let run = seed_run(&db);
    let (port, shutdown) = start_server(&db);

    let (status, data) = sse_get(
        port,
        &format!("/runs/{run}/events"),
        &[],
        Duration::from_secs(2),
    );
    assert!(status.contains("200"), "{status}");
    assert!(data.is_empty(), "live 起播不应回放历史，实际 {data:?}");

    shutdown.store(true, std::sync::atomic::Ordering::Relaxed);
}

/// 分页端点：游标衔接不重不漏，next_after 推进到底。
#[test]
fn m15_events_page_cursor_walks_the_whole_log() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("a7.db");
    let run = seed_run(&db);
    let expected: Vec<u64> = {
        let store = Store::open(&db).unwrap();
        store
            .events(run)
            .unwrap()
            .iter()
            .map(|e| e.sequence)
            .collect()
    };
    assert!(expected.len() > 3);
    let (port, shutdown) = start_server(&db);

    let mut after = 0u64;
    let mut seen = Vec::new();
    loop {
        let (code, body) = http_get(
            port,
            &format!("/runs/{run}/events/page?after={after}&limit=2"),
        );
        assert_eq!(code, 200, "{body}");
        let v: serde_json::Value = serde_json::from_str(&body).unwrap();
        let events = v["events"].as_array().expect("events 数组");
        if events.is_empty() {
            assert_eq!(v["next_after"].as_u64().unwrap(), after, "空页游标不动");
            break;
        }
        for event in events {
            seen.push(event["sequence"].as_u64().unwrap());
        }
        let next = v["next_after"].as_u64().unwrap();
        assert!(next >= after, "游标不能倒退");
        if next == after {
            break;
        }
        after = next;
    }
    assert_eq!(seen, expected, "分页遍历应恰好覆盖全部事件");
    assert!(expected.len() > 3);

    shutdown.store(true, std::sync::atomic::Ordering::Relaxed);
}

/// 建一个带 workspace 的 Run，并注入超过保留水位的事件；返回 (run, workspace)。
fn seed_run_with_archived_events(
    db: &std::path::Path,
    event_count: usize,
) -> (RunId, tempfile::TempDir) {
    let workspace = tempfile::tempdir().unwrap();
    let plan = workflow::investigation("归档事件");
    let run = RunId::new();
    let mut store = Store::open_with_event_watermark(db, 2).unwrap();
    store
        .create_run_with_config(
            run,
            &plan,
            RunState::Draft,
            Some(workspace.path()),
            None,
            None,
        )
        .unwrap();
    for i in 0..event_count {
        store
            .append_event(
                run,
                None,
                "test",
                "tick",
                serde_json::json!({ "i": i }),
                i as i64,
            )
            .unwrap();
    }
    (run, workspace)
}

/// 超大游标（u64::MAX）：水位判断不得回绕成 0（debug 会 panic），
/// 分页不得符号回绕成负数而返回全量；一律返回空页。
#[test]
fn m15_huge_cursor_returns_empty_without_wrapping() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("a7.db");
    let (run, _workspace) = seed_run_with_archived_events(&db, 5);
    let plain = seed_run(&db);
    let (port, shutdown) = start_server(&db);

    // 归档过的 Run（floor > 1）：saturating 后不误报 410，直接空页。
    let (code, body) = http_get(
        port,
        &format!("/runs/{run}/events/page?after={}&limit=10", u64::MAX),
    );
    assert_eq!(code, 200, "{body}");
    let v: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert!(
        v["events"].as_array().unwrap().is_empty(),
        "超大游标应返回空页: {body}"
    );

    // 未归档的 Run：同样空页（此前 `after as i64` 回绕成 -1 会返回全量）。
    let (code, body) = http_get(
        port,
        &format!("/runs/{plain}/events/page?after={}&limit=10", u64::MAX),
    );
    assert_eq!(code, 200, "{body}");
    let v: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert!(
        v["events"].as_array().unwrap().is_empty(),
        "未归档 Run 的超大游标也应返回空页: {body}"
    );

    // SSE 路径带超大 Last-Event-ID：水位判断共用，不能 panic / 断连。
    let (status, _) = sse_get(
        port,
        &format!("/runs/{run}/events"),
        &[("Last-Event-ID", &u64::MAX.to_string())],
        Duration::from_secs(2),
    );
    assert!(status.contains("200"), "{status}");

    shutdown.store(true, std::sync::atomic::Ordering::Relaxed);
}

/// 水位外请求：分页与 SSE 都返回 410 + 归档文件引用；水位内照常返回。
#[test]
fn m15_requests_below_watermark_get_410_with_archive_reference() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("a7.db");
    let (run, workspace) = seed_run_with_archived_events(&db, 5);
    let (port, shutdown) = start_server(&db);

    let (code, body) = http_get(port, &format!("/runs/{run}/events/page?after=1&limit=10"));
    assert_eq!(code, 410, "{body}");
    let v: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(v["watermark"], 4);
    let archive = v["archive"].as_str().expect("应给出归档文件路径");
    assert!(
        archive.ends_with(&format!(".a7gent/events-archive/{run}.jsonl")),
        "{archive}"
    );
    assert!(
        std::path::Path::new(archive).exists(),
        "410 引用的归档文件必须真实存在: {archive}"
    );
    assert!(archive.starts_with(workspace.path().to_str().unwrap()));

    // 水位内游标不受影响：3 之后的事件仍可取到 4/5。
    let (code, body) = http_get(port, &format!("/runs/{run}/events/page?after=3&limit=10"));
    assert_eq!(code, 200, "{body}");
    let v: serde_json::Value = serde_json::from_str(&body).unwrap();
    let seqs: Vec<u64> = v["events"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| e["sequence"].as_u64().unwrap())
        .collect();
    assert_eq!(seqs, vec![4, 5]);

    // SSE 同样 410（带 Last-Event-ID 的自动重连场景）。
    let (status, _) = sse_get(
        port,
        &format!("/runs/{run}/events"),
        &[("Last-Event-ID", "1")],
        Duration::from_secs(2),
    );
    assert!(status.contains("410"), "{status}");

    shutdown.store(true, std::sync::atomic::Ordering::Relaxed);
}

/// 慢订阅者：一个不读的 SSE 客户端灌满发送缓冲，不得拖住
/// 同进程的第二订阅者（响应头）与写端点（HTTP 写请求）。
#[test]
fn m15_slow_subscriber_does_not_block_other_connections() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("a7.db");
    let plan = workflow::investigation("慢订阅者");
    let run = RunId::new();
    {
        let mut store = Store::open(&db).unwrap();
        store.create_run(run, &plan, RunState::Draft).unwrap();
        // 约 12MB 事件，足以灌满回环套接字的发送缓冲。
        let blob = "x".repeat(40 * 1024);
        for i in 0..300 {
            store
                .append_event(
                    run,
                    None,
                    "test",
                    "bulk",
                    serde_json::json!({ "blob": blob, "i": i }),
                    i,
                )
                .unwrap();
        }
    }
    let (port, shutdown) = start_server(&db);

    // 不读响应的慢订阅者。
    let mut slow = TcpStream::connect(("127.0.0.1", port)).unwrap();
    slow.write_all(
        format!("GET /runs/{run}/events?after=0 HTTP/1.1\r\nHost: localhost\r\n\r\n").as_bytes(),
    )
    .unwrap();
    std::thread::sleep(Duration::from_millis(500));

    // 第二订阅者：响应头必须立即到达。
    let started = std::time::Instant::now();
    {
        let mut stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
        stream
            .write_all(
                format!("GET /runs/{run}/events?after=999999 HTTP/1.1\r\nHost: localhost\r\n\r\n")
                    .as_bytes(),
            )
            .unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        let mut reader = BufReader::new(stream);
        let mut status = String::new();
        reader.read_line(&mut status).unwrap();
        assert!(status.contains("200"), "第二订阅者被拖住: {status}");
    }
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "第二订阅者响应头迟到: {:?}",
        started.elapsed()
    );

    // 写端点：同样不能被慢订阅者拖住。
    let started = std::time::Instant::now();
    let (code, _) = http_post(port, &format!("/runs/{run}/accept"), "{}");
    assert!(code != 0, "写端点应返回状态码");
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "写端点被慢订阅者拖住: {:?}",
        started.elapsed()
    );

    drop(slow);
    shutdown.store(true, std::sync::atomic::Ordering::Relaxed);
}

/// 页面「新建运行」：建 Run、批准计划、返回快照。
#[test]
fn m16_web_create_run_creates_and_approves_plan() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("a7.db");
    let workspace = dir.path().join("ws");
    std::fs::create_dir_all(&workspace).unwrap();
    let (port, shutdown) = start_server(&db);

    let body = serde_json::json!({
        "objective": "从页面创建",
        "template": "investigation",
        "cwd": workspace.to_string_lossy(),
        "runtime": "demo",
    })
    .to_string();
    let (code, text) = http_post(port, "/runs", &body);
    assert_eq!(code, 201, "{text}");
    let created: serde_json::Value = serde_json::from_str(&text).unwrap();
    // 测试没有配置 driver：只建 Run，不自动执行。
    assert_eq!(created["driver"], "disabled", "{text}");
    let run_id = created["run_id"].as_str().expect("run_id");

    let (code, text) = http_get(port, &format!("/runs/{run_id}/snapshot"));
    assert_eq!(code, 200, "{text}");
    let snap: serde_json::Value = serde_json::from_str(&text).unwrap();
    assert_eq!(snap["state"], "ready", "计划应在创建时被批准: {snap}");
    assert_eq!(snap["workflow"], "investigation");
    assert_eq!(snap["objective"], "从页面创建");
    assert_eq!(snap["tasks"].as_array().unwrap().len(), 2);
    // 首屏事件包含状态机迁移（不再只剩 task.activity）。
    assert!(
        snap["recent_events"]
            .as_array()
            .unwrap()
            .iter()
            .any(|e| e["kind"] == "plan.approved"),
        "recent_events 应包含计划批准事件: {snap}"
    );

    let (_, text) = http_get(port, "/runs");
    let runs: serde_json::Value = serde_json::from_str(&text).unwrap();
    assert!(runs["runs"]
        .as_array()
        .unwrap()
        .iter()
        .any(|run| run["run_id"] == run_id && run["objective"] == "从页面创建"));

    // 表单默认值：测试没配 driver，模板列表固定。
    let (code, text) = http_get(port, "/config");
    assert_eq!(code, 200, "{text}");
    let config: serde_json::Value = serde_json::from_str(&text).unwrap();
    assert_eq!(config["driver"], false);
    assert_eq!(config["providers"]["demo"], true);
    assert_eq!(config["templates"][0], "investigation");

    shutdown.store(true, std::sync::atomic::Ordering::Relaxed);
}

/// 页面「新建运行」的入参校验：错误要在创建前挡掉。
#[test]
fn m16_web_create_run_validates_input() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("a7.db");
    let workspace = dir.path().join("ws");
    std::fs::create_dir_all(&workspace).unwrap();
    let (port, shutdown) = start_server(&db);
    let cwd = workspace.to_string_lossy().into_owned();

    let (code, text) = http_post(port, "/runs", r#"{"objective":"  "}"#);
    assert_eq!(code, 400, "{text}");
    assert!(text.contains("目标不能为空"), "{text}");

    let body = serde_json::json!({
        "objective": "加分页", "template": "feature", "cwd": cwd, "runtime": "demo",
    })
    .to_string();
    let (code, text) = http_post(port, "/runs", &body);
    assert_eq!(code, 400, "{text}");
    assert!(text.contains("checks.cfg"), "{text}");

    let body = serde_json::json!({
        "objective": "看现状", "template": "investigation", "cwd": cwd, "runtime": "gpt",
    })
    .to_string();
    let (code, text) = http_post(port, "/runs", &body);
    assert_eq!(code, 400, "{text}");
    assert!(text.contains("未知执行器"), "{text}");

    let body = serde_json::json!({
        "objective": "看现状", "template": "investigation",
        "cwd": dir.path().join("missing").to_string_lossy(), "runtime": "demo",
    })
    .to_string();
    let (code, text) = http_post(port, "/runs", &body);
    assert_eq!(code, 400, "{text}");
    assert!(text.contains("工作目录不存在"), "{text}");

    shutdown.store(true, std::sync::atomic::Ordering::Relaxed);
}

/// 页面「新建运行」→ 自动拉起 driver → 放行 → 验收的完整闭环。
#[test]
fn m16_web_create_run_driver_completes_the_run() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("a7.db");
    let workspace = dir.path().join("ws");
    std::fs::create_dir_all(&workspace).unwrap();
    let (port, shutdown) = start_server_with_driver(
        &db,
        Some(std::path::PathBuf::from(env!("CARGO_BIN_EXE_a7gent"))),
    );

    let body = serde_json::json!({
        "objective": "从页面跑完整条流程",
        "template": "investigation",
        "cwd": workspace.to_string_lossy(),
        "runtime": "demo",
    })
    .to_string();
    let (code, text) = http_post(port, "/runs", &body);
    assert_eq!(code, 201, "{text}");
    let created: serde_json::Value = serde_json::from_str(&text).unwrap();
    assert_eq!(created["driver"], "started", "{text}");
    let run_id = created["run_id"].as_str().expect("run_id").to_string();

    let snap = || -> serde_json::Value {
        let (_, text) = http_get(port, &format!("/runs/{run_id}/snapshot"));
        serde_json::from_str(&text).unwrap()
    };
    let wait_for = |predicate: &dyn Fn(&serde_json::Value) -> bool, what: &str| {
        let deadline = std::time::Instant::now() + Duration::from_secs(30);
        loop {
            let snap = snap();
            if predicate(&snap) {
                return snap;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "等待超时：{what}；最后快照: {snap}"
            );
            std::thread::sleep(Duration::from_millis(100));
        }
    };

    // 演示执行器跑到人工门禁。
    let snap = wait_for(
        &|snap| {
            snap["state"] == "blocked"
                && snap["tasks"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|task| task["state"] == "awaiting_input")
        },
        "Run 停在人工门禁",
    );
    let awaiting = snap["tasks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|task| task["state"] == "awaiting_input")
        .unwrap();
    let task_id = awaiting["task_id"].as_str().unwrap();

    let body = serde_json::json!({ "task_id": task_id }).to_string();
    let (code, text) = http_post(port, &format!("/runs/{run_id}/approve"), &body);
    assert_eq!(code, 200, "{text}");

    wait_for(&|snap| snap["state"] == "reviewing", "Run 进入待验收");

    let (code, text) = http_post(port, &format!("/runs/{run_id}/accept"), "{}");
    assert_eq!(code, 200, "{text}");
    wait_for(&|snap| snap["state"] == "accepted", "Run 验收完成");

    shutdown.store(true, std::sync::atomic::Ordering::Relaxed);
}
