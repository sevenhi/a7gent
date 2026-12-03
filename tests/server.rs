//! 阶段 F 验收：HTTP + SSE 事件流。
//!
//! 用真实 TCP 连接验证，不起 mock。

use a7gent::domain::{CheckPhase, RunId, RunState};
use a7gent::engine::{drive, Engine};
use a7gent::executor::{outcome, ScriptedExecutor};
use a7gent::server::{serve, ServerConfig};
use a7gent::store::Store;
use a7gent::workflow;
use std::io::{BufRead, BufReader, Write};
use std::net::TcpStream;
use std::sync::atomic::AtomicBool;
use std::sync::Arc;
use std::time::Duration;

/// 起一个真实服务，返回端口。
fn start_server(db: &std::path::Path) -> (u16, Arc<AtomicBool>) {
    let port = {
        let probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        probe.local_addr().unwrap().port()
    };
    let shutdown = Arc::new(AtomicBool::new(false));
    let config = ServerConfig {
        bind: format!("127.0.0.1:{port}"),
        db_path: db.to_path_buf(),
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
    store.create_run(run, &plan, RunState::Draft).unwrap();
    {
        let mut engine = Engine::new(&mut store, run).unwrap();
        engine.approve_plan().unwrap();
        let mut exec = ScriptedExecutor::new()
            .with(
                "复现问题",
                outcome().check("repro", CheckPhase::Before, false).check(
                    "repro",
                    CheckPhase::After,
                    true,
                ),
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
                    .check("tests", CheckPhase::After, true),
            )
            .with(
                "独立审查",
                outcome().review("reviewer", a7gent::domain::Verdict::Pass),
            );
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
