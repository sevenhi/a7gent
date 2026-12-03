//! 最小 HTTP + SSE 服务：让 UI 能订阅运行状态与过程事件。
//!
//! 直接基于 `std::net::TcpListener`，不引入 tokio/axum：
//! 这一层只需并发处理少量连接，手写足够，且能把依赖面控制在现有范围。
//!
//! 安全默认：只监听 `127.0.0.1`。

use crate::domain::{RunId, TaskState};
use crate::store::{Store, StoreError};
use std::io::{BufRead, BufReader, Write};
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

pub struct ServerConfig {
    pub bind: String,
    pub db_path: PathBuf,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            bind: "127.0.0.1:7777".to_string(),
            db_path: PathBuf::from("a7gent.db"),
        }
    }
}

/// 启动服务并阻塞。`shutdown` 置真后停止接受新连接。
pub fn serve(config: ServerConfig, shutdown: Arc<AtomicBool>) -> std::io::Result<()> {
    let listener = TcpListener::bind(&config.bind)?;
    listener.set_nonblocking(true)?;
    println!("a7gent 事件流: http://{}/health", config.bind);

    let db = Arc::new(config.db_path);
    loop {
        if shutdown.load(Ordering::Relaxed) {
            break;
        }
        match listener.accept() {
            Ok((stream, _peer)) => {
                let db = db.clone();
                std::thread::spawn(move || {
                    if let Err(e) = handle(stream, &db) {
                        eprintln!("请求处理失败: {e}");
                    }
                });
            }
            Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                std::thread::sleep(std::time::Duration::from_millis(50));
            }
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

fn handle(mut stream: TcpStream, db: &PathBuf) -> std::io::Result<()> {
    let mut reader = BufReader::new(stream.try_clone()?);
    let mut request_line = String::new();
    reader.read_line(&mut request_line)?;
    // 读完请求头，避免客户端等待。
    loop {
        let mut line = String::new();
        if reader.read_line(&mut line)? == 0 || line == "\r\n" {
            break;
        }
    }

    let mut parts = request_line.split_whitespace();
    let method = parts.next().unwrap_or("");
    let target = parts.next().unwrap_or("/");
    if method != "GET" {
        return respond(&mut stream, 405, "text/plain", "method not allowed");
    }

    let (path, query) = match target.split_once('?') {
        Some((p, q)) => (p, q),
        None => (target, ""),
    };

    match path {
        "/health" => respond_json(
            &mut stream,
            serde_json::json!({ "status": "ok", "version": env!("CARGO_PKG_VERSION") }),
        ),
        "/runs" => list_runs(&mut stream, db),
        p if p.starts_with("/runs/") && p.ends_with("/snapshot") => {
            let id = p.trim_start_matches("/runs/").trim_end_matches("/snapshot");
            snapshot(&mut stream, db, id)
        }
        p if p.starts_with("/runs/") && p.ends_with("/events") => {
            let id = p.trim_start_matches("/runs/").trim_end_matches("/events");
            let after = query
                .split('&')
                .find_map(|kv| kv.strip_prefix("after="))
                .and_then(|v| v.parse::<u64>().ok())
                .unwrap_or(0);
            stream_events(&mut stream, db, id, after)
        }
        _ => respond(&mut stream, 404, "text/plain", "not found"),
    }
}

fn open(db: &PathBuf) -> Result<Store, StoreError> {
    Store::open(db)
}

fn list_runs(stream: &mut TcpStream, db: &PathBuf) -> std::io::Result<()> {
    let store = match open(db) {
        Ok(s) => s,
        Err(e) => return respond(stream, 500, "text/plain", &e.to_string()),
    };
    // 只暴露有事件的运行，避免把无关库里的旧数据都列出来。
    let runs = store.list_run_ids().unwrap_or_default();
    let items: Vec<serde_json::Value> = runs
        .into_iter()
        .map(|id| {
            serde_json::json!({
                "run_id": id.to_string(),
                "state": store.run_state(id).ok().flatten(),
            })
        })
        .collect();
    respond_json(stream, serde_json::json!({ "runs": items }))
}

fn snapshot(stream: &mut TcpStream, db: &PathBuf, raw_id: &str) -> std::io::Result<()> {
    let run_id: RunId = match raw_id.parse() {
        Ok(id) => id,
        Err(_) => return respond(stream, 400, "text/plain", "invalid run id"),
    };
    let store = match open(db) {
        Ok(s) => s,
        Err(e) => return respond(stream, 500, "text/plain", &e.to_string()),
    };
    let Some(plan) = store.load_plan(run_id).ok().flatten() else {
        return respond(stream, 404, "text/plain", "run not found");
    };
    let states = store.task_states(run_id).unwrap_or_default();
    let tasks: Vec<serde_json::Value> = plan
        .tasks
        .iter()
        .map(|t| {
            let state = states
                .iter()
                .find(|(id, _)| *id == t.id)
                .map(|(_, s)| *s)
                .unwrap_or(TaskState::Pending);
            let evidence = store.evidence(run_id, t.id).unwrap_or_default();
            serde_json::json!({
                "task_id": t.id.to_string(),
                "title": t.title,
                "role": t.role,
                "access": t.access,
                "state": state,
                "artifacts": evidence.artifacts.len(),
                "checks": evidence.checks.len(),
                "reviews": evidence.reviews.len(),
            })
        })
        .collect();
    let events = store.events(run_id).unwrap_or_default();
    let last_seq = events.last().map(|e| e.sequence).unwrap_or(0);

    respond_json(
        stream,
        serde_json::json!({
            "run_id": run_id.to_string(),
            "objective": plan.objective,
            "workflow": plan.workflow,
            "workflow_version": plan.workflow_version,
            "state": store.run_state(run_id).ok().flatten(),
            "tasks": tasks,
            "last_sequence": last_seq,
        }),
    )
}

fn stream_events(
    stream: &mut TcpStream,
    db: &PathBuf,
    raw_id: &str,
    mut after: u64,
) -> std::io::Result<()> {
    let run_id: RunId = match raw_id.parse() {
        Ok(id) => id,
        Err(_) => return respond(stream, 400, "text/plain", "invalid run id"),
    };

    stream.write_all(
        b"HTTP/1.1 200 OK\r\n\
          Content-Type: text/event-stream\r\n\
          Cache-Control: no-cache\r\n\
          Connection: keep-alive\r\n\
          Access-Control-Allow-Origin: *\r\n\r\n",
    )?;
    stream.flush()?;

    let mut idle_ticks = 0u32;
    loop {
        let store = match open(db) {
            Ok(s) => s,
            Err(_) => break,
        };
        let events = store.events(run_id).unwrap_or_default();
        let mut wrote = false;
        let pending: Vec<_> = events
            .iter()
            .filter(|e| e.sequence > after)
            .cloned()
            .collect();
        for event in pending {
            let payload = serde_json::json!({
                "sequence": event.sequence,
                "kind": event.kind,
                "task_id": event.task_id.map(|t| t.to_string()),
                "actor": event.actor,
                "payload": event.payload,
                "ts_millis": event.ts_millis,
            });
            write!(stream, "id: {}\ndata: {}\n\n", event.sequence, payload)?;
            after = event.sequence;
            wrote = true;
        }
        if wrote {
            stream.flush()?;
            idle_ticks = 0;
        } else {
            idle_ticks += 1;
            // 心跳注释行，保持连接不被中间层掐断。
            if idle_ticks.is_multiple_of(10) {
                stream.write_all(b": keep-alive\n\n")?;
                stream.flush()?;
            }
        }

        // 运行结束且事件已推完：发送终止事件后关闭。
        // 注意：不能用 `!wrote` 判断——补历史那一轮 wrote=true，
        // 会导致 end 永远发不出去。改为"本轮没有新事件可写"。
        let state = store.run_state(run_id).ok().flatten();
        let terminal = matches!(
            state,
            Some(crate::domain::RunState::Accepted)
                | Some(crate::domain::RunState::Cancelled)
                | Some(crate::domain::RunState::Failed)
        );
        if terminal {
            let payload = serde_json::json!({ "state": state });
            write!(stream, "event: end\ndata: {payload}\n\n")?;
            stream.flush()?;
            break;
        }

        std::thread::sleep(std::time::Duration::from_millis(500));
    }
    Ok(())
}

fn respond_json(stream: &mut TcpStream, body: serde_json::Value) -> std::io::Result<()> {
    respond(
        stream,
        200,
        "application/json",
        &serde_json::to_string(&body).unwrap_or_else(|_| "{}".to_string()),
    )
}

fn respond(
    stream: &mut TcpStream,
    status: u16,
    content_type: &str,
    body: &str,
) -> std::io::Result<()> {
    let reason = match status {
        200 => "OK",
        400 => "Bad Request",
        404 => "Not Found",
        405 => "Method Not Allowed",
        _ => "Internal Server Error",
    };
    write!(
        stream,
        "HTTP/1.1 {status} {reason}\r\n\
         Content-Type: {content_type}\r\n\
         Content-Length: {}\r\n\
         Access-Control-Allow-Origin: *\r\n\
         Connection: close\r\n\r\n{body}",
        body.len()
    )?;
    stream.flush()
}
