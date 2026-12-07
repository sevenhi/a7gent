//! HTTP 授权与资源边界（S0-#5）：写端点必须校验来源与内容类型，请求必须有上限。

use a7gent::server::{serve, ServerConfig};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::sync::atomic::AtomicBool;
use std::sync::Arc;

fn start_server(db: &std::path::Path) -> u16 {
    let port = {
        let probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        probe.local_addr().unwrap().port()
    };
    let shutdown = Arc::new(AtomicBool::new(false));
    let config = ServerConfig {
        bind: format!("127.0.0.1:{port}"),
        db_path: db.to_path_buf(),
        allow_remote_writes: false,
    };
    let flag = shutdown.clone();
    std::thread::spawn(move || {
        let _ = serve(config, flag);
    });
    for _ in 0..100 {
        if TcpStream::connect(("127.0.0.1", port)).is_ok() {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
    port
}

fn raw_request(port: u16, request: &str) -> (u16, String) {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
    // 超限请求：服务端可能读完头部就关闭连接，客户端写入失败是预期行为。
    let _ = stream.write_all(request.as_bytes());
    let _ = stream.flush();
    let mut reader = BufReader::new(stream);
    let mut status = String::new();
    if reader.read_line(&mut status).unwrap_or(0) == 0 {
        return (0, String::new());
    }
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
    if content_length > 0 {
        reader.read_exact(&mut buf).unwrap();
    }
    (code, String::from_utf8_lossy(&buf).into_owned())
}

/// 外源 Origin 的写请求必须被拒绝。
#[test]
fn foreign_origin_write_is_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("s.db");
    a7gent::store::Store::open(&db).unwrap();
    let port = start_server(&db);
    let request = "POST /runs/00000000-0000-0000-0000-000000000000/cancel HTTP/1.1\r\n\
                   Host: 127.0.0.1\r\nOrigin: http://evil.example\r\nContent-Length: 2\r\n\r\n{}";
    let (code, _body) = raw_request(port, request);
    assert!(
        matches!(code, 403 | 400 | 415),
        "外源 Origin 写请求应被拒绝，实际 {code}"
    );
}

/// text/plain 的写请求必须被拒绝（防简单表单跨站提交）。
#[test]
fn plain_text_write_is_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("s.db");
    a7gent::store::Store::open(&db).unwrap();
    let port = start_server(&db);
    let request = "POST /runs/00000000-0000-0000-0000-000000000000/cancel HTTP/1.1\r\n\
                   Host: 127.0.0.1\r\nContent-Type: text/plain\r\nContent-Length: 2\r\n\r\n{}";
    let (code, _) = raw_request(port, request);
    assert!(
        matches!(code, 403 | 400 | 415),
        "text/plain 写请求应被拒绝，实际 {code}"
    );
}

/// 超过上限的请求体必须被拒绝，不能先分配再读。
#[test]
fn oversized_body_is_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("s.db");
    a7gent::store::Store::open(&db).unwrap();
    let port = start_server(&db);
    let huge = "x".repeat(1024 * 1024 + 10);
    let request = format!(
        "POST /runs/00000000-0000-0000-0000-000000000000/cancel HTTP/1.1\r\n\
         Host: 127.0.0.1\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{huge}",
        huge.len()
    );
    let (code, _) = raw_request(port, &request);
    assert_eq!(code, 413, "超限请求体应返回 413");
}
