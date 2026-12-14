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
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
    port
}

fn connect_ready(port: u16) -> TcpStream {
    for _ in 0..100 {
        if let Ok(stream) = TcpStream::connect(("127.0.0.1", port)) {
            return stream;
        }
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
    panic!("server should listen on {port}");
}

fn raw_request(port: u16, request: &str) -> (u16, String) {
    let stream = connect_ready(port);
    let mut writer = stream.try_clone().unwrap();

    // 先解析 Content-Length：超长请求只发头部即可让服务端凭声明长度拒绝。
    let header_end = request
        .find("\r\n\r\n")
        .map(|pos| pos + 4)
        .unwrap_or(request.len());
    let declared_length = request[..header_end]
        .lines()
        .find_map(|line| {
            let line = line.to_ascii_lowercase();
            line.strip_prefix("content-length:").map(str::to_owned)
        })
        .and_then(|value| value.trim().parse::<usize>().ok())
        .unwrap_or_else(|| request.len() - header_end);
    writer.write_all(&request.as_bytes()[..header_end]).unwrap();
    writer.flush().unwrap();
    let oversized = declared_length > 1024 * 1024;

    // 客户端继续写未被服务端读取的大请求体会触发 RST，导致状态行读不到。
    let body = request.as_bytes()[header_end..].to_vec();
    let write_thread = if oversized || body.is_empty() {
        None
    } else {
        Some(std::thread::spawn(move || {
            std::thread::sleep(std::time::Duration::from_millis(50));
            let _ = writer.write_all(&body);
            let _ = writer.flush();
        }))
    };

    let mut reader = BufReader::new(stream);
    let mut status = String::new();
    if reader.read_line(&mut status).unwrap_or(0) == 0 {
        if let Some(thread) = write_thread {
            let _ = thread.join();
        }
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
        if reader.read_line(&mut line).unwrap_or(0) == 0 || line == "\r\n" {
            break;
        }
        if let Some(v) = line.to_ascii_lowercase().strip_prefix("content-length:") {
            content_length = v.trim().parse().unwrap_or(0);
        }
    }
    let mut buf = vec![0u8; content_length];
    if content_length > 0 {
        let _ = reader.read_exact(&mut buf);
    }
    if let Some(thread) = write_thread {
        let _ = thread.join();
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

/// S0.5-D：绑定回环地址时，写端点的 Host 不能是任意域名。
/// 恶意页面把域名解析到 127.0.0.1 时 Origin 与 Host 一致，仍必须被拒绝。
#[test]
fn loopback_bind_rejects_non_loopback_host_even_when_origin_matches() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("s.db");
    a7gent::store::Store::open(&db).unwrap();
    let port = start_server(&db);
    let request = "POST /runs/00000000-0000-0000-0000-000000000000/cancel HTTP/1.1\r\n\
                   Host: evil.example\r\nOrigin: http://evil.example\r\n\
                   Content-Type: application/json\r\nContent-Length: 2\r\n\r\n{}";
    let (code, _) = raw_request(port, request);
    assert_eq!(
        code, 403,
        "回环绑定下非回环 Host 的写请求应被拒绝（DNS rebinding）"
    );
}

/// GET 列表端点（F-1/D10）：回环绑定下用非回环 Host 请求 `/runs` 必须被拒绝，
/// 防止 DNS rebinding 跨源枚举全库 Run。
#[test]
fn get_runs_list_rejects_non_loopback_host() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("s.db");
    a7gent::store::Store::open(&db).unwrap();
    let port = start_server(&db);
    let request = "GET /runs HTTP/1.1\r\nHost: evil.example\r\n\r\n";
    let (code, _) = raw_request(port, request);
    assert_eq!(
        code, 403,
        "非回环 Host 的 GET /runs 应被拒绝（DNS rebinding）"
    );
}

/// GET 列表端点（F-1/D10）：跨源 Origin 请求 `/devices` 必须被拒绝。
#[test]
fn get_devices_list_rejects_foreign_origin() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("s.db");
    a7gent::store::Store::open(&db).unwrap();
    let port = start_server(&db);
    let request = "GET /devices HTTP/1.1\r\nHost: 127.0.0.1\r\nOrigin: http://evil.example\r\n\r\n";
    let (code, _) = raw_request(port, request);
    assert_eq!(code, 403, "跨源 Origin 的 GET /devices 应被拒绝");
}

/// 64 个空闲连接占满上限后，第 65 个连接应被立即关闭。
#[test]
fn sixty_fifth_connection_is_closed_immediately() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("s.db");
    a7gent::store::Store::open(&db).unwrap();
    let port = start_server(&db);
    let idle: Vec<_> = (0..64)
        .map(|_| TcpStream::connect(("127.0.0.1", port)).unwrap())
        .collect();
    // 服务端 accept 到 64 个连接并非同一瞬间完成，直接用单次读取会依赖固定 sleep
    // 的时序假设；这里改为有总预算的重试等待，避免高负载下的偶发失败。
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    let mut eof = false;
    while std::time::Instant::now() < deadline {
        let mut excess = TcpStream::connect(("127.0.0.1", port)).unwrap();
        excess
            .set_read_timeout(Some(std::time::Duration::from_millis(250)))
            .unwrap();
        let mut byte = [0u8; 1];
        match excess.read(&mut byte) {
            Ok(0) => {
                eof = true;
                break;
            }
            Ok(_) => {
                panic!("超过并发上限的连接应被服务端关闭，实际读到了数据");
            }
            Err(e)
                if matches!(
                    e.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                ) =>
            {
                drop(excess);
                std::thread::sleep(std::time::Duration::from_millis(25));
                continue;
            }
            Err(e) => {
                panic!("第 65 个连接读取失败，但并非等待超时: {e}");
            }
        }
    }
    assert!(
        eof,
        "并发上限未被触发：在总预算内第 65 个连接始终未被服务端关闭"
    );
    drop(idle);
}
