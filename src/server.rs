//! 最小 HTTP + SSE 服务：让 UI 能订阅运行状态与过程事件。
//!
//! 直接基于 `std::net::TcpListener`，不引入 tokio/axum：
//! 这一层只需并发处理少量连接，手写足够，且能把依赖面控制在现有范围。
//!
//! 安全默认：只监听 `127.0.0.1`。

use crate::domain::{RunId, TaskState};
use crate::store::{Store, StoreError};
use std::collections::HashMap;
use std::io::{BufRead, BufReader, Write};
use std::net::{TcpListener, TcpStream};
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

/// 并发连接数上限：超限的连接直接拒绝。
const MAX_CONNECTIONS: usize = 64;

/// 单次读 / 写的超时：按**单次系统调用**计，不是整条连接的总时长，
/// 因此空闲的 SSE 事件流不会被断开。
const IO_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

pub struct ServerConfig {
    pub bind: String,
    pub db_path: PathBuf,
    /// 非回环地址上是否允许写操作（会驱动真实 Agent 执行命令）。
    /// 默认 false：只有显式开启才能远程下发操作。
    pub allow_remote_writes: bool,
    /// 页面「新建运行」后用来拉起执行进程的 a7gent 可执行文件。
    /// `None` 表示只建 Run 不自动执行（测试与非安装态）。
    pub driver: Option<PathBuf>,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            bind: "127.0.0.1:7777".to_string(),
            db_path: PathBuf::from("a7gent.db"),
            allow_remote_writes: false,
            driver: None,
        }
    }
}

/// 启动服务并阻塞。`shutdown` 置真后停止接受新连接。
pub fn serve(config: ServerConfig, shutdown: Arc<AtomicBool>) -> std::io::Result<()> {
    serve_with_mailbox(config, shutdown, Default::default())
}

pub fn serve_with_mailbox(
    config: ServerConfig,
    shutdown: Arc<AtomicBool>,
    mailbox: crate::executor::MailboxRegistry,
) -> std::io::Result<()> {
    serve_with_registries(config, shutdown, mailbox, Default::default())
}

pub fn serve_with_registries(
    config: ServerConfig,
    shutdown: Arc<AtomicBool>,
    mailbox: crate::executor::MailboxRegistry,
    cancels: crate::executor::CancelRegistry,
) -> std::io::Result<()> {
    let listener = TcpListener::bind(&config.bind)?;
    listener.set_nonblocking(true)?;

    let host = config.bind.rsplit_once(':').map(|(h, _)| h).unwrap_or("");
    let bind_is_loopback = host_is_loopback_or_bind(host, "");
    if !bind_is_loopback && !config.allow_remote_writes {
        println!("注意: 监听非回环地址 {host}，写操作已禁用（加 --allow-remote-writes 开启）");
    }
    println!("a7gent UI: http://{}/", config.bind);

    let ctx = Arc::new(ServerCtx {
        db_path: config.db_path,
        allow_remote_writes: config.allow_remote_writes,
        bind_is_loopback,
        bind_host: host.to_string(),
        mailbox,
        cancels,
        driver: config.driver,
        drivers: Mutex::new(HashMap::new()),
        connections: Arc::new(AtomicUsize::new(0)),
    });
    loop {
        if shutdown.load(Ordering::Relaxed) {
            break;
        }
        match listener.accept() {
            Ok((stream, _peer)) => {
                if ctx.connections.load(Ordering::Relaxed) >= MAX_CONNECTIONS {
                    // 直接拒绝：读完请求再回 503 会继续占用资源，这里立即关闭。
                    drop(stream);
                    continue;
                }
                ctx.connections.fetch_add(1, Ordering::Relaxed);
                let ctx = ctx.clone();
                std::thread::spawn(move || {
                    let _guard = ConnectionGuard(&ctx);
                    if let Err(e) = handle(stream, &ctx) {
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

/// 连接计数守卫：线程结束时递减，无论请求是否正常处理。
struct ConnectionGuard<'a>(&'a ServerCtx);

impl Drop for ConnectionGuard<'_> {
    fn drop(&mut self) {
        self.0.connections.fetch_sub(1, Ordering::Relaxed);
    }
}

/// 一次请求解析后的结果。
struct Request {
    method: String,
    path: String,
    query: String,
    body: String,
    content_type: Option<String>,
    origin: Option<String>,
    host: Option<String>,
    /// `Last-Event-ID` 请求头（SSE 断线重连时浏览器自动带上）。
    last_event_id: Option<String>,
}

/// 请求体上限：控制命令与 mailbox 消息远小于此值。
const MAX_BODY_BYTES: usize = 256 * 1024;

/// 请求头上限：防止畸形请求把内存拖垮。
const MAX_HEADER_BYTES: usize = 16 * 1024;

impl Request {
    fn param(&self, key: &str) -> Option<&str> {
        self.query
            .split('&')
            .find_map(|kv| kv.strip_prefix(&format!("{key}=")))
    }
}

/// 服务运行期的共享上下文。
pub struct ServerCtx {
    pub db_path: PathBuf,
    /// 是否允许非回环地址上的写操作。
    pub allow_remote_writes: bool,
    /// bind 是否为回环地址。
    pub bind_is_loopback: bool,
    /// `--bind` 的主机部分（不含端口），用于校验写请求的 Host。
    pub bind_host: String,
    pub mailbox: crate::executor::MailboxRegistry,
    pub cancels: crate::executor::CancelRegistry,
    /// 拉起执行进程用的可执行文件；`None` 时只有控制面，不自动执行。
    pub driver: Option<PathBuf>,
    /// 每个 Run 目前由本服务拉起的执行进程（`serve --worker`）。
    pub drivers: Mutex<HashMap<RunId, std::process::Child>>,
    /// 当前并发连接数。
    pub connections: Arc<AtomicUsize>,
}

impl ServerCtx {
    /// 写操作是否被允许。
    fn writes_allowed(&self) -> bool {
        self.bind_is_loopback || self.allow_remote_writes
    }
}

fn handle(mut stream: TcpStream, ctx: &ServerCtx) -> std::io::Result<()> {
    // 读写超时按单次系统调用计：慢速或失联的客户端不会永久占住线程，
    // 而空闲的 SSE 流只是"暂时没数据可写"，不会被这个超时断开。
    stream.set_read_timeout(Some(IO_TIMEOUT))?;
    stream.set_write_timeout(Some(IO_TIMEOUT))?;
    let request = match read_request(&mut stream) {
        Ok(Some(r)) => r,
        Ok(None) => return Ok(()),
        Err(e) if e.kind() == std::io::ErrorKind::InvalidData => {
            let status = if e.to_string().contains("body too large") {
                413
            } else {
                400
            };
            return respond(&mut stream, status, "text/plain", &e.to_string());
        }
        Err(e) => return respond(&mut stream, 400, "text/plain", &format!("bad request: {e}")),
    };

    // CORS 预检：浏览器调试时跨端口访问会先发 OPTIONS。
    if request.method == "OPTIONS" {
        return respond_cors_preflight(&mut stream);
    }

    let path = request.path.as_str();
    // GET 读端点也做 Host/Origin 校验（D10）：artifact/events/snapshot 含有源码
    // diff、报告内容与活动细节，`/runs` 与 `/devices` 会枚举全库 Run/设备，
    // DNS rebinding 下可被跨源枚举。`/runs/` 子路径与列表端点一起纳入校验，忽略
    // `/health` 与静态页面。
    if request.method.as_str() == "GET"
        && (path == "/runs"
            || path == "/devices"
            || path == "/config"
            || path.starts_with("/runs/"))
        && !validate_get_origin(&request, ctx)
    {
        return respond_json_status(
            &mut stream,
            403,
            serde_json::json!({ "ok": false, "error": "拒绝跨站读请求" }),
        );
    }
    match (request.method.as_str(), path) {
        ("GET", "/health") => respond_json(
            &mut stream,
            serde_json::json!({ "status": "ok", "version": env!("CARGO_PKG_VERSION") }),
        ),
        ("GET", "/") | ("GET", "/index.html") => respond(
            &mut stream,
            200,
            "text/html; charset=utf-8",
            include_str!("../web/index.html"),
        ),
        ("GET", "/app.js") => respond(
            &mut stream,
            200,
            "text/javascript; charset=utf-8",
            include_str!("../web/app.js"),
        ),
        ("GET", "/style.css") => respond(
            &mut stream,
            200,
            "text/css; charset=utf-8",
            include_str!("../web/style.css"),
        ),
        ("GET", "/runs") => list_runs(&mut stream, &ctx.db_path),
        ("GET", "/config") => server_config(&mut stream, ctx),
        ("POST", "/runs") => create_run(&mut stream, ctx, &request),
        ("GET", "/devices") => devices(&mut stream, &ctx.db_path),
        ("POST", p) if p.starts_with("/runs/") => write_action(&mut stream, ctx, &request, p),
        ("GET", p) if p.starts_with("/runs/") && p.ends_with("/device") => {
            let id = p.trim_start_matches("/runs/").trim_end_matches("/device");
            run_device(&mut stream, &ctx.db_path, id)
        }
        ("GET", p) if p.starts_with("/runs/") && p.contains("/artifacts/") => {
            let rest = p.trim_start_matches("/runs/");
            let Some((raw_id, artifact_id)) = rest.split_once("/artifacts/") else {
                return respond(&mut stream, 400, "text/plain", "malformed artifact path");
            };
            artifact_read(&mut stream, &ctx.db_path, raw_id, artifact_id)
        }
        ("GET", p) if p.starts_with("/runs/") && p.ends_with("/snapshot") => {
            let id = p.trim_start_matches("/runs/").trim_end_matches("/snapshot");
            snapshot(&mut stream, &ctx.db_path, id)
        }
        ("GET", p) if p.starts_with("/runs/") && p.ends_with("/events/page") => {
            let id = p
                .trim_start_matches("/runs/")
                .trim_end_matches("/events/page");
            let after = request
                .param("after")
                .and_then(|v| v.parse::<u64>().ok())
                .unwrap_or(0);
            let limit = request
                .param("limit")
                .and_then(|v| v.parse::<usize>().ok())
                .unwrap_or(200);
            events_page(&mut stream, &ctx.db_path, id, after, limit)
        }
        ("GET", p) if p.starts_with("/runs/") && p.ends_with("/events") => {
            let id = p.trim_start_matches("/runs/").trim_end_matches("/events");
            // Last-Event-ID 头优先于 ?after=（M15' D2）：浏览器自动重连会带头，
            // 而 URL 仍带着首次连接时的旧 after，以头为准才不会重复回放。
            // 两者都没有 → live，从当前尾部起播，不回放历史。
            let from_header = request
                .last_event_id
                .as_deref()
                .and_then(|v| v.trim().parse::<u64>().ok());
            let from_query = request.param("after").and_then(|v| v.parse::<u64>().ok());
            stream_events(&mut stream, &ctx.db_path, id, from_header.or(from_query))
        }
        (_, p) if p.starts_with("/runs/") => {
            respond(&mut stream, 405, "text/plain", "method not allowed")
        }
        _ => respond(&mut stream, 404, "text/plain", "not found"),
    }
}

/// 读取完整请求（含 body）。必须读完 body，否则客户端会一直等。
fn read_request(stream: &mut TcpStream) -> std::io::Result<Option<Request>> {
    let mut reader = BufReader::new(stream.try_clone()?);
    let mut request_line = String::new();
    if reader.read_line(&mut request_line)? == 0 {
        return Ok(None);
    }

    let (method, target) = {
        let mut parts = request_line.split_whitespace();
        (
            parts.next().unwrap_or("").to_string(),
            parts.next().unwrap_or("/").to_string(),
        )
    };

    let mut content_length = 0usize;
    let mut content_type: Option<String> = None;
    let mut origin: Option<String> = None;
    let mut host: Option<String> = None;
    let mut last_event_id: Option<String> = None;
    let mut header_bytes = 0usize;
    loop {
        let mut line = String::new();
        if reader.read_line(&mut line)? == 0 || line == "\r\n" || line == "\n" {
            break;
        }
        header_bytes += line.len();
        if header_bytes > MAX_HEADER_BYTES {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "header too large",
            ));
        }
        let lower = line.to_ascii_lowercase();
        if let Some(v) = lower.strip_prefix("content-length:") {
            content_length = v.trim().parse().unwrap_or(0);
        } else if let Some(v) = lower.strip_prefix("content-type:") {
            content_type = Some(v.trim().to_string());
        } else if let Some(v) = lower.strip_prefix("origin:") {
            origin = Some(v.trim().to_string());
        } else if let Some(v) = lower.strip_prefix("host:") {
            host = Some(v.trim().to_string());
        } else if let Some(v) = lower.strip_prefix("last-event-id:") {
            last_event_id = Some(v.trim().to_string());
        }
    }

    if content_length > MAX_BODY_BYTES {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "body too large",
        ));
    }
    let mut body = String::new();
    if content_length > 0 {
        let mut buf = vec![0u8; content_length];
        use std::io::Read;
        reader.read_exact(&mut buf)?;
        body = String::from_utf8_lossy(&buf).into_owned();
    }

    let (path, query) = match target.split_once('?') {
        Some((p, q)) => (p.to_string(), q.to_string()),
        None => (target, String::new()),
    };

    Ok(Some(Request {
        method,
        path,
        query,
        body,
        content_type,
        origin,
        host,
        last_event_id,
    }))
}

/// CORS 预检：UI 与服务同源，不需要跨源放行；外源一律拒绝。
fn respond_cors_preflight(stream: &mut TcpStream) -> std::io::Result<()> {
    stream.write_all(
        b"HTTP/1.1 204 No Content\r\n\
          Access-Control-Allow-Methods: GET, POST, OPTIONS\r\n\
          Access-Control-Allow-Headers: Content-Type\r\n\
          Access-Control-Max-Age: 600\r\n\
          Content-Length: 0\r\n\
          Connection: close\r\n\r\n",
    )?;
    stream.flush()
}

/// 写端点的公共守卫：来源、Host、内容类型与写权限。
///
/// 会驱动真实 Agent 执行命令的端点（控制操作、新建运行）都必须先过这一关。
/// 返回 `Ok(false)` 表示已经回复了拒绝响应。
fn guard_write(
    stream: &mut TcpStream,
    ctx: &ServerCtx,
    request: &Request,
) -> std::io::Result<bool> {
    // 来源校验：写端点会驱动真实 Agent 执行命令，不能接受任意来源。
    // Origin 存在时必须与 Host 一致（浏览器跨站请求会带上外源 Origin）；
    // 同源 curl / 测试客户端不带 Origin，允许。
    if let Some(origin) = &request.origin {
        let expected_host = request_host(request);
        if !origin_is_same(origin, &expected_host) {
            respond_json_status(
                stream,
                403,
                serde_json::json!({ "ok": false, "error": "拒绝跨站写请求" }),
            )?;
            return Ok(false);
        }
    }
    // 回环绑定（默认本地模式）：Host 还必须是回环主机名/地址或与 `--bind` 的主机一致。
    // 只比较 Origin == Host 挡不住 DNS rebinding——恶意页面把自己的域名解析到
    // 127.0.0.1 时两者相同，写端点就对浏览器开放了。
    // 非回环绑定 + `--allow-remote-writes` 时无法用回环规则判断，保持上面的 Origin == Host 校验。
    if ctx.bind_is_loopback && !host_is_loopback_or_bind(&request_host(request), &ctx.bind_host) {
        respond_json_status(
            stream,
            403,
            serde_json::json!({ "ok": false, "error": "写请求的 Host 不是本机地址" }),
        )?;
        return Ok(false);
    }
    // 内容类型必须是 JSON：浏览器"简单请求"（text/plain）不允许触发写操作。
    let is_json = request
        .content_type
        .as_deref()
        .is_some_and(|ct| ct.split(';').next().unwrap_or("").trim() == "application/json");
    if !is_json {
        respond_json_status(
            stream,
            415,
            serde_json::json!({ "ok": false, "error": "写请求要求 Content-Type: application/json" }),
        )?;
        return Ok(false);
    }
    if !ctx.writes_allowed() {
        respond_json_status(
            stream,
            403,
            serde_json::json!({
                "ok": false,
                "error": "写操作已禁用：服务监听在非回环地址，需显式加 --allow-remote-writes"
            }),
        )?;
        return Ok(false);
    }
    Ok(true)
}

/// 处理 POST /runs/{id}/{action}。
fn write_action(
    stream: &mut TcpStream,
    ctx: &ServerCtx,
    request: &Request,
    path: &str,
) -> std::io::Result<()> {
    if !guard_write(stream, ctx, request)? {
        return Ok(());
    }

    let rest = path.trim_start_matches("/runs/");
    let Some((raw_id, action)) = rest.rsplit_once('/') else {
        return respond(stream, 404, "text/plain", "unknown action");
    };
    let run_id: RunId = match raw_id.parse() {
        Ok(id) => id,
        Err(_) => return respond(stream, 400, "text/plain", "invalid run id"),
    };

    let body: serde_json::Value = if request.body.trim().is_empty() {
        serde_json::json!({})
    } else {
        match serde_json::from_str(&request.body) {
            Ok(v) => v,
            Err(_) => return respond(stream, 400, "text/plain", "invalid json body"),
        }
    };

    let store = match open(&ctx.db_path) {
        Ok(s) => s,
        Err(e) => return respond(stream, 500, "text/plain", &e.to_string()),
    };
    let mut store = store;

    // 控制面：直接操作 Store，不构造 Engine。
    //
    // 这是 M3 的关键——`Engine` 需要 workspace / 执行上下文，
    // 而 pause/cancel/approve 是用户在 UI 触发控制操作，不该依赖执行面。
    // 之前的做法会因"任务正在跑"而拿不到执行权，导致控制操作全部失败。
    let mailbox_response = if action == "mailbox" {
        let task_id = body
            .get("task_id")
            .and_then(|value| value.as_str())
            .and_then(|value| value.parse().ok());
        let text = body.get("text").and_then(|value| value.as_str());
        let (Some(task_id), Some(text)) = (task_id, text) else {
            return respond(stream, 400, "text/plain", "task_id and text required");
        };
        match crate::control::send_mailbox(&mut store, run_id, task_id, text, &ctx.mailbox) {
            Ok(delivery) => Some(serde_json::json!({
                "delivered": delivery.delivered,
                "queued": delivery.queued,
            })),
            Err(error) => {
                return respond_control_error(stream, error);
            }
        }
    } else {
        None
    };
    if action == "mailbox" {
        let delivery = mailbox_response.expect("mailbox response computed above");
        return respond_json_status(stream, 200, delivery);
    }

    let result: Result<crate::store::ControlCommand, crate::control::ControlError> = match action {
        "approve" => {
            let Some(task) = body
                .get("task_id")
                .and_then(|v| v.as_str())
                .and_then(|v| v.parse().ok())
            else {
                return respond(stream, 400, "text/plain", "task_id required");
            };
            let by = body
                .get("approved_by")
                .and_then(|v| v.as_str())
                .unwrap_or("ui");
            let reason = body.get("reason").and_then(|v| v.as_str());
            crate::control::approve(&mut store, run_id, task, by, reason)
        }
        "accept" => crate::control::accept(&mut store, run_id),
        "approve_reproduction" => {
            let Some(command) = body.get("command").and_then(|value| value.as_str()) else {
                return respond(stream, 400, "text/plain", "command required");
            };
            if command.trim().is_empty() {
                return respond(stream, 400, "text/plain", "command required");
            }
            let by = body
                .get("approved_by")
                .and_then(|value| value.as_str())
                .unwrap_or("ui");
            crate::control::approve_reproduction_command(&mut store, run_id, command, by)
        }
        "cancel" => {
            let reason = body
                .get("reason")
                .and_then(|v| v.as_str())
                .unwrap_or("用户在 UI 取消");
            crate::control::cancel(&mut store, run_id, reason, &ctx.cancels)
        }
        "pause" => crate::control::pause(&mut store, run_id),
        "resume" | "wake" => crate::control::wake(&mut store, run_id),
        _ => return respond(stream, 404, "text/plain", "unknown action"),
    };

    match result {
        Ok(command) => {
            // 放行/继续/验收后确保有执行进程接着跑；worker 已在跑时这里不会重复拉起。
            if matches!(
                action,
                "approve" | "accept" | "resume" | "wake" | "approve_reproduction"
            ) {
                let _ = ctx.ensure_driver(run_id);
            }
            // 回传操作后的真实状态，便于调用方确认写操作生效。
            respond_json_status(
                stream,
                200,
                serde_json::json!({
                    "ok": true,
                    "command": {
                        "id": command.id,
                        "kind": command.kind,
                        "state": command.state.as_str(),
                    },
                    "state": store.run_state(run_id).ok().flatten(),
                }),
            )
        }
        Err(crate::control::ControlError::NotFound(msg)) => respond_json_status(
            stream,
            404,
            serde_json::json!({ "ok": false, "error": msg }),
        ),
        Err(crate::control::ControlError::NotAllowed(msg)) => respond_json_status(
            stream,
            409,
            serde_json::json!({ "ok": false, "error": msg }),
        ),
        Err(e) => respond_json_status(
            stream,
            500,
            serde_json::json!({ "ok": false, "error": e.to_string() }),
        ),
    }
}

/// 从请求行里取 Host（请求对象未保存 Host 时，回退到 bind 地址的主机名）。
fn request_host(request: &Request) -> String {
    request.host.clone().unwrap_or_default()
}

/// GET 读端点的 Host/Origin 校验（D10），复用 write_action 的同一套规则：
/// Origin 存在时必须与 Host 一致；回环绑定时 Host 必须是回环或 bind 主机。
fn validate_get_origin(request: &Request, ctx: &ServerCtx) -> bool {
    if let Some(origin) = &request.origin {
        let expected_host = request_host(request);
        if !origin_is_same(origin, &expected_host) {
            return false;
        }
    }
    !(ctx.bind_is_loopback && !host_is_loopback_or_bind(&request_host(request), &ctx.bind_host))
}

fn origin_is_same(origin: &str, host: &str) -> bool {
    if host.is_empty() {
        return false;
    }
    origin
        .trim_start_matches("http://")
        .trim_start_matches("https://")
        == host
}

/// 去掉端口后的 Host 是否是回环主机名/地址，或与 `--bind` 的主机一致。
fn host_is_loopback_or_bind(host: &str, bind_host: &str) -> bool {
    let bare = strip_port(host);
    if bare == strip_port(bind_host) {
        return true;
    }
    if bare == "localhost" || bare == "::1" {
        return true;
    }
    bare.parse::<std::net::IpAddr>()
        .is_ok_and(|ip| ip.is_loopback())
}

/// 去掉 Host / bind 地址的端口；IPv6 字面量 `[::1]:7777` → `::1`。
fn strip_port(host: &str) -> &str {
    if let Some(rest) = host.strip_prefix('[') {
        return rest.split_once(']').map_or(rest, |(h, _)| h);
    }
    host.rsplit_once(':').map_or(host, |(h, _)| h)
}

fn respond_control_error(
    stream: &mut TcpStream,
    error: crate::control::ControlError,
) -> std::io::Result<()> {
    match error {
        crate::control::ControlError::NotFound(message) => respond_json_status(
            stream,
            404,
            serde_json::json!({ "ok": false, "error": message }),
        ),
        crate::control::ControlError::NotAllowed(message) => respond_json_status(
            stream,
            409,
            serde_json::json!({ "ok": false, "error": message }),
        ),
        other => respond_json_status(
            stream,
            500,
            serde_json::json!({ "ok": false, "error": other.to_string() }),
        ),
    }
}

/// 超过阈值的内联内容替换为占位，避免事件流被大 payload 拖慢。
const DETAIL_LIMIT: usize = 4096;

/// 产物/diff 阅读端点：只收不透明 artifact_id，服务端按 per-row root + D1 读一次校验。
/// 绝不接受客户端传路径（D10）。
fn artifact_read(
    stream: &mut TcpStream,
    db: &PathBuf,
    raw_run_id: &str,
    raw_artifact_id: &str,
) -> std::io::Result<()> {
    let run_id: RunId = match raw_run_id.parse() {
        Ok(id) => id,
        Err(_) => return respond(stream, 400, "text/plain", "invalid run id"),
    };
    let artifact_id: crate::domain::ArtifactId = match raw_artifact_id.parse() {
        Ok(id) => id,
        Err(_) => return respond(stream, 400, "text/plain", "invalid artifact id"),
    };
    let store = match open(db) {
        Ok(s) => s,
        Err(e) => return respond(stream, 500, "text/plain", &e.to_string()),
    };
    let (record, bytes) = match store.read_artifact(artifact_id) {
        Ok(v) => v,
        Err(e) => return respond(stream, 404, "text/plain", &e.to_string()),
    };
    // 验证 artifact 确实属于声明的 run（防止跨 Run 泄露）
    if record.run_id != run_id {
        return respond(stream, 404, "text/plain", "artifact not found");
    }
    let mime = match record.kind.as_str() {
        "git_diff" => "text/plain; charset=utf-8",
        _ => "text/plain; charset=utf-8",
    };
    respond(stream, 200, mime, &String::from_utf8_lossy(&bytes))
}

fn slim(detail: &serde_json::Value) -> serde_json::Value {
    let text = detail.to_string();
    if text.len() <= DETAIL_LIMIT {
        return detail.clone();
    }
    serde_json::json!({
        "truncated": true,
        "size": text.len(),
        "preview": text.chars().take(512).collect::<String>(),
    })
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
                "objective": store.run_objective(id).ok().flatten(),
            })
        })
        .collect();
    respond_json(stream, serde_json::json!({ "runs": items }))
}

/// GET /config：页面「新建运行」表单需要的默认值与本机能力。
fn server_config(stream: &mut TcpStream, ctx: &ServerCtx) -> std::io::Result<()> {
    let cwd = std::env::current_dir()
        .map(|path| path.display().to_string())
        .unwrap_or_default();
    respond_json(
        stream,
        serde_json::json!({
            "cwd": cwd,
            "templates": ["investigation", "bug-fix", "feature"],
            "providers": {
                "demo": true,
                "codex": provider_on_path("codex"),
                "claude": provider_on_path("claude"),
            },
            "driver": ctx.driver.is_some(),
        }),
    )
}

/// POST /runs：页面上的「新建运行」。
///
/// 建 Run 与批准计划是同一个动作（等价 CLI `run <template> "..." --yes`）：
/// 用户点「创建并开始」即认可模板生成的计划。随后由本服务拉起 `serve --worker`
/// 驱动该 Run，页面只负责放行 / 验收等控制操作。
fn create_run(stream: &mut TcpStream, ctx: &ServerCtx, request: &Request) -> std::io::Result<()> {
    if !guard_write(stream, ctx, request)? {
        return Ok(());
    }
    let body: serde_json::Value = if request.body.trim().is_empty() {
        serde_json::json!({})
    } else {
        match serde_json::from_str(&request.body) {
            Ok(v) => v,
            Err(_) => return respond(stream, 400, "text/plain", "invalid json body"),
        }
    };

    let objective = body
        .get("objective")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .trim()
        .to_string();
    if objective.is_empty() {
        return respond_json_status(
            stream,
            400,
            serde_json::json!({ "ok": false, "error": "目标不能为空" }),
        );
    }
    if objective.chars().count() > 2000 {
        return respond_json_status(
            stream,
            400,
            serde_json::json!({ "ok": false, "error": "目标过长（上限 2000 字）" }),
        );
    }
    let template = body
        .get("template")
        .and_then(|v| v.as_str())
        .unwrap_or("investigation")
        .trim()
        .to_string();
    if !matches!(
        template.as_str(),
        "investigation" | "bug-fix" | "bugfix" | "feature"
    ) {
        return respond_json_status(
            stream,
            400,
            serde_json::json!({ "ok": false, "error": format!("未知模板: {template}") }),
        );
    }
    let provider = body
        .get("runtime")
        .and_then(|v| v.as_str())
        .unwrap_or("demo")
        .trim();
    let provider = match provider {
        "" | "demo" => "demo",
        "codex" => "codex",
        "claude" => "claude",
        other => {
            return respond_json_status(
                stream,
                400,
                serde_json::json!({ "ok": false, "error": format!("未知执行器: {other}") }),
            )
        }
    };
    if provider != "demo" && !provider_on_path(provider) {
        return respond_json_status(
            stream,
            409,
            serde_json::json!({
                "ok": false,
                "error": format!("未找到 {provider} CLI；先安装并登录，或改用演示执行器"),
            }),
        );
    }

    let cwd = body
        .get("cwd")
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(PathBuf::from)
        .or_else(|| std::env::current_dir().ok())
        .unwrap_or_else(|| PathBuf::from("."));
    let workspace = match cwd.canonicalize() {
        Ok(path) if path.is_dir() => path,
        Ok(path) => {
            return respond_json_status(
                stream,
                400,
                serde_json::json!({
                    "ok": false,
                    "error": format!("工作目录不是目录: {}", path.display()),
                }),
            )
        }
        Err(e) => {
            return respond_json_status(
                stream,
                400,
                serde_json::json!({
                    "ok": false,
                    "error": format!("工作目录不存在: {}（{e}）", cwd.display()),
                }),
            )
        }
    };

    let built = match crate::provision::build_plan(&template, &objective, &workspace) {
        Ok(built) => built,
        Err(e) => {
            return respond_json_status(stream, 400, serde_json::json!({ "ok": false, "error": e }))
        }
    };
    let hits = crate::risk::scan_plan(&built.plan);
    if !hits.is_empty() {
        let details: Vec<String> = hits
            .iter()
            .map(|hit| format!("{}: {}", hit.rule, hit.detail))
            .collect();
        return respond_json_status(
            stream,
            400,
            serde_json::json!({
                "ok": false,
                "error": format!(
                    "计划命中危险命令规则，页面不能直接放行；请用 CLI 确认后执行：{}",
                    details.join("；")
                ),
            }),
        );
    }

    let mut store = match open(&ctx.db_path) {
        Ok(s) => s,
        Err(e) => return respond(stream, 500, "text/plain", &e.to_string()),
    };
    let run = match crate::provision::create_run(
        &mut store,
        &built.plan,
        &workspace,
        provider,
        built.checks,
    ) {
        Ok(run) => run,
        Err(e) => {
            return respond_json_status(
                stream,
                500,
                serde_json::json!({ "ok": false, "error": format!("创建 run 失败: {e}") }),
            )
        }
    };
    // 页面上的「创建并开始」即批准计划；失败时 Run 留在 Draft，不会被驱动。
    if let Err(e) =
        crate::engine::Engine::new(&mut store, run).and_then(|mut engine| engine.approve_plan())
    {
        return respond_json_status(
            stream,
            500,
            serde_json::json!({ "ok": false, "error": format!("批准计划失败: {e}") }),
        );
    }
    drop(store);

    let mut warning = None;
    let driver = match ctx.ensure_driver(run) {
        Ok(true) => "started",
        Ok(false) => "disabled",
        Err(e) => {
            warning = Some(format!("执行进程未启动：{e}"));
            "failed"
        }
    };
    respond_json_status(
        stream,
        201,
        serde_json::json!({
            "ok": true,
            "run_id": run.to_string(),
            "driver": driver,
            "warning": warning,
        }),
    )
}

/// `PATH` 上是否存在可执行的 provider CLI。
fn provider_on_path(name: &str) -> bool {
    use std::os::unix::fs::PermissionsExt;
    let Some(path) = std::env::var_os("PATH") else {
        return false;
    };
    std::env::split_paths(&path).any(|dir| {
        let candidate = dir.join(name);
        std::fs::metadata(&candidate)
            .map(|meta| meta.is_file() && meta.permissions().mode() & 0o111 != 0)
            .unwrap_or(false)
    })
}

impl ServerCtx {
    /// 确保该 Run 有一个执行进程。返回是否「现在有进程在跑」：
    /// `Ok(false)` 表示没有配置 driver（只建 Run 不执行）。
    ///
    /// 同一 Run 已有进程时不重复拉起；进程已退出且 Run 未终态时重开。
    /// 别的进程（例如用户自己起的 worker）持有未过期租约时也不抢。
    fn ensure_driver(&self, run_id: RunId) -> Result<bool, String> {
        let Some(exe) = self.driver.as_ref() else {
            return Ok(false);
        };
        let mut drivers = self
            .drivers
            .lock()
            .map_err(|_| "执行进程表锁已损坏".to_string())?;
        if let Some(child) = drivers.get_mut(&run_id) {
            match child.try_wait() {
                Ok(None) => return Ok(true),
                _ => {
                    drivers.remove(&run_id);
                }
            }
        }

        let store = open(&self.db_path).map_err(|e| e.to_string())?;
        if let Some(state) = store.run_state(run_id).map_err(|e| e.to_string())? {
            if state.is_terminal() {
                return Ok(false);
            }
        }
        if let Some(lease) = store.lease(run_id).map_err(|e| e.to_string())? {
            if lease.expires_at_millis > crate::engine::now_millis() {
                // 已有存活 owner（可能是重启前拉起的 worker），不重复拉起。
                return Ok(true);
            }
        }

        let log_path = driver_log_path(&self.db_path, run_id);
        let log = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&log_path)
            .map_err(|e| format!("打开执行日志 {} 失败: {e}", log_path.display()))?;
        let log_err = log
            .try_clone()
            .map_err(|e| format!("复制执行日志句柄失败: {e}"))?;
        let child = Command::new(exe)
            .arg("serve")
            .arg("--worker")
            .arg("--db")
            .arg(&self.db_path)
            .arg("--run")
            .arg(run_id.to_string())
            .arg("--name")
            .arg("a7gent-web")
            .stdin(Stdio::null())
            .stdout(Stdio::from(log))
            .stderr(Stdio::from(log_err))
            // 独立进程组：服务停止或终端关闭时不连带杀掉正在推进的 Run。
            .process_group(0)
            .spawn()
            .map_err(|e| format!("拉起执行进程失败: {e}"))?;
        drivers.insert(run_id, child);
        Ok(true)
    }
}

fn driver_log_path(db: &Path, run_id: RunId) -> PathBuf {
    let dir = db.parent().filter(|path| !path.as_os_str().is_empty());
    let file = format!("driver-{run_id}.log");
    match dir {
        Some(dir) => dir.join(file),
        None => PathBuf::from(file),
    }
}

fn devices(stream: &mut TcpStream, db: &PathBuf) -> std::io::Result<()> {
    let store = match open(db) {
        Ok(s) => s,
        Err(e) => return respond(stream, 500, "text/plain", &e.to_string()),
    };
    match crate::fleet::list_devices(&store) {
        Ok(devices) => respond_json(stream, serde_json::json!({ "devices": devices })),
        Err(e) => respond(stream, 500, "text/plain", &e.to_string()),
    }
}

fn run_device(stream: &mut TcpStream, db: &PathBuf, raw_id: &str) -> std::io::Result<()> {
    let run_id: RunId = match raw_id.parse() {
        Ok(id) => id,
        Err(_) => return respond(stream, 400, "text/plain", "invalid run id"),
    };
    let store = match open(db) {
        Ok(s) => s,
        Err(e) => return respond(stream, 500, "text/plain", &e.to_string()),
    };
    match crate::fleet::device_of_run(&store, run_id) {
        Ok(device) => respond_json(stream, serde_json::json!({ "device": device })),
        Err(e) => respond(stream, 500, "text/plain", &e.to_string()),
    }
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

    // 控制命令三态（D10）：最近的控制命令供 UI 显示。
    let control_commands: Vec<serde_json::Value> = store
        .control_commands_for_run(run_id, crate::store::ControlCommandState::Accepted)
        .unwrap_or_default()
        .into_iter()
        .chain(
            store
                .control_commands_for_run(run_id, crate::store::ControlCommandState::Applied)
                .unwrap_or_default(),
        )
        .chain(
            store
                .control_commands_for_run(run_id, crate::store::ControlCommandState::Rejected)
                .unwrap_or_default(),
        )
        .map(|cmd| {
            serde_json::json!({
                "id": cmd.id,
                "kind": cmd.kind,
                "target_task": cmd.target_task.map(|t| t.to_string()),
                "target_generation": cmd.target_generation,
                "target_attempt": cmd.target_attempt,
                "state": cmd.state.as_str(),
                "reject_reason": cmd.reject_reason,
                "created_at": cmd.created_at,
                "applied_at": cmd.applied_at,
            })
        })
        .collect();

    // owner 在线状态（D10）：从 fleet 设备绑定取 last_seen_at。
    let owner_online = match crate::fleet::device_of_run(&store, run_id) {
        Ok(Some(device)) => serde_json::json!({
            "device_id": device.id,
            "name": device.name,
            "last_seen_at": device.last_seen_at,
        }),
        _ => serde_json::json!(null),
    };

    // 首屏补空白：最近 50 条事件（活动 + 状态机迁移都带上）。
    // 只给活动会让演示执行器 / 纯状态迁移的 Run 时间线永远空白——用户看到的
    // 是「还没有活动记录」，但 Run 实际上已经跑完了。
    let recent: Vec<serde_json::Value> = events
        .iter()
        .rev()
        .take(50)
        .collect::<Vec<_>>()
        .into_iter()
        .rev()
        .map(|e| {
            // task.activity 的 detail 在 payload.detail；其余事件的 payload
            // 本身就是 from/to/reason 这类结构化细节。
            let detail = if e.kind == "task.activity" {
                e.payload.get("detail").cloned()
            } else {
                Some(e.payload.clone())
            };
            serde_json::json!({
                "sequence": e.sequence,
                "task_id": e.task_id.map(|t| t.to_string()),
                "ts_millis": e.ts_millis,
                "kind": e.kind,
                "activity": e.payload.get("activity"),
                "summary": e.payload.get("summary"),
                "detail": slim(&detail.unwrap_or(serde_json::Value::Null)),
            })
        })
        .collect();

    respond_json(
        stream,
        serde_json::json!({
            "run_id": run_id.to_string(),
            "objective": plan.objective,
            "workflow": plan.workflow,
            "workflow_version": plan.workflow_version,
            "state": store.run_state(run_id).ok().flatten(),
            "tasks": tasks,
            "recent_events": recent,
            "last_sequence": last_seq,
            "owner_online": owner_online,
            "control_commands": control_commands,
        }),
    )
}

/// 事件分页（M15' D2）：`GET /runs/{id}/events/page?after=&limit=`。
/// 返回 `{"events": [...], "next_after": N}`；游标推进到 `next_after` 即可续页。
/// 低于保留水位时返回 410 + 归档文件引用（与 SSE 同口径）。
fn events_page(
    stream: &mut TcpStream,
    db: &PathBuf,
    raw_id: &str,
    after: u64,
    limit: usize,
) -> std::io::Result<()> {
    let run_id: RunId = match raw_id.parse() {
        Ok(id) => id,
        Err(_) => return respond(stream, 400, "text/plain", "invalid run id"),
    };
    let store = match open(db) {
        Ok(s) => s,
        Err(e) => return respond(stream, 500, "text/plain", &e.to_string()),
    };
    if below_watermark(stream, &store, run_id, after)? {
        return Ok(());
    }
    let events = match store.events_page(run_id, after, limit) {
        Ok(events) => events,
        Err(e) => return respond(stream, 500, "text/plain", &e.to_string()),
    };
    let next_after = events.last().map(|e| e.sequence).unwrap_or(after);
    let events: Vec<serde_json::Value> = events.iter().map(event_json).collect();
    respond_json(
        stream,
        serde_json::json!({ "events": events, "next_after": next_after }),
    )
}

/// 请求游标低于保留水位（所需历史已归档）时写好 410 响应并返回 true。
/// 返回 false 表示游标仍在保留范围内。
fn below_watermark(
    stream: &mut TcpStream,
    store: &Store,
    run_id: RunId,
    after: u64,
) -> std::io::Result<bool> {
    let floor = store.event_floor(run_id).unwrap_or(0);
    // floor = 1 表示一条都没删过；after + 1 < floor 才说明 after 与 floor 之间有空档。
    // saturating：after 来自查询参数，取 u64::MAX 时 +1 不能回绕（debug 会 panic）。
    if floor > 1 && after.saturating_add(1) < floor {
        let archive = store
            .event_archive_path(run_id)
            .ok()
            .flatten()
            .map(|p| p.display().to_string());
        respond_json_status(
            stream,
            410,
            serde_json::json!({
                "ok": false,
                "error": "请求的历史事件已超出保留水位并归档",
                "watermark": floor,
                "archive": archive,
            }),
        )?;
        return Ok(true);
    }
    Ok(false)
}

/// SSE 与分页共用的单条事件 JSON（detail 过大时瘦身）。
fn event_json(event: &crate::store::EventEnvelope) -> serde_json::Value {
    // detail 过大时瘦身：完整内容可按 sequence 单取，避免单条 SSE 几十 KB。
    let mut payload = event.payload.clone();
    if let Some(obj) = payload.as_object_mut() {
        if let Some(detail) = obj.get("detail").cloned() {
            obj.insert("detail".into(), slim(&detail));
        }
    }
    serde_json::json!({
        "sequence": event.sequence,
        "kind": event.kind,
        "task_id": event.task_id.map(|t| t.to_string()),
        "actor": event.actor,
        "payload": payload,
        "ts_millis": event.ts_millis,
    })
}

fn stream_events(
    stream: &mut TcpStream,
    db: &PathBuf,
    raw_id: &str,
    after: Option<u64>,
) -> std::io::Result<()> {
    let run_id: RunId = match raw_id.parse() {
        Ok(id) => id,
        Err(_) => return respond(stream, 400, "text/plain", "invalid run id"),
    };
    let store = match open(db) {
        Ok(s) => s,
        Err(e) => return respond(stream, 500, "text/plain", &e.to_string()),
    };
    let mut after = match after {
        Some(after) => {
            if below_watermark(stream, &store, run_id, after)? {
                return Ok(());
            }
            after
        }
        // live：无 Last-Event-ID 也无 after，从当前尾部起播，不回放历史。
        None => store.last_event_sequence(run_id).unwrap_or(0),
    };

    stream.write_all(
        b"HTTP/1.1 200 OK\r\n\
          Content-Type: text/event-stream\r\n\
          Cache-Control: no-cache\r\n\
          Connection: keep-alive\r\n\r\n",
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
            let payload = event_json(&event);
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

fn respond_json_status(
    stream: &mut TcpStream,
    status: u16,
    body: serde_json::Value,
) -> std::io::Result<()> {
    respond(
        stream,
        status,
        "application/json",
        &serde_json::to_string(&body).unwrap_or_else(|_| "{}".to_string()),
    )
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
        204 => "No Content",
        403 => "Forbidden",
        405 => "Method Not Allowed",
        409 => "Conflict",
        410 => "Gone",
        _ => "Internal Server Error",
    };
    write!(
        stream,
        "HTTP/1.1 {status} {reason}\r\n\
         Content-Type: {content_type}\r\n\
         Content-Length: {}\r\n\
         Connection: close\r\n\r\n{body}",
        body.len()
    )?;
    stream.flush()
}

#[cfg(test)]
mod slim_tests {
    use super::*;

    /// U7：小 detail 原样保留，大 detail 被替换为占位。
    #[test]
    fn small_detail_passes_through() {
        let small = serde_json::json!({ "command": "ls" });
        assert_eq!(slim(&small), small);
    }

    #[test]
    fn large_detail_is_truncated_with_size() {
        let big = serde_json::json!({ "output": "x".repeat(10_000) });
        let s = slim(&big);
        assert_eq!(s["truncated"], true);
        assert!(s["size"].as_u64().unwrap() > DETAIL_LIMIT as u64);
        assert!(
            s["preview"].as_str().unwrap().chars().count() <= 512,
            "预览应被限制长度"
        );
        assert!(
            s.to_string().len() < DETAIL_LIMIT,
            "瘦身后必须显著变小: {}",
            s.to_string().len()
        );
    }
}
