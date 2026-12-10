//! 引擎侧的命令运行器。
//!
//! 模板通过 `CheckSpec` 声明"要跑什么"，由本模块**在宿主上真实执行**并落证。
//! Agent 不再承担验证职责——它只报告自己做了什么。
//!
//! 这是 P0-2 的核心：`EngineOnly` 门禁只认这里产出的 `CheckResult`。

use crate::domain::{CheckPhase, CheckResult, CheckSource};
use crate::plan::CheckSpec;
use std::io::Read;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

/// 输出保留上限，防止单个检查把事件流撑爆。
const MAX_OUTPUT_BYTES: usize = 64 * 1024;

#[derive(Debug, Clone)]
pub struct CheckRun {
    pub spec: CheckSpec,
    pub result: CheckResult,
    /// 截断后的输出（供 UI 与分析）。
    pub output: String,
}

/// 按规范执行一个检查。
///
/// - 在 `cwd` 内执行；
/// - 超时后杀死进程；
/// - 输出截断到 `MAX_OUTPUT_BYTES`；
/// - 结果标记 `source: Engine`、`attempt` 由调用方赋值。
pub fn run_check(spec: &CheckSpec, cwd: &Path, attempt: u32) -> CheckRun {
    run_check_cancellable(spec, cwd, attempt, None)
}

pub fn run_check_cancellable(
    spec: &CheckSpec,
    cwd: &Path,
    attempt: u32,
    cancel: Option<&crate::executor::CancelToken>,
) -> CheckRun {
    let started = Instant::now();
    let mut cmd = Command::new("/bin/sh");
    cmd.arg("-c")
        .arg(&spec.command)
        .current_dir(cwd)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    // 项目检查配置派生命令的环境约束（D9）：`Some` 时不再继承宿主全量环境，
    // 而是「最小必需环境（PATH/HOME）∪ 白名单」。白名单条目形如 `KEY=VALUE`。
    if let Some(whitelist) = &spec.env_whitelist {
        cmd.env_clear();
        for key in ["PATH", "HOME"] {
            if let Ok(value) = std::env::var(key) {
                cmd.env(key, value);
            }
        }
        for entry in whitelist {
            if let Some((key, value)) = entry.split_once('=') {
                if !key.trim().is_empty() {
                    cmd.env(key, value);
                }
            }
        }
    }
    // 独立进程组：超时时能连同子进程（如 `sleep`）一起杀掉，
    // 否则只杀 sh，子进程仍占着管道，wait_with_output 会一直阻塞。
    cmd.process_group(0);

    let mut child = match cmd.spawn() {
        Ok(c) => c,
        Err(e) => {
            return CheckRun {
                spec: spec.clone(),
                result: CheckResult {
                    check_id: spec.check_id.clone(),
                    task_id: None,
                    phase: CheckPhase::After,
                    passed: false,
                    exit_code: None,
                    output_ref: Some(format!("spawn failed: {e}")),
                    reproduction_command: None,
                    attempt,
                    source: CheckSource::Engine,
                },
                output: format!("无法启动命令: {e}"),
            };
        }
    };
    let mut stdout = child.stdout.take().expect("piped stdout must be available");
    let stdout_reader = std::thread::spawn(move || {
        let mut bytes = Vec::new();
        let result = stdout.read_to_end(&mut bytes).map(|_| bytes);
        (stdout, result)
    });
    let mut stderr = child.stderr.take().expect("piped stderr must be available");
    let stderr_reader = std::thread::spawn(move || {
        let mut bytes = Vec::new();
        let result = stderr.read_to_end(&mut bytes).map(|_| bytes);
        (stderr, result)
    });

    // 简单超时：轮询等待，超时则 kill。
    let timeout = Duration::from_secs(spec.timeout_secs.max(1));
    let mut timed_out = false;
    // 取消/超时后 kill 仍未确认退出的回收上限；超限后不再无界等待。
    let reap_limit = Duration::from_secs(2);
    let mut unreaped_note: Option<&'static str> = None;
    loop {
        match child.try_wait() {
            Ok(Some(_)) => break,
            Ok(None) => {
                if cancel.is_some_and(crate::executor::CancelToken::is_cancelled) {
                    unsafe {
                        libc_kill(-(child.id() as i32), 9);
                    }
                    let _ = child.kill();
                    if crate::executor::wait_child_bounded(&mut child, reap_limit)
                        .map(|reaped| reaped.is_some())
                        .unwrap_or(false)
                    {
                        break;
                    }
                    unreaped_note = Some("[取消后进程未在 2 秒内退出，输出不可用]");
                    break;
                }
                if started.elapsed() >= timeout {
                    // 杀整个进程组，避免孙进程存活导致读取阻塞。
                    let pid = child.id() as i32;
                    unsafe {
                        libc_kill(-pid, 9);
                    }
                    let _ = child.kill();
                    timed_out = true;
                    if crate::executor::wait_child_bounded(&mut child, reap_limit)
                        .map(|reaped| reaped.is_some())
                        .unwrap_or(false)
                    {
                        break;
                    }
                    unreaped_note = Some("[超时后进程未在 2 秒内退出，输出不可用]");
                    break;
                }
                std::thread::sleep(Duration::from_millis(50));
            }
            Err(_) => break,
        }
    }

    if let Some(note) = unreaped_note {
        // 子进程未被确认回收，读取线程可能永远等不到 EOF：丢弃 JoinHandle，不 join。
        drop(stdout_reader);
        drop(stderr_reader);
        return CheckRun {
            spec: spec.clone(),
            result: CheckResult {
                check_id: spec.check_id.clone(),
                task_id: None,
                phase: CheckPhase::After,
                passed: false,
                exit_code: None,
                output_ref: Some(note.to_string()),
                reproduction_command: None,
                attempt,
                source: CheckSource::Engine,
            },
            output: note.to_string(),
        };
    }

    let (stdout_pipe, stdout) = stdout_reader.join().expect("stdout reader thread panicked");
    let (stderr_pipe, stderr) = stderr_reader.join().expect("stderr reader thread panicked");
    child.stdout = Some(stdout_pipe);
    child.stderr = Some(stderr_pipe);
    let exit_code = child
        .try_wait()
        .ok()
        .flatten()
        .and_then(|status| status.code());
    let mut combined = String::new();
    if let Ok(stdout) = stdout {
        combined.push_str(&String::from_utf8_lossy(&stdout));
    }
    if let Ok(stderr) = stderr {
        combined.push_str(&String::from_utf8_lossy(&stderr));
    }
    if timed_out {
        combined.push_str(&format!(
            "\n[超时：超过 {} 秒，进程已终止]",
            spec.timeout_secs
        ));
    }
    let output = truncate(&combined, MAX_OUTPUT_BYTES);

    let passed = !timed_out && exit_code == Some(0);
    CheckRun {
        spec: spec.clone(),
        result: CheckResult {
            check_id: spec.check_id.clone(),
            task_id: None,
            phase: CheckPhase::After,
            passed,
            exit_code,
            output_ref: Some(format!(
                "check:{}/{}",
                spec.check_id,
                started.elapsed().as_millis()
            )),
            reproduction_command: None,
            attempt,
            source: CheckSource::Engine,
        },
        output,
    }
}

/// 直接绑定 `kill(2)`，避免为一个系统调用引入 `libc` 依赖。
unsafe fn libc_kill(pid: i32, sig: i32) {
    extern "C" {
        fn kill(pid: i32, sig: i32) -> i32;
    }
    let _ = kill(pid, sig);
}

fn truncate(s: &str, max: usize) -> String {
    if s.len() <= max {
        return s.to_string();
    }
    let mut cut = max;
    while cut > 0 && !s.is_char_boundary(cut) {
        cut -= 1;
    }
    format!("{}\n…[输出已截断，原文 {} 字节]", &s[..cut], s.len())
}

/// Script 节点的执行结果。
#[derive(Debug, Clone)]
pub struct ScriptRun {
    pub passed: bool,
    pub exit_code: Option<i32>,
    pub output: String,
    /// 缺失的产出路径（脚本没生成它们）。
    pub missing_outputs: Vec<String>,
}

/// 执行一个 Script 节点：在 workspace 内跑 shell，检查声明的产出是否存在。
///
/// **不是安全沙箱**：以当前用户身份执行。调用方必须保证脚本内容可信。
pub fn run_script(body: &str, timeout_secs: u64, outputs: &[String], cwd: &Path) -> ScriptRun {
    run_script_cancellable(body, timeout_secs, outputs, cwd, None)
}

pub fn run_script_cancellable(
    body: &str,
    timeout_secs: u64,
    outputs: &[String],
    cwd: &Path,
    cancel: Option<&crate::executor::CancelToken>,
) -> ScriptRun {
    let spec = CheckSpec {
        check_id: "script".into(),
        command: body.to_string(),
        timeout_secs,
        env_whitelist: None,
    };
    let run = run_check_cancellable(&spec, cwd, 0, cancel);
    let mut missing = Vec::new();
    for o in outputs {
        let p = if Path::new(o).is_absolute() {
            PathBuf::from(o)
        } else {
            cwd.join(o)
        };
        if !p.exists() {
            missing.push(o.clone());
        }
    }
    ScriptRun {
        passed: run.result.passed && missing.is_empty(),
        exit_code: run.result.exit_code,
        output: run.output,
        missing_outputs: missing,
    }
}

/// 找出工作目录：优先 run 的 workspace，否则当前目录。
pub fn resolve_cwd(candidate: Option<PathBuf>) -> PathBuf {
    match candidate {
        Some(p) if p.is_dir() => p,
        _ => std::env::current_dir().unwrap_or_else(|_| PathBuf::from(".")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn spec(command: &str) -> CheckSpec {
        CheckSpec {
            check_id: "t".into(),
            command: command.into(),
            timeout_secs: 10,
            env_whitelist: None,
        }
    }

    #[test]
    fn passing_command_is_engine_sourced() {
        let dir = tempfile::tempdir().unwrap();
        let run = run_check(&spec("exit 0"), dir.path(), 3);
        assert!(run.result.passed);
        assert_eq!(run.result.exit_code, Some(0));
        assert_eq!(run.result.source, CheckSource::Engine);
        assert_eq!(run.result.attempt, 3);
    }

    #[test]
    fn failing_command_is_not_passed() {
        let dir = tempfile::tempdir().unwrap();
        let run = run_check(&spec("exit 7"), dir.path(), 1);
        assert!(!run.result.passed);
        assert_eq!(run.result.exit_code, Some(7));
        assert_eq!(run.result.source, CheckSource::Engine);
    }

    #[test]
    fn output_is_captured() {
        let dir = tempfile::tempdir().unwrap();
        let run = run_check(&spec("echo hello-check"), dir.path(), 1);
        assert!(run.output.contains("hello-check"), "{}", run.output);
    }

    #[test]
    fn timeout_kills_process_and_fails() {
        let dir = tempfile::tempdir().unwrap();
        let mut s = spec("sleep 5");
        s.timeout_secs = 1;
        let started = Instant::now();
        let run = run_check(&s, dir.path(), 1);
        assert!(!run.result.passed);
        assert!(run.output.contains("超时"), "{}", run.output);
        assert!(
            started.elapsed() < Duration::from_secs(3),
            "超时未生效: {:?}",
            started.elapsed()
        );
    }

    #[test]
    fn long_output_is_truncated() {
        let dir = tempfile::tempdir().unwrap();
        let run = run_check(
            &spec("for i in $(seq 1 20000); do echo aaaaaaaaaaaaaaaaaaaa; done"),
            dir.path(),
            1,
        );
        assert!(
            run.output.len() < MAX_OUTPUT_BYTES + 200,
            "输出未截断: {}",
            run.output.len()
        );
        assert!(run.output.contains("已截断"), "应有截断标记");
    }

    #[test]
    fn output_larger_than_pipe_buffer_completes() {
        let dir = tempfile::tempdir().unwrap();
        let mut command = spec("head -c 1200000 /dev/zero; head -c 1200000 /dev/zero >&2");
        command.timeout_secs = 2;
        let started = Instant::now();
        let run = run_check(&command, dir.path(), 1);
        assert!(run.result.passed, "{}", run.output);
        assert_eq!(run.result.exit_code, Some(0));
        assert!(started.elapsed() < Duration::from_secs(2));
        assert!(run.output.contains("已截断"), "{}", run.output);
    }

    #[test]
    fn runs_in_given_cwd() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("marker.txt"), "x").unwrap();
        let run = run_check(&spec("test -f marker.txt"), dir.path(), 1);
        assert!(run.result.passed, "应在指定 cwd 内执行");
    }

    #[test]
    fn env_whitelist_constrains_child_environment() {
        let dir = tempfile::tempdir().unwrap();
        // 父进程故意污染 SECRET；子进程必须看不到它，只能看到白名单 MARKER。
        std::env::set_var("SECRET", "leaked-from-parent");
        let mut s = spec("printf '%s' \"$MARKER|$SECRET\"");
        s.env_whitelist = Some(vec!["MARKER=whitelisted".to_string()]);
        let run = run_check(&s, dir.path(), 1);
        std::env::remove_var("SECRET");
        assert!(run.result.passed, "{}", run.output);
        assert_eq!(run.output.trim(), "whitelisted|");
    }
}
