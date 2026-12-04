//! 引擎侧的命令运行器。
//!
//! 模板通过 `CheckSpec` 声明"要跑什么"，由本模块**在宿主上真实执行**并落证。
//! Agent 不再承担验证职责——它只报告自己做了什么。
//!
//! 这是 P0-2 的核心：`EngineOnly` 门禁只认这里产出的 `CheckResult`。

use crate::domain::{CheckPhase, CheckResult, CheckSource};
use crate::plan::CheckSpec;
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
    let started = Instant::now();
    let mut cmd = Command::new("/bin/sh");
    cmd.arg("-c")
        .arg(&spec.command)
        .current_dir(cwd)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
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
                    phase: CheckPhase::After,
                    passed: false,
                    exit_code: None,
                    output_ref: Some(format!("spawn failed: {e}")),
                    attempt,
                    source: CheckSource::Engine,
                },
                output: format!("无法启动命令: {e}"),
            };
        }
    };

    // 简单超时：轮询等待，超时则 kill。
    let timeout = Duration::from_secs(spec.timeout_secs.max(1));
    let mut timed_out = false;
    loop {
        match child.try_wait() {
            Ok(Some(_)) => break,
            Ok(None) => {
                if started.elapsed() >= timeout {
                    // 杀整个进程组，避免孙进程存活导致读取阻塞。
                    let pid = child.id() as i32;
                    unsafe {
                        libc_kill(-pid, 9);
                    }
                    let _ = child.kill();
                    timed_out = true;
                    let _ = child.wait();
                    break;
                }
                std::thread::sleep(Duration::from_millis(50));
            }
            Err(_) => break,
        }
    }

    let out = child.wait_with_output().ok();
    let exit_code = out.as_ref().and_then(|o| o.status.code());
    let mut combined = String::new();
    if let Some(o) = &out {
        combined.push_str(&String::from_utf8_lossy(&o.stdout));
        combined.push_str(&String::from_utf8_lossy(&o.stderr));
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
            phase: CheckPhase::After,
            passed,
            exit_code,
            output_ref: Some(format!(
                "check:{}/{}",
                spec.check_id,
                started.elapsed().as_millis()
            )),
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
    let spec = CheckSpec {
        check_id: "script".into(),
        command: body.to_string(),
        timeout_secs,
    };
    let run = run_check(&spec, cwd, 0);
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
    fn runs_in_given_cwd() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("marker.txt"), "x").unwrap();
        let run = run_check(&spec("test -f marker.txt"), dir.path(), 1);
        assert!(run.result.passed, "应在指定 cwd 内执行");
    }
}
