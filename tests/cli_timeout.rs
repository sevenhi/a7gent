//! CLI 的 `--task-timeout`：模板任务的超时必须可配置，超时失败原因必须写明时限。

use std::os::unix::fs::PermissionsExt;
use std::path::Path;

/// 写一个只会 sleep 的假 codex CLI，并通过 PATH 让 `codex` 解析到它。
/// `--version` 必须立即成功：CLI 启动前的 provider 探测（M15' D1）会先跑一次。
fn sleepy_codex(bin_dir: &Path) {
    std::fs::create_dir_all(bin_dir).unwrap();
    let fake = bin_dir.join("codex");
    std::fs::write(
        &fake,
        "#!/bin/sh\nif [ \"$1\" = \"--version\" ]; then echo fake-codex; exit 0; fi\ncat >/dev/null\nsleep 60\n",
    )
    .unwrap();
    let mut permissions = std::fs::metadata(&fake).unwrap().permissions();
    permissions.set_mode(0o755);
    std::fs::set_permissions(&fake, permissions).unwrap();
}

fn git_workspace() -> tempfile::TempDir {
    let ws = tempfile::tempdir().unwrap();
    let git = |args: &[&str]| {
        std::process::Command::new("git")
            .args(args)
            .current_dir(ws.path())
            .output()
            .expect("git");
    };
    git(&["init", "-q"]);
    git(&["config", "user.email", "a7@test"]);
    git(&["config", "user.name", "a7"]);
    std::fs::write(ws.path().join("README"), "probe\n").unwrap();
    git(&["add", "."]);
    git(&["commit", "-qm", "init"]);
    ws
}

/// S0.5-C：`--task-timeout 1` 让卡住的 Agent 约 1 秒返回，失败原因写明"时限"。
#[test]
fn cli_task_timeout_bounds_hung_agent_and_labels_failure() {
    let bin_dir = tempfile::tempdir().unwrap();
    sleepy_codex(bin_dir.path());
    let ws = git_workspace();

    let old_path = std::env::var_os("PATH").unwrap_or_default();
    let mut paths = vec![bin_dir.path().to_path_buf()];
    paths.extend(std::env::split_paths(&old_path));
    // SAFETY: 测试进程内设置 PATH；本文件的其他测试不依赖 PATH 的具体值。
    unsafe { std::env::set_var("PATH", std::env::join_paths(paths).unwrap()) };
    let started = std::time::Instant::now();
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_a7gent"))
        .args([
            "run",
            "investigation",
            "验证 CLI 超时",
            "--real",
            "--yes",
            "--task-timeout",
            "1",
            "--cwd",
        ])
        .arg(ws.path())
        .output()
        .expect("CLI 应能启动");
    let elapsed = started.elapsed();
    unsafe { std::env::set_var("PATH", old_path) };

    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        elapsed < std::time::Duration::from_secs(15),
        "--task-timeout 1 应约 1 秒返回，实际 {elapsed:?}\n{stdout}"
    );
    assert!(
        stdout.contains("时限"),
        "超时失败原因应写明时限，实际输出:\n{stdout}"
    );
    assert!(
        stdout.contains("结果: Failed"),
        "超时任务应导致 Run 失败，实际输出:\n{stdout}"
    );
}

/// S0.5-C：不传 `--task-timeout` 时模板任务的默认时限是 1800 秒。
#[test]
fn template_task_timeout_defaults_to_1800() {
    for template in ["investigation", "bug-fix", "feature"] {
        let plan = a7gent::workflow::by_name(template, "o").expect("template");
        assert!(
            plan.tasks.iter().all(|t| t.timeout_secs == 1800),
            "{template} 的任务默认 timeout_secs 应为 1800，实际 {:?}",
            plan.tasks
                .iter()
                .map(|t| t.timeout_secs)
                .collect::<Vec<_>>()
        );
    }
}

fn assert_invalid_timeout(arg: Option<&str>) {
    let mut command = std::process::Command::new(env!("CARGO_BIN_EXE_a7gent"));
    command.args(["run", "investigation", "验证超时参数"]);
    command.arg("--task-timeout");
    if let Some(arg) = arg {
        command.arg(arg);
    }
    let output = command.output().expect("CLI 应能启动");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        !output.status.success(),
        "非法 task-timeout 应让 CLI 失败，实际 {output:?}"
    );
    assert!(
        stderr.contains("task-timeout"),
        "错误信息应写明 task-timeout，实际:\n{stderr}"
    );
}

#[test]
fn missing_task_timeout_argument_is_rejected() {
    assert_invalid_timeout(None);
}

#[test]
fn non_numeric_task_timeout_is_rejected() {
    assert_invalid_timeout(Some("30m"));
}

#[test]
fn zero_task_timeout_is_rejected() {
    assert_invalid_timeout(Some("0"));
}
