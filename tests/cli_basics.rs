//! M15' 切片 1：CLI 基本功——未知参数报错、`--version`/`--help`、provider 探测。

use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::process::Command;

fn cli() -> Command {
    Command::new(env!("CARGO_BIN_EXE_a7gent"))
}

/// PATH 里没有任何 provider CLI 的空目录。
fn empty_path() -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(dir.path()).unwrap();
    dir
}

fn git_workspace() -> tempfile::TempDir {
    let ws = tempfile::tempdir().unwrap();
    let git = |args: &[&str]| {
        std::process::Command::new("git")
            .arg("-c")
            .arg("core.excludesfile=")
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

fn make_executable(path: &Path) {
    let mut permissions = std::fs::metadata(path).unwrap().permissions();
    permissions.set_mode(0o755);
    std::fs::set_permissions(path, permissions).unwrap();
}

/// `--version` 与 `/health` 的 version 同源（同一个 CARGO_PKG_VERSION）。
#[test]
fn version_flag_prints_package_version() {
    for flag in ["--version", "-V"] {
        let out = cli().arg(flag).output().unwrap();
        assert_eq!(out.status.code(), Some(0), "--version 应退出 0");
        let stdout = String::from_utf8_lossy(&out.stdout);
        assert_eq!(
            stdout.trim(),
            format!("a7gent {}", env!("CARGO_PKG_VERSION")),
            "--version 输出应与 /health 的 version 同源"
        );
    }
}

/// 各子命令同样接受 `--version` 与 `-h`。
#[test]
fn subcommands_accept_version_and_help() {
    for sub in ["run", "resume", "show", "serve"] {
        let out = cli().args([sub, "--version"]).output().unwrap();
        assert_eq!(out.status.code(), Some(0), "{sub} --version 应退出 0");
        assert!(String::from_utf8_lossy(&out.stdout).contains(env!("CARGO_PKG_VERSION")));

        let out = cli().args([sub, "-h"]).output().unwrap();
        assert_eq!(out.status.code(), Some(0), "{sub} -h 应退出 0");
        assert!(
            String::from_utf8_lossy(&out.stdout).contains("用法:"),
            "{sub} -h 应把帮助打到 stdout"
        );
    }
}

/// 无参数 / 未知命令：usage 到 stderr、退出码 2；`--help`：stdout、退出码 0。
#[test]
fn help_and_usage_exit_codes_are_distinguished() {
    let out = cli().arg("--help").output().unwrap();
    assert_eq!(out.status.code(), Some(0));
    assert!(String::from_utf8_lossy(&out.stdout).contains("用法:"));

    let out = cli().output().unwrap();
    assert_eq!(out.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&out.stderr).contains("用法:"));

    let out = cli().arg("bogus").output().unwrap();
    assert_eq!(out.status.code(), Some(2));
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("未知命令: bogus"), "实际:\n{stderr}");
}

/// 拼错参数必须明确报错并指明参数名（五个子命令入口）。
#[test]
fn misspelled_flags_are_rejected_with_flag_name() {
    let cases: &[&[&str]] = &[
        &["run", "bug-fix", "o", "--paralel", "4"],
        &["serve", "--prot", "8080"],
        &["resume", "some-id", "--aprove"],
        &["show", "some-id", "--verbose"],
        &[
            "serve",
            "--worker",
            "--db",
            "x.db",
            "--run",
            "some-id",
            "--workers",
        ],
    ];
    for case in cases {
        let out = cli().args(case.to_vec()).output().unwrap();
        assert_eq!(out.status.code(), Some(1), "{case:?} 应退出 1");
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(stderr.contains("未知参数"), "{case:?} 实际:\n{stderr}");
    }
    // 错误信息必须点名拼错的 flag。
    let out = cli()
        .args(["run", "bug-fix", "o", "--paralel", "4"])
        .output()
        .unwrap();
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("--paralel"), "实际:\n{stderr}");
    assert!(
        stderr.contains("合法参数"),
        "应列出合法参数，实际:\n{stderr}"
    );
}

/// 带值参数缺值必须报错，不能静默吞掉。
#[test]
fn value_flag_without_value_is_rejected() {
    let out = cli()
        .args(["run", "investigation", "o", "--parallel"])
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(1));
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("--parallel 缺少参数值"), "实际:\n{stderr}");
}

/// `--event-watermark` 的值必须是非负整数（0 表示关闭归档）。
#[test]
fn invalid_event_watermark_is_rejected() {
    let out = cli()
        .args(["run", "investigation", "o", "--event-watermark", "-1"])
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(1));
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("--event-watermark"), "实际:\n{stderr}");
}

/// `--event-watermark` 只对持久化存储有意义：内存存储显式拒绝，不静默忽略。
#[test]
fn event_watermark_without_db_is_rejected() {
    let out = cli()
        .args([
            "run",
            "investigation",
            "o",
            "--event-watermark",
            "0",
            "--yes",
        ])
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(1));
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("--event-watermark") && stderr.contains("--db"),
        "应说明需要 --db，实际:\n{stderr}"
    );
}

/// `--print-plan-json` 导出合法 JSON，且只导出不执行。
#[test]
fn print_plan_json_exports_template_plan() {
    let out = cli()
        .args(["run", "investigation", "导出测试", "--print-plan-json"])
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(0));
    let stdout = String::from_utf8_lossy(&out.stdout);
    let plan: serde_json::Value = serde_json::from_str(&stdout).expect("stdout 应是合法 JSON");
    assert_eq!(plan["workflow"], "investigation");
    assert_eq!(plan["objective"], "导出测试");
    assert_eq!(plan["tasks"].as_array().unwrap().len(), 2);
    assert!(!stdout.contains("未执行"), "导出模式不应打印人类可读提示");
}

/// `--print-plan-json` 不能与 `--plan` 同用。
#[test]
fn print_plan_json_rejects_plan_file() {
    let out = cli()
        .args(["run", "--plan", "x.json", "--print-plan-json"])
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(1));
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("--print-plan-json"), "实际:\n{stderr}");
}

/// 带 workspace 时 `--approve` 的冻结校验必须按该 workspace 的 git tree 计算
/// （回归：Engine 未注入 workspace 时用 "git:no-repo" 哨兵，人工门禁必然误报）。
#[test]
fn approve_with_workspace_does_not_misreport_frozen_change() {
    let ws = git_workspace();
    let db = tempfile::tempdir().unwrap();
    let out = cli()
        .args([
            "run",
            "bug-fix",
            "冻结回归",
            "--yes",
            "--approve",
            "--accept",
        ])
        .arg("--cwd")
        .arg(ws.path())
        .arg("--db")
        .arg(db.path().join("run.db"))
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        out.status.success(),
        "实际 stdout:\n{stdout}\nstderr:\n{stderr}"
    );
    assert!(stdout.contains("结果: 已验收"), "实际 stdout:\n{stdout}");
    assert!(!stderr.contains("已变化"), "不应误报冻结变化:\n{stderr}");
}

/// 多余位置参数必须报错。
#[test]
fn unexpected_positionals_are_rejected() {
    let out = cli().args(["run", "a", "b", "c"]).output().unwrap();
    assert_eq!(out.status.code(), Some(1));
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("最多接受两个位置参数"), "实际:\n{stderr}");
}

/// `--real`/`--claude` 在 provider CLI 缺失时必须明确报错，绝不静默降级 demo。
#[test]
fn real_without_provider_cli_errors_instead_of_demo_fallback() {
    let empty = empty_path();
    for (flag, name) in [("--real", "codex"), ("--claude", "claude")] {
        let out = cli()
            .args(["run", "investigation", "o", flag, "--yes"])
            .env("PATH", empty.path())
            .output()
            .unwrap();
        assert_eq!(out.status.code(), Some(1), "{flag} 缺 provider 应退出 1");
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            stderr.contains(&format!("未找到 provider CLI `{name}`")),
            "实际:\n{stderr}"
        );
        let stdout = String::from_utf8_lossy(&out.stdout);
        assert!(
            !stdout.contains("Workflow"),
            "绝不能静默降级 demo，实际 stdout:\n{stdout}"
        );
    }
}

/// resume 从 Run 配置推导出真实 provider 时同样探测（复审 P7）：
/// 建库时 codex 可用，续跑时把 codex 从 PATH 拿掉必须报错。
#[test]
fn resume_with_derived_real_provider_still_probes() {
    let bin_dir = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(bin_dir.path()).unwrap();
    // 假 codex：--version 立即成功；真正执行立即失败（Run 落库为 Failed 即可）。
    let fake = bin_dir.path().join("codex");
    std::fs::write(
        &fake,
        "#!/bin/sh\nif [ \"$1\" = \"--version\" ]; then echo fake-codex; exit 0; fi\nexit 1\n",
    )
    .unwrap();
    make_executable(&fake);
    let ws = git_workspace();
    let db = tempfile::tempdir().unwrap();
    let db_path = db.path().join("run.db");

    let fake_path = std::env::join_paths([
        bin_dir.path().to_path_buf(),
        Path::new("/usr/bin").to_path_buf(),
        Path::new("/bin").to_path_buf(),
    ])
    .unwrap();

    let out = cli()
        .args(["run", "investigation", "探测续跑", "--real", "--yes"])
        .arg("--db")
        .arg(&db_path)
        .arg("--cwd")
        .arg(ws.path())
        .env("PATH", &fake_path)
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(out.status.success(), "建库阶段应成功，实际:\n{stdout}");
    let run_id = stdout
        .lines()
        .find_map(|line| line.strip_prefix("Run "))
        .expect("输出应包含 Run <id>")
        .trim()
        .to_string();

    // PATH 上没有 codex 时，resume 即使不显式传 --real 也必须探测失败。
    let empty = empty_path();
    let out = cli()
        .args(["resume", &run_id, "--yes"])
        .arg("--db")
        .arg(&db_path)
        .env("PATH", empty.path())
        .output()
        .unwrap();
    assert_eq!(
        out.status.code(),
        Some(1),
        "推导出 codex 后探测失败应退出 1"
    );
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("未找到 provider CLI `codex`"),
        "实际:\n{stderr}"
    );
}
