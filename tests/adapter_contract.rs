//! Adapter 入口契约：真实 Engine + 真实 adapter + 假 CLI，验证**真正发给 Agent 的 stdin**。
//!
//! 这里走公开 API（`Engine` / `Executor`），假 CLI 落盘它收到的 prompt，
//! 断言的是进程边界两端实际连通的内容，而不是 `prompt()` 的字符串拼接结果。

use a7gent::domain::{Access, RunId, RunState};
use a7gent::engine::Engine;
use a7gent::plan::{Gate, Plan, TaskSpec};
use a7gent::runtime::NoopSink;
use a7gent::store::Store;
use std::path::{Path, PathBuf};

/// 写一个假 Agent CLI：把 stdin 原样落盘，再输出一段合法的最终回复协议。
fn fake_agent(dir: &Path, name: &str, reply: &str) -> PathBuf {
    let path = dir.join(name);
    let body = match name {
        "codex" => format!(
            "cat > \"$(dirname \"$0\")/stdin.txt\"\n\
             printf '%s\\n' '{{\"type\":\"item.completed\",\"item\":{{\"id\":\"item_0\",\"type\":\"agent_message\",\"text\":\"{reply}\"}}}}'\n\
             printf '%s\\n' '{{\"type\":\"turn.completed\",\"usage\":{{\"input_tokens\":1,\"output_tokens\":1}}}}'\n"
        ),
        _ => format!(
            "cat > \"$(dirname \"$0\")/stdin.txt\"\n\
             printf '%s\\n' '{{\"type\":\"assistant\",\"message\":{{\"model\":\"fake\",\"role\":\"assistant\",\"content\":[{{\"type\":\"text\",\"text\":\"{reply}\"}}]}}}}'\n\
             printf '%s\\n' '{{\"type\":\"result\",\"subtype\":\"success\",\"result\":\"{reply}\",\"session_id\":\"fake\"}}'\n"
        ),
    };
    std::fs::write(&path, format!("#!/bin/sh\n{body}\n")).unwrap();
    let mut permissions = std::fs::metadata(&path).unwrap().permissions();
    use std::os::unix::fs::PermissionsExt;
    permissions.set_mode(0o755);
    std::fs::set_permissions(&path, permissions).unwrap();
    path
}

/// 单任务计划，用假 CLI 跑一步，返回它捕获的 prompt。
fn capture_root_prompt(runtime: &str, objective: &str) -> String {
    let tmp = tempfile::tempdir().unwrap();
    let stdin_path = tmp.path().join("stdin.txt");
    let fake = fake_agent(tmp.path(), runtime, "done");

    let mut plan = Plan {
        objective: objective.to_string(),
        workflow: "probe".into(),
        workflow_version: 1,
        tasks: Vec::new(),
        max_parallel: 1,
    };
    plan.tasks
        .push(TaskSpec::new("调查问题", "investigator", Access::Read));
    plan.validate().expect("plan must be valid");

    let mut store = Store::open_in_memory().unwrap();
    let run = RunId::new();
    store
        .create_run(run, &plan, RunState::Draft)
        .expect("create run");
    let mut engine = Engine::new(&mut store, run).expect("engine");
    engine.approve_plan().expect("approve plan");

    let mut sink = NoopSink;
    let result = if runtime == "codex" {
        let mut exec = a7gent::runtime::codex_exec::CodexExecExecutor::new(tmp.path());
        exec.codex_bin = fake.to_string_lossy().into_owned();
        engine.step_with_sink(&mut exec, &mut sink)
    } else {
        let mut exec = a7gent::runtime::claude_exec::ClaudeExecExecutor::new(tmp.path());
        exec.claude_bin = fake.to_string_lossy().into_owned();
        engine.step_with_sink(&mut exec, &mut sink)
    };
    let _ = result;
    std::fs::read_to_string(&stdin_path).unwrap_or_default()
}

/// S0-#2：无上游产物的首任务也必须收到用户目标。
#[test]
fn root_task_prompt_contains_user_objective_codex() {
    let prompt = capture_root_prompt("codex", "GOAL_MARKER_ROOT_7731");
    assert!(
        prompt.contains("GOAL_MARKER_ROOT_7731"),
        "无上游的首任务也必须收到用户目标，实际 prompt:\n{prompt}"
    );
}

/// S0-#2：同上，Claude 适配器。
#[test]
fn root_task_prompt_contains_user_objective_claude() {
    let prompt = capture_root_prompt("claude", "GOAL_MARKER_ROOT_7731");
    assert!(
        prompt.contains("GOAL_MARKER_ROOT_7731"),
        "无上游的首任务也必须收到用户目标，实际 prompt:\n{prompt}"
    );
}

/// S0-#3：Agent 自述不能冒充 diff。零修改 + "未做任何实现"的回复必须让 diff 门禁失败。
#[test]
fn self_report_cannot_satisfy_diff_gate() {
    let tmp = tempfile::tempdir().unwrap();
    let fake = fake_agent(tmp.path(), "codex", "No implementation was performed.");

    let task = TaskSpec::new("实现修复", "developer", Access::Write).gate(Gate::ArtifactRequired {
        kind: "diff".into(),
    });
    let task_id = task.id;
    let plan = Plan {
        objective: "GOAL_FOR_DIFF_8842".into(),
        workflow: "probe".into(),
        workflow_version: 1,
        tasks: vec![task],
        max_parallel: 1,
    };
    plan.validate().expect("plan must be valid");

    let mut store = Store::open_in_memory().unwrap();
    let run = RunId::new();
    store
        .create_run(run, &plan, RunState::Draft)
        .expect("create run");
    {
        let mut engine = Engine::new(&mut store, run)
            .expect("engine")
            .with_workspace(tmp.path());
        engine.approve_plan().expect("approve plan");
        let mut exec = a7gent::runtime::codex_exec::CodexExecExecutor::new(tmp.path());
        exec.codex_bin = fake.to_string_lossy().into_owned();
        let mut sink = NoopSink;
        let _ = engine.step_with_sink(&mut exec, &mut sink);
    }

    let state = store.task_state(run, task_id).unwrap();
    assert_eq!(
        state,
        Some(a7gent::domain::TaskState::Failed),
        "零修改的自述不能通过 diff 门禁"
    );
    let evidence = store.evidence(run, task_id).unwrap();
    assert!(
        !evidence.artifacts.iter().any(|a| a.kind == "diff"),
        "不应存在伪造的 diff 工件: {:?}",
        evidence.artifacts
    );
    assert!(
        evidence
            .artifacts
            .iter()
            .any(|a| a.kind == "report" && a.reference.contains("No implementation")),
        "自述应只登记为 report"
    );
}

/// S0-#3：工作区确有修改时，Core 采集的 diff 必须让门禁通过，且 diff 内容来自真实 git。
#[test]
fn core_collects_real_diff_when_workspace_changed() {
    let tmp = tempfile::tempdir().unwrap();
    let fake = fake_agent(tmp.path(), "codex", "I edited the file.");

    let task = TaskSpec::new("实现修复", "developer", Access::Write).gate(Gate::ArtifactRequired {
        kind: "diff".into(),
    });
    let task_id = task.id;
    let plan = Plan {
        objective: "GOAL_FOR_DIFF_8842".into(),
        workflow: "probe".into(),
        workflow_version: 1,
        tasks: vec![task],
        max_parallel: 1,
    };
    plan.validate().expect("plan must be valid");

    // 独立的 git 工作区：有未提交修改。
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
    std::fs::write(ws.path().join("lib.rs"), "fn old() {}\n").unwrap();
    git(&["add", "."]);
    git(&["commit", "-qm", "init"]);
    std::fs::write(ws.path().join("lib.rs"), "fn new() {}\n").unwrap();

    let mut store = Store::open_in_memory().unwrap();
    let run = RunId::new();
    store
        .create_run(run, &plan, RunState::Draft)
        .expect("create run");
    {
        let mut engine = Engine::new(&mut store, run)
            .expect("engine")
            .with_workspace(ws.path());
        engine.approve_plan().expect("approve plan");
        let mut exec = a7gent::runtime::codex_exec::CodexExecExecutor::new(ws.path());
        exec.codex_bin = fake.to_string_lossy().into_owned();
        let mut sink = NoopSink;
        let _ = engine.step_with_sink(&mut exec, &mut sink);
    }

    assert_eq!(
        store.task_state(run, task_id).unwrap(),
        Some(a7gent::domain::TaskState::Succeeded),
        "真实修改应让 diff 门禁通过"
    );
    let evidence = store.evidence(run, task_id).unwrap();
    let diff = evidence
        .artifacts
        .iter()
        .find(|a| a.kind == "diff")
        .expect("应有 Core 采集的 diff");
    assert!(
        diff.reference.contains("git status --porcelain") && diff.reference.contains("fn new()"),
        "diff 内容应来自真实 git: {}",
        diff.reference
    );
}

/// S0-#4：子进程写满 stderr 管道不能阻塞执行。
#[test]
fn large_stderr_does_not_block_agent() {
    let tmp = tempfile::tempdir().unwrap();
    // 1 MiB 噪声写入 stderr，再输出正常协议。
    let fake = tmp.path().join("codex");
    std::fs::write(
        &fake,
        "#!/bin/sh\ncat >/dev/null\nhead -c 1048576 /dev/zero | tr '\\0' 'x' >&2\n\
         printf '%s\\n' '{\"type\":\"item.completed\",\"item\":{\"id\":\"item_0\",\"type\":\"agent_message\",\"text\":\"done\"}}'\n\
         printf '%s\\n' '{\"type\":\"turn.completed\",\"usage\":{\"input_tokens\":1,\"output_tokens\":1}}'\n",
    )
    .unwrap();
    let mut permissions = std::fs::metadata(&fake).unwrap().permissions();
    use std::os::unix::fs::PermissionsExt;
    permissions.set_mode(0o755);
    std::fs::set_permissions(&fake, permissions).unwrap();

    let mut task = TaskSpec::new("读文件", "investigator", Access::Read);
    task.timeout_secs = 30;
    let plan = Plan {
        objective: "o".into(),
        workflow: "probe".into(),
        workflow_version: 1,
        tasks: vec![task],
        max_parallel: 1,
    };
    let mut store = Store::open_in_memory().unwrap();
    let run = RunId::new();
    store
        .create_run(run, &plan, RunState::Draft)
        .expect("create run");
    let started = std::time::Instant::now();
    {
        let mut engine = Engine::new(&mut store, run).expect("engine");
        engine.approve_plan().expect("approve plan");
        let mut exec = a7gent::runtime::codex_exec::CodexExecExecutor::new(tmp.path());
        exec.codex_bin = fake.to_string_lossy().into_owned();
        let mut sink = NoopSink;
        let _ = engine.step_with_sink(&mut exec, &mut sink);
    }
    assert!(
        started.elapsed() < std::time::Duration::from_secs(20),
        "1 MiB stderr 不应阻塞执行，实际耗时 {:?}",
        started.elapsed()
    );
    assert_eq!(
        store.task_state(run, plan.tasks[0].id).unwrap(),
        Some(a7gent::domain::TaskState::Succeeded),
        "stderr 噪声不应导致任务失败"
    );
}

/// S0-#4：每任务 deadline 到点必须取消并判失败，不能无限等待。
#[test]
fn task_deadline_cancels_hung_agent() {
    let tmp = tempfile::tempdir().unwrap();
    let fake = tmp.path().join("codex");
    std::fs::write(&fake, "#!/bin/sh\ncat >/dev/null\nsleep 60\n").unwrap();
    let mut permissions = std::fs::metadata(&fake).unwrap().permissions();
    use std::os::unix::fs::PermissionsExt;
    permissions.set_mode(0o755);
    std::fs::set_permissions(&fake, permissions).unwrap();

    let mut task = TaskSpec::new("卡住的任务", "investigator", Access::Read);
    task.timeout_secs = 1;
    let plan = Plan {
        objective: "o".into(),
        workflow: "probe".into(),
        workflow_version: 1,
        tasks: vec![task],
        max_parallel: 1,
    };
    let mut store = Store::open_in_memory().unwrap();
    let run = RunId::new();
    store
        .create_run(run, &plan, RunState::Draft)
        .expect("create run");
    let started = std::time::Instant::now();
    {
        let mut engine = Engine::new(&mut store, run).expect("engine");
        engine.approve_plan().expect("approve plan");
        let mut exec = a7gent::runtime::codex_exec::CodexExecExecutor::new(tmp.path());
        exec.codex_bin = fake.to_string_lossy().into_owned();
        let mut sink = NoopSink;
        let _ = engine.step_with_sink(&mut exec, &mut sink);
    }
    assert!(
        started.elapsed() < std::time::Duration::from_secs(10),
        "deadline 必须有界返回，实际耗时 {:?}",
        started.elapsed()
    );
    assert_eq!(
        store.task_state(run, plan.tasks[0].id).unwrap(),
        Some(a7gent::domain::TaskState::Failed),
        "超时的任务必须判失败"
    );
}
