//! Adapter 入口契约：真实 Engine + 真实 adapter + 假 CLI，验证**真正发给 Agent 的 stdin**。
//!
//! 这里走公开 API（`Engine` / `Executor`），假 CLI 落盘它收到的 prompt，
//! 断言的是进程边界两端实际连通的内容，而不是 `prompt()` 的字符串拼接结果。

use a7gent::domain::{Access, RunId, RunState};
use a7gent::engine::Engine;
use a7gent::plan::{Gate, Plan, TaskSpec};
use a7gent::runtime::NoopSink;
use a7gent::store::Store;
use std::collections::BTreeMap;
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
        !evidence
            .artifacts
            .iter()
            .any(|a| a.kind == "diff" || a.kind == "git_diff"),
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
    // 假 Agent 在执行期间真的修改工作区文件（而不是在派发前就改好）。
    let fake = tmp.path().join("codex");
    std::fs::write(
        &fake,
        "#!/bin/sh\ncat >/dev/null\nprintf 'fn new() {}\\n' > lib.rs\n\
         printf '%s\\n' '{\"type\":\"item.completed\",\"item\":{\"id\":\"item_0\",\"type\":\"agent_message\",\"text\":\"I edited the file.\"}}'\n\
         printf '%s\\n' '{\"type\":\"turn.completed\",\"usage\":{\"input_tokens\":1,\"output_tokens\":1}}'\n",
    )
    .unwrap();
    let mut permissions = std::fs::metadata(&fake).unwrap().permissions();
    use std::os::unix::fs::PermissionsExt;
    permissions.set_mode(0o755);
    std::fs::set_permissions(&fake, permissions).unwrap();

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
        .find(|a| a.kind == "git_diff")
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

/// S0.5-A：用户原有的未提交改动不是 Agent 的 diff。工作区已脏时，零修改的 Agent
/// 必须让 diff 门禁失败，证据里不能有 diff 工件。
#[test]
fn dirty_workspace_without_agent_change_fails_diff_gate() {
    let tmp = tempfile::tempdir().unwrap();
    let fake = fake_agent(tmp.path(), "codex", "No implementation was performed.");

    let task = TaskSpec::new("实现修复", "developer", Access::Write).gate(Gate::ArtifactRequired {
        kind: "diff".into(),
    });
    let task_id = task.id;
    let plan = Plan {
        objective: "GOAL_FOR_DIFF_9913".into(),
        workflow: "probe".into(),
        workflow_version: 1,
        tasks: vec![task],
        max_parallel: 1,
    };
    plan.validate().expect("plan must be valid");

    // 独立的 git 工作区：带一份**预存的**未提交改动，Agent 不会碰它。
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
    std::fs::write(ws.path().join("lib.rs"), "fn user_wip() {}\n").unwrap();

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
        Some(a7gent::domain::TaskState::Failed),
        "用户预存的脏改动不能让零修改的 Agent 通过 diff 门禁"
    );
    let evidence = store.evidence(run, task_id).unwrap();
    assert!(
        !evidence
            .artifacts
            .iter()
            .any(|a| a.kind == "diff" || a.kind == "git_diff"),
        "零修改时不应有 diff 工件: {:?}",
        evidence.artifacts
    );
}

/// S0.5-A：工作区已脏时，Agent 真的改了文件仍必须通过 diff 门禁，且 diff 内容是执行后的真实状态。
#[test]
fn dirty_workspace_with_agent_change_passes_diff_gate() {
    let tmp = tempfile::tempdir().unwrap();
    // 假 Agent 真的改一个文件，再回复。
    let fake = tmp.path().join("codex");
    std::fs::write(
        &fake,
        "#!/bin/sh\ncat >/dev/null\nprintf 'fn agent_edit() {}\\n' > agent_patch.rs\n\
         printf '%s\\n' '{\"type\":\"item.completed\",\"item\":{\"id\":\"item_0\",\"type\":\"agent_message\",\"text\":\"I edited the file.\"}}'\n\
         printf '%s\\n' '{\"type\":\"turn.completed\",\"usage\":{\"input_tokens\":1,\"output_tokens\":1}}'\n",
    )
    .unwrap();
    let mut permissions = std::fs::metadata(&fake).unwrap().permissions();
    use std::os::unix::fs::PermissionsExt;
    permissions.set_mode(0o755);
    std::fs::set_permissions(&fake, permissions).unwrap();

    let task = TaskSpec::new("实现修复", "developer", Access::Write).gate(Gate::ArtifactRequired {
        kind: "diff".into(),
    });
    let task_id = task.id;
    let plan = Plan {
        objective: "GOAL_FOR_DIFF_9913".into(),
        workflow: "probe".into(),
        workflow_version: 1,
        tasks: vec![task],
        max_parallel: 1,
    };
    plan.validate().expect("plan must be valid");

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
    std::fs::write(ws.path().join("lib.rs"), "fn user_wip() {}\n").unwrap();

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
        "Agent 真实修改应让 diff 门禁通过"
    );
    let evidence = store.evidence(run, task_id).unwrap();
    let diff = evidence
        .artifacts
        .iter()
        .find(|a| a.kind == "git_diff")
        .expect("应有 Core 采集的 diff");
    assert!(
        diff.reference.contains("git status --porcelain")
            && diff.reference.contains("?? agent_patch.rs"),
        "diff 内容应是执行后的真实状态: {}",
        diff.reference
    );
}

/// 并行路径的工厂：每个任务一个执行器，按标题决定要不要改工作区。
struct ParallelDiffFactory {
    ws: PathBuf,
    /// 执行时会写入的文件：标题 → (文件名, 内容)。
    writes: BTreeMap<String, (&'static str, &'static str)>,
}

impl a7gent::executor::ExecutorFactory for ParallelDiffFactory {
    fn create(&self, _task: &a7gent::plan::TaskSpec) -> Box<dyn a7gent::executor::Executor + Send> {
        Box::new(ParallelDiffExecutor {
            ws: self.ws.clone(),
            writes: self.writes.clone(),
        })
    }
}

struct ParallelDiffExecutor {
    ws: PathBuf,
    writes: BTreeMap<String, (&'static str, &'static str)>,
}

impl a7gent::executor::Executor for ParallelDiffExecutor {
    fn execute_task(
        &mut self,
        task: &TaskSpec,
        _upstream: &[a7gent::executor::UpstreamInput],
        _sink: &mut dyn a7gent::runtime::ProcessSink,
    ) -> Result<a7gent::executor::TaskOutcome, a7gent::executor::ExecError> {
        if let Some((name, body)) = self.writes.get(&task.title) {
            std::fs::write(self.ws.join(name), body)
                .map_err(|e| a7gent::executor::ExecError(e.to_string()))?;
        }
        Ok(a7gent::executor::outcome().reporting("done"))
    }
}

/// 仓库没有首个提交时，真实修改也应通过 diff 门禁；并行路径不能因指纹不可用直接清空证据。
#[test]
fn parallel_diff_gate_works_without_initial_commit() {
    let ws = tempfile::tempdir().unwrap();
    let git = |args: &[&str]| {
        std::process::Command::new("git")
            .args(args)
            .current_dir(ws.path())
            .output()
            .expect("git");
    };
    git(&["init", "-q"]);

    let task =
        TaskSpec::new("首次提交前实现", "developer", Access::Write).gate(Gate::ArtifactRequired {
            kind: "diff".into(),
        });
    let task_id = task.id;
    let plan = Plan {
        objective: "GOAL_FOR_DIFF_NO_HEAD_4392".into(),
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
    let factory = ParallelDiffFactory {
        ws: ws.path().to_path_buf(),
        writes: BTreeMap::from([(
            "首次提交前实现".to_string(),
            ("agent_patch.rs", "fn agent_edit() {}\n"),
        )]),
    };
    {
        let mut engine = Engine::new(&mut store, run)
            .expect("engine")
            .with_workspace(ws.path());
        engine.approve_plan().expect("approve plan");
        let mut sink = NoopSink;
        let _ = engine.step_parallel(&factory, &mut sink, 1);
    }
    assert_eq!(
        store.task_state(run, task_id).unwrap(),
        Some(a7gent::domain::TaskState::Succeeded),
        "没有首个提交时，真实修改也应通过 diff 门禁"
    );
}

/// 仓库没有首个提交时，真实修改也应通过 diff 门禁；串行路径同样不能因指纹不可用清空证据。
#[test]
fn serial_diff_gate_works_without_initial_commit() {
    let tmp = tempfile::tempdir().unwrap();
    let fake = tmp.path().join("codex");
    std::fs::write(
        &fake,
        "#!/bin/sh\ncat >/dev/null\nprintf 'fn agent_edit() {}\\n' > agent_patch.rs\n\
         printf '%s\\n' '{\"type\":\"item.completed\",\"item\":{\"id\":\"item_0\",\"type\":\"agent_message\",\"text\":\"I edited the file.\"}}'\n\
         printf '%s\\n' '{\"type\":\"turn.completed\",\"usage\":{\"input_tokens\":1,\"output_tokens\":1}}'\n",
    )
    .unwrap();
    let mut permissions = std::fs::metadata(&fake).unwrap().permissions();
    use std::os::unix::fs::PermissionsExt;
    permissions.set_mode(0o755);
    std::fs::set_permissions(&fake, permissions).unwrap();

    let task = TaskSpec::new("实现修复", "developer", Access::Write).gate(Gate::ArtifactRequired {
        kind: "diff".into(),
    });
    let task_id = task.id;
    let plan = Plan {
        objective: "GOAL_FOR_DIFF_NO_HEAD_4392".into(),
        workflow: "probe".into(),
        workflow_version: 1,
        tasks: vec![task],
        max_parallel: 1,
    };
    plan.validate().expect("plan must be valid");

    let ws = tempfile::tempdir().unwrap();
    std::process::Command::new("git")
        .args(["init", "-q"])
        .current_dir(ws.path())
        .output()
        .expect("git");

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
        "没有首个提交时，真实修改也应通过 diff 门禁"
    );
}

/// 未跟踪中文路径的内容修改必须进入指纹；`ls-files` 的转义路径不能让内容变化被忽略。
#[test]
fn untracked_unicode_path_content_change_passes_diff_gate() {
    let tmp = tempfile::tempdir().unwrap();
    let fake = tmp.path().join("codex");
    std::fs::write(
        &fake,
        "#!/bin/sh\ncat >/dev/null\nprintf 'fn updated() {}\\n' > '中文说明.md'\n\
         printf '%s\\n' '{\"type\":\"item.completed\",\"item\":{\"id\":\"item_0\",\"type\":\"agent_message\",\"text\":\"I edited the file.\"}}'\n\
         printf '%s\\n' '{\"type\":\"turn.completed\",\"usage\":{\"input_tokens\":1,\"output_tokens\":1}}'\n",
    )
    .unwrap();
    let mut permissions = std::fs::metadata(&fake).unwrap().permissions();
    use std::os::unix::fs::PermissionsExt;
    permissions.set_mode(0o755);
    std::fs::set_permissions(&fake, permissions).unwrap();

    let task = TaskSpec::new("实现修复", "developer", Access::Write).gate(Gate::ArtifactRequired {
        kind: "diff".into(),
    });
    let task_id = task.id;
    let plan = Plan {
        objective: "GOAL_FOR_DIFF_UNICODE_7403".into(),
        workflow: "probe".into(),
        workflow_version: 1,
        tasks: vec![task],
        max_parallel: 1,
    };
    plan.validate().expect("plan must be valid");

    let ws = tempfile::tempdir().unwrap();
    let git = |args: &[&str]| {
        std::process::Command::new("git")
            .args(args)
            .current_dir(ws.path())
            .output()
            .expect("git");
    };
    git(&["init", "-q"]);
    std::fs::write(ws.path().join("lib.rs"), "fn old() {}\n").unwrap();
    git(&["add", "."]);
    git(&["commit", "-qm", "init"]);
    std::fs::write(ws.path().join("中文说明.md"), "初始内容\n").unwrap();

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
        "未跟踪中文路径的内容变化也应让 diff 门禁通过"
    );
}

/// S0.5-A（并行）：本用例覆盖“兄弟任务在写任务第一次采集之前写入”的常见时序。
/// 若兄弟任务在写任务两次采集之间写入，共享工作区限制仍会把改动算入写任务。
#[test]
fn parallel_diff_gate_ignores_sibling_changes() {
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
    // 预存脏改动：两个任务都不该把它算作自己的 diff。
    std::fs::write(ws.path().join("lib.rs"), "fn user_wip() {}\n").unwrap();

    let mut writer =
        TaskSpec::new("零修改写任务", "developer", Access::Write).gate(Gate::ArtifactRequired {
            kind: "diff".into(),
        });
    writer.title = "writer".into();
    let writer_id = writer.id;
    let mut sibling = TaskSpec::new("乱写文件的兄弟", "investigator", Access::Read);
    sibling.title = "sibling".into();
    let plan = Plan {
        objective: "GOAL_FOR_PARALLEL_DIFF_5177".into(),
        workflow: "probe".into(),
        workflow_version: 1,
        tasks: vec![writer, sibling],
        max_parallel: 2,
    };
    plan.validate().expect("plan must be valid");

    let mut store = Store::open_in_memory().unwrap();
    let run = RunId::new();
    store
        .create_run(run, &plan, RunState::Draft)
        .expect("create run");
    let factory = ParallelDiffFactory {
        ws: ws.path().to_path_buf(),
        writes: BTreeMap::from([("sibling".to_string(), ("sibling_noise.rs", "fn noise() {}"))]),
    };
    {
        let mut engine = Engine::new(&mut store, run)
            .expect("engine")
            .with_workspace(ws.path());
        engine.approve_plan().expect("approve plan");
        let mut sink = NoopSink;
        let _ = engine.step_parallel(&factory, &mut sink, 2);
    }
    assert_eq!(
        store.task_state(run, writer_id).unwrap(),
        Some(a7gent::domain::TaskState::Failed),
        "并行路径：零修改的写任务不能借兄弟任务的改动通过 diff 门禁"
    );
    assert!(
        !store
            .evidence(run, writer_id)
            .unwrap()
            .artifacts
            .iter()
            .any(|a| a.kind == "diff" || a.kind == "git_diff"),
        "零修改任务不应有 diff 工件"
    );
    assert!(
        ws.path().join("sibling_noise.rs").exists(),
        "兄弟任务应真的写了文件（否则本测试没有覆盖混入场景）"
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

/// S0.5-C：超时失败的原因必须写明任务时限，不能只是执行器的报错原文。
#[test]
fn timeout_failure_reason_mentions_task_deadline() {
    let tmp = tempfile::tempdir().unwrap();
    let fake = tmp.path().join("codex");
    std::fs::write(&fake, "#!/bin/sh\ncat >/dev/null\nsleep 60\n").unwrap();
    let mut permissions = std::fs::metadata(&fake).unwrap().permissions();
    use std::os::unix::fs::PermissionsExt;
    permissions.set_mode(0o755);
    std::fs::set_permissions(&fake, permissions).unwrap();

    let mut task = TaskSpec::new("卡住的任务", "investigator", Access::Read);
    task.timeout_secs = 1;
    let task_id = task.id;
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
    {
        let mut engine = Engine::new(&mut store, run).expect("engine");
        engine.approve_plan().expect("approve plan");
        let mut exec = a7gent::runtime::codex_exec::CodexExecExecutor::new(tmp.path());
        exec.codex_bin = fake.to_string_lossy().into_owned();
        let mut sink = NoopSink;
        let _ = engine.step_with_sink(&mut exec, &mut sink);
    }
    assert_eq!(
        store.task_state(run, task_id).unwrap(),
        Some(a7gent::domain::TaskState::Failed)
    );
    let events = store.events(run).unwrap();
    let reason = events
        .iter()
        .filter(|e| e.kind == "task.state_changed" && e.payload["to"] == "failed")
        .find_map(|e| e.payload.get("reason").and_then(|r| r.as_str()))
        .expect("失败迁移应记录原因");
    assert!(
        reason.contains("超过 1 秒任务时限"),
        "超时失败原因应写明时限，实际: {reason}"
    );
}

/// 构造两任务链：上游产出 report，下游依赖上游。返回 (store, run, 上游 id, 下游 id)。
fn rework_chain() -> (Store, RunId, a7gent::domain::TaskId, a7gent::domain::TaskId) {
    let upstream =
        TaskSpec::new("上游调查", "investigator", Access::Read).gate(Gate::ArtifactRequired {
            kind: "report".into(),
        });
    let upstream_id = upstream.id;
    let downstream = TaskSpec::new("下游汇总", "writer", Access::Read)
        .depends_on(upstream_id)
        .gate(Gate::ArtifactRequired {
            kind: "conclusion".into(),
        });
    let downstream_id = downstream.id;
    let plan = Plan {
        objective: "GOAL_FOR_REWORK_HINT_6620".into(),
        workflow: "probe".into(),
        workflow_version: 1,
        tasks: vec![upstream, downstream],
        max_parallel: 1,
    };
    plan.validate().expect("plan must be valid");
    let mut store = Store::open_in_memory().unwrap();
    let run = RunId::new();
    store
        .create_run(run, &plan, RunState::Draft)
        .expect("create run");
    (store, run, upstream_id, downstream_id)
}

/// 用假执行器跑一步，让指定任务产出一份产物。
fn run_one(store: &mut Store, run: RunId, title: &str, kind: &str) {
    let mut exec = a7gent::executor::ScriptedExecutor::new()
        .with(title, a7gent::executor::outcome().artifact(kind));
    let mut engine = Engine::new(store, run).expect("engine");
    let mut sink = NoopSink;
    let _ = engine.step_with_sink(&mut exec, &mut sink);
}

/// S0.5-上游返工提示：上游返工后，下游 prompt 必须写明"上游曾返工，旧结论已作废"。
#[test]
fn downstream_prompt_warns_after_upstream_rework() {
    let (mut store, run, upstream_id, _downstream_id) = rework_chain();
    {
        let mut engine = Engine::new(&mut store, run).expect("engine");
        engine.approve_plan().expect("approve plan");
    }
    run_one(&mut store, run, "上游调查", "report");
    assert_eq!(
        store.task_state(run, upstream_id).unwrap(),
        Some(a7gent::domain::TaskState::Succeeded)
    );

    // 打回上游：它会被重新执行（attempt 2）。
    {
        let mut engine = Engine::new(&mut store, run).expect("engine");
        let mut report = a7gent::engine::StepReport {
            started: Vec::new(),
            succeeded: Vec::new(),
            failed: Vec::new(),
            skipped: Vec::new(),
            awaiting_human: Vec::new(),
            run_state: RunState::Running,
            events: Vec::new(),
        };
        engine
            .rework(upstream_id, "结论不成立", &mut report)
            .expect("rework");
    }
    run_one(&mut store, run, "上游调查", "report");

    // 捕获下游 prompt。
    let tmp = tempfile::tempdir().unwrap();
    let fake = fake_agent(tmp.path(), "codex", "done");
    let stdin_path = tmp.path().join("stdin.txt");
    {
        let mut engine = Engine::new(&mut store, run).expect("engine");
        let mut exec = a7gent::runtime::codex_exec::CodexExecExecutor::new(tmp.path());
        exec.codex_bin = fake.to_string_lossy().into_owned();
        let mut sink = NoopSink;
        let _ = engine.step_with_sink(&mut exec, &mut sink);
    }
    let prompt = std::fs::read_to_string(&stdin_path).unwrap_or_default();
    assert!(
        prompt.contains("上游曾返工，旧结论已作废"),
        "上游返工后下游 prompt 必须提示，实际 prompt:\n{prompt}"
    );
}

/// S0.5-上游返工提示：从未返工时下游 prompt 不出现该提示。
#[test]
fn downstream_prompt_has_no_rework_hint_without_rework() {
    let (mut store, run, upstream_id, _downstream_id) = rework_chain();
    {
        let mut engine = Engine::new(&mut store, run).expect("engine");
        engine.approve_plan().expect("approve plan");
    }
    run_one(&mut store, run, "上游调查", "report");
    assert_eq!(
        store.task_state(run, upstream_id).unwrap(),
        Some(a7gent::domain::TaskState::Succeeded)
    );

    let tmp = tempfile::tempdir().unwrap();
    let fake = fake_agent(tmp.path(), "codex", "done");
    let stdin_path = tmp.path().join("stdin.txt");
    {
        let mut engine = Engine::new(&mut store, run).expect("engine");
        let mut exec = a7gent::runtime::codex_exec::CodexExecExecutor::new(tmp.path());
        exec.codex_bin = fake.to_string_lossy().into_owned();
        let mut sink = NoopSink;
        let _ = engine.step_with_sink(&mut exec, &mut sink);
    }
    let prompt = std::fs::read_to_string(&stdin_path).unwrap_or_default();
    assert!(
        !prompt.contains("上游曾返工"),
        "未返工时不应出现返工提示，实际 prompt:\n{prompt}"
    );
}
