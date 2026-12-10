//! 最小 CLI：人工在环的 `run` / `run --plan` / `resume` / `show`。
//!
//! 用法：
//!   a7gent run <template> "<objective>" [--yes] [--approve] [--accept]
//!   a7gent run --plan <file> [--yes] [--approve] [--accept]
//!   a7gent resume <run_id> --db <path> [--approve] [--accept]
//!   a7gent show <run_id> --db <path>

use a7gent::domain::{CheckPhase, RunId, RunState, TaskId, TaskState, Verdict};
use a7gent::engine::{drive_parallel_with_sink, drive_with_sink};
use a7gent::executor::{outcome, Executor, ScriptedExecutor, TaskOutcome};
use a7gent::filelock::WorkspaceLock;
use a7gent::plan::TaskSpec;
use a7gent::runtime::{ProcessEvent, ProcessSink};
use a7gent::store::{RuntimeSnapshot, Store};
use a7gent::supervisor::{lease_ttl_for_plan, RunSupervisor};
use a7gent::workflow;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::ExitCode;

/// 演示执行器：按任务角色返回"看起来合理"的证据，供流程演示使用。
struct DemoExecutor {
    inner: ScriptedExecutor,
}

impl DemoExecutor {
    fn for_plan(plan: &a7gent::plan::Plan) -> Self {
        let mut map: BTreeMap<String, TaskOutcome> = BTreeMap::new();
        for task in &plan.tasks {
            map.insert(task.title.clone(), demo_outcome(task));
        }
        let mut inner = ScriptedExecutor::new();
        for (title, out) in map {
            inner = inner.with(&title, out);
        }
        Self { inner }
    }
}

fn demo_outcome(task: &TaskSpec) -> TaskOutcome {
    let mut out = outcome().reporting(&format!("{}: 模拟完成", task.title));
    for gate in &task.gates {
        match gate {
            a7gent::plan::Gate::ArtifactRequired { kind } => out = out.artifact(kind),
            a7gent::plan::Gate::CommandCheck { check_id, .. } => {
                out = out.check(check_id, CheckPhase::After, true)
            }
            a7gent::plan::Gate::ReproductionBaseline { check_id } => {
                out = out
                    .check(check_id, CheckPhase::Before, false)
                    .reproduction_command(check_id, "true")
            }
            a7gent::plan::Gate::ReproductionChanged { check_id } => {
                out = out.check(check_id, CheckPhase::Before, false).check(
                    check_id,
                    CheckPhase::After,
                    true,
                )
            }
            a7gent::plan::Gate::AgentReview { reviewer_role } => {
                out = out.review(reviewer_role, Verdict::Pass)
            }
            a7gent::plan::Gate::HumanApproval => {}
        }
    }
    out
}

impl Executor for DemoExecutor {
    fn execute_task(
        &mut self,
        task: &TaskSpec,
        upstream: &[a7gent::executor::UpstreamInput],
        sink: &mut dyn a7gent::runtime::ProcessSink,
    ) -> Result<TaskOutcome, a7gent::executor::ExecError> {
        self.inner.execute_task(task, upstream, sink)
    }
}

struct CliFactory {
    cwd: String,
    claude: bool,
    real: bool,
}

fn cli_executor(cwd: &str, claude: bool, real: bool) -> Box<dyn Executor + Send> {
    if claude {
        Box::new(a7gent::runtime::claude_exec::ClaudeExecExecutor::new(cwd))
    } else if real {
        Box::new(a7gent::runtime::codex_exec::CodexExecExecutor::new(cwd))
    } else {
        Box::new(ScriptedExecutor::new())
    }
}

impl a7gent::executor::ExecutorFactory for CliFactory {
    fn create(&self, _task: &TaskSpec) -> Box<dyn Executor + Send> {
        cli_executor(&self.cwd, self.claude, self.real)
    }
}

struct CliSink;

impl ProcessSink for CliSink {
    fn on_event(&mut self, _task_id: TaskId, event: &ProcessEvent) {
        println!("    · {}", event.summary);
    }
}

fn print_timeline(store: &Store, run: RunId) {
    println!("\n时间线:");
    for event in store.events(run).unwrap_or_default() {
        let payload = if event.payload == serde_json::json!({}) {
            String::new()
        } else {
            format!(" {}", event.payload)
        };
        println!(
            "  #{:<3} {:<22} {}{}",
            event.sequence, event.kind, event.actor, payload
        );
    }
}

fn print_tasks(store: &Store, plan: &a7gent::plan::Plan, run: RunId) {
    println!("\n任务:");
    for task in &plan.tasks {
        let state = store
            .task_state(run, task.id)
            .ok()
            .flatten()
            .unwrap_or(TaskState::Pending);
        let evidence = store.evidence(run, task.id).unwrap_or_default();
        println!(
            "  [{:<10}] {:<12} {:<8} 产物 {} / 检查 {} / 评审 {}",
            format!("{state:?}"),
            task.title,
            task.role,
            evidence.artifacts.len(),
            evidence.checks.len(),
            evidence.reviews.len(),
        );
    }
}

fn print_plan(plan: &a7gent::plan::Plan) {
    println!("Workflow {} v{}", plan.workflow, plan.workflow_version);
    println!("目标: {}", plan.objective);
    println!("任务:");
    for task in &plan.tasks {
        let mut line = format!("  - {} [{}]", task.title, task.role);
        match &task.kind {
            a7gent::plan::TaskKind::Agent => {}
            a7gent::plan::TaskKind::Script { body, .. } => {
                line.push_str(&format!("  (脚本: {body})"));
            }
        }
        if !task.checks.is_empty() {
            let checks = task
                .checks
                .iter()
                .map(|check| check.command.as_str())
                .collect::<Vec<_>>()
                .join("; ");
            line.push_str(&format!("  (检查: {checks})"));
        }
        println!("{line}");
    }
}

fn usage() -> ExitCode {
    eprintln!("用法:");
    eprintln!("  a7gent run <template> \"<objective>\" [选项]");
    eprintln!("  a7gent run --plan <file> [选项]");
    eprintln!("  a7gent resume <run_id> --db <path> [选项]");
    eprintln!("  a7gent show <run_id> --db <path>");
    eprintln!("  a7gent serve [--bind <addr>] [--db <path>] [--allow-remote-writes]");
    eprintln!("  a7gent serve --worker --db <path> --run <id> [--name <label>]");
    eprintln!();
    eprintln!("run 选项:");
    eprintln!("  --yes                确认执行（默认只打印计划，不执行）");
    eprintln!("  --approve            自动放行人工门禁（不再兼验收）");
    eprintln!("  --accept             到达待验收后执行最终验收");
    eprintln!("  --real --cwd <path>  用真实 Codex 执行（默认演示执行器）");
    eprintln!("  --claude --cwd <path> 用真实 Claude Code 执行");
    eprintln!("  --parallel <n>       并行执行（默认 1，即串行）");
    eprintln!("  --task-timeout <秒>  每个任务的整体执行时限（默认 1800）");
    eprintln!("  --db <path>          持久化到该数据库（默认内存，resume 必须 --db）");
    eprintln!();
    eprintln!("可用模板: investigation | bug-fix | feature");
    ExitCode::from(2)
}

#[derive(Default)]
struct RunOptions {
    plan_file: Option<PathBuf>,
    template: Option<String>,
    objective: Option<String>,
    yes: bool,
    approve: bool,
    accept: bool,
    real: bool,
    claude: bool,
    parallel: usize,
    task_timeout: Option<u64>,
    cwd: Option<PathBuf>,
    db: Option<PathBuf>,
}

fn has(args: &[String], name: &str) -> bool {
    args.iter().any(|arg| arg == name)
}

fn value(args: &[String], name: &str) -> Option<String> {
    args.iter()
        .position(|arg| arg == name)
        .and_then(|i| args.get(i + 1))
        .cloned()
}

fn positive_u64(args: &[String], name: &str) -> Result<Option<u64>, String> {
    if !has(args, name) {
        return Ok(None);
    }
    let raw = value(args, name).ok_or_else(|| format!("{name} 缺少参数；应为正整数"))?;
    let parsed = raw
        .parse::<u64>()
        .map_err(|_| format!("{name} 的值“{raw}”不合法；应为正整数"))?;
    if parsed == 0 {
        return Err(format!("{name} 的值“{raw}”不合法；应为正整数"));
    }
    Ok(Some(parsed))
}

fn parse_run_args(args: &[String]) -> Result<RunOptions, String> {
    let mut options = RunOptions {
        yes: has(args, "--yes"),
        approve: has(args, "--approve"),
        accept: has(args, "--accept"),
        real: has(args, "--real"),
        claude: has(args, "--claude"),
        parallel: positive_u64(args, "--parallel")?
            .map(|n| n as usize)
            .unwrap_or(1),
        task_timeout: positive_u64(args, "--task-timeout")?,
        plan_file: value(args, "--plan").map(PathBuf::from),
        cwd: value(args, "--cwd").map(PathBuf::from),
        db: value(args, "--db").map(PathBuf::from),
        ..Default::default()
    };

    let mut positional = Vec::new();
    let mut index = 0;
    while index < args.len() {
        if args[index].starts_with("--") {
            index += match args[index].as_str() {
                "--plan" | "--cwd" | "--db" | "--parallel" | "--task-timeout" => 2,
                _ => 1,
            };
            continue;
        }
        positional.push(args[index].clone());
        index += 1;
    }
    if options.plan_file.is_none() {
        options.template = positional.first().cloned();
        options.objective = positional.get(1).cloned();
    }
    Ok(options)
}

fn canonical_workspace(path: Option<&Path>) -> Result<PathBuf, String> {
    let path = path.unwrap_or_else(|| Path::new("."));
    path.canonicalize()
        .map_err(|e| format!("工作目录 `{}` 无法规范化: {e}", path.display()))
}

fn deadline_millis_for(plan: &a7gent::plan::Plan) -> i64 {
    a7gent::engine::now_millis().saturating_add(plan.tasks.iter().fold(0_i64, |acc, task| {
        acc.saturating_add(task.timeout_secs.saturating_mul(1_000) as i64)
    }))
}

fn plan_from_file(path: &Path) -> Result<(a7gent::plan::Plan, String), String> {
    let text = std::fs::read_to_string(path)
        .map_err(|e| format!("无法读取计划文件 `{}`: {e}", path.display()))?;
    let plan: a7gent::plan::Plan =
        serde_json::from_str(&text).map_err(|e| format!("计划文件 JSON 不合法: {e}"))?;
    plan.validate()
        .map_err(|e| format!("计划文件不合法: {e}"))?;
    Ok((plan, text))
}

fn print_risky_plan(text: &str) {
    let annotated = a7gent::risk::annotate_plan_text(text);
    print!("{annotated}");
}

fn open_run_store(path: Option<&Path>) -> Result<Store, String> {
    match path {
        Some(path) => Store::open(path).map_err(|e| format!("打开存储失败: {e}")),
        None => Store::open_in_memory().map_err(|e| format!("打开内存存储失败: {e}")),
    }
}

struct DriveOptions {
    approve: bool,
    accept: bool,
    parallel: usize,
    real: bool,
    claude: bool,
    cwd: PathBuf,
    approve_plan: bool,
    continuous: bool,
}

fn drive_supervisor(
    supervisor: &mut RunSupervisor,
    plan: &a7gent::plan::Plan,
    options: &DriveOptions,
) -> Result<Option<RunState>, String> {
    let mut sink = CliSink;
    let max_rounds = 512usize;
    let ttl = lease_ttl_for_plan(plan);
    let mut approve_plan = options.approve_plan;
    supervisor
        .acquire(ttl)
        .map_err(|e| format!("获取执行租约失败: {e}"))?;
    supervisor
        .recover_for_resume(a7gent::engine::now_millis())
        .map_err(|e| format!("续跑恢复失败: {e}"))?;
    let mut awaiting = {
        let engine = supervisor
            .engine()
            .map_err(|e| format!("初始化引擎失败: {e}"))?;
        engine
            .awaiting_tasks()
            .map_err(|e| format!("读取人工门禁失败: {e}"))?
    };

    loop {
        // D5/D6 常驻 owner：每轮先应用已接受的 pause/wake，再重读 awaiting。
        // HTTP approve/accept/wake 可能已改变状态，之前拦在人工门禁的轮询不能
        // 只依赖启动时的那份 awaiting 快照。
        if options.continuous {
            let run_id = supervisor.run_id();
            a7gent::control::apply_pending(supervisor.store_mut(), run_id)
                .map_err(|e| format!("应用控制命令失败: {e}"))?;
            awaiting = {
                let engine = supervisor
                    .engine()
                    .map_err(|e| format!("初始化引擎失败: {e}"))?;
                engine
                    .awaiting_tasks()
                    .map_err(|e| format!("读取人工门禁失败: {e}"))?
            };
            let state = supervisor
                .store()
                .run_state(supervisor.run_id())
                .map_err(|e| format!("读取状态失败: {e}"))?
                .ok_or_else(|| "run 不存在".to_string())?;
            if state.is_terminal() {
                break;
            }
            // `--approve` 在常驻态轮询时兜底放行：HTTP approve 与 worker 自身的
            // `--approve` 都能驱动原 Run 续跑，不新建替代 Run。
            if !awaiting.is_empty() && options.approve {
                let mut engine = supervisor
                    .engine()
                    .map_err(|e| format!("初始化引擎失败: {e}"))?;
                for id in awaiting.clone() {
                    if let Err(e) = engine.approve(id) {
                        return Err(format!("放行 {id} 失败: {e}"));
                    }
                    println!("已放行人工门禁: {id}");
                }
                awaiting.clear();
                continue;
            }
            // 只有可派发态才驱动；Paused/Reviewing/Blocked 等空闲态等待控制命令，
            // 避免无进展时忙等（lease 仍有 TTL 覆盖，按期续租即可）。
            let idle =
                !matches!(state, RunState::Ready | RunState::Running) || !awaiting.is_empty();
            if idle {
                if options.accept && state == RunState::Reviewing {
                    let mut engine = supervisor
                        .engine()
                        .map_err(|e| format!("初始化引擎失败: {e}"))?;
                    if let Err(e) = engine.accept() {
                        println!("未执行验收: {e}");
                    }
                }
                std::thread::sleep(std::time::Duration::from_millis(100));
                supervisor
                    .renew(ttl)
                    .map_err(|e| format!("续租失败（已停止推进）: {e}"))?;
                continue;
            }
        }

        if awaiting.is_empty() {
            let reports = {
                let mut engine = supervisor
                    .engine()
                    .map_err(|e| format!("初始化引擎失败: {e}"))?;
                engine = engine.with_workspace(&options.cwd);
                if approve_plan {
                    engine
                        .approve_plan()
                        .map_err(|e| format!("批准计划失败: {e}"))?;
                    approve_plan = false;
                }
                if options.real || options.claude {
                    let factory = CliFactory {
                        cwd: options.cwd.to_string_lossy().into_owned(),
                        claude: options.claude,
                        real: options.real,
                    };
                    if options.parallel > 1 {
                        drive_parallel_with_sink(
                            &mut engine,
                            &factory,
                            &mut sink,
                            options.parallel,
                            max_rounds,
                            Some(ttl),
                        )
                        .map_err(|e| format!("运行失败: {e}"))?
                    } else {
                        let mut exec = cli_executor(
                            &options.cwd.to_string_lossy(),
                            options.claude,
                            options.real,
                        );
                        drive_with_sink(
                            &mut engine,
                            exec.as_mut(),
                            &mut sink,
                            max_rounds,
                            Some(ttl),
                        )
                        .map_err(|e| format!("运行失败: {e}"))?
                    }
                } else {
                    let mut exec = DemoExecutor::for_plan(plan);
                    drive_with_sink(&mut engine, &mut exec, &mut sink, max_rounds, Some(ttl))
                        .map_err(|e| format!("运行失败: {e}"))?
                }
            };

            let report = reports
                .last()
                .ok_or_else(|| "推进失败：没有产生任何报告".to_string())?;

            supervisor
                .renew(ttl)
                .map_err(|e| format!("续租失败（已停止推进）: {e}"))?;

            for id in &report.awaiting_human {
                if !awaiting.contains(id) {
                    awaiting.push(*id);
                }
            }
            // 常驻模式：本轮推进完回到循环顶部，重新应用控制命令并读状态；终态
            // 在下一轮顶部退出。
            if options.continuous {
                continue;
            }
            if !options.approve || awaiting.is_empty() {
                break;
            }
        }

        if options.approve {
            let mut engine = supervisor
                .engine()
                .map_err(|e| format!("初始化引擎失败: {e}"))?;
            for id in awaiting.clone() {
                if let Err(e) = engine.approve(id) {
                    return Err(format!("放行 {id} 失败: {e}"));
                }
                println!("已放行人工门禁: {id}");
            }
            awaiting.clear();
            continue;
        }

        if options.continuous {
            std::thread::sleep(std::time::Duration::from_millis(100));
            supervisor
                .renew(ttl)
                .map_err(|e| format!("续租失败（已停止推进）: {e}"))?;
            continue;
        }
        break;
    }

    if options.accept && !options.continuous {
        let mut engine = supervisor
            .engine()
            .map_err(|e| format!("初始化引擎失败: {e}"))?;
        if let Err(e) = engine.accept() {
            println!("未执行验收: {e}");
        }
    }
    let state = supervisor
        .store()
        .run_state(supervisor.run_id())
        .map_err(|e| format!("读取状态失败: {e}"))?;
    Ok(state)
}

fn execute_plan(
    mut store: Store,
    plan: a7gent::plan::Plan,
    workspace: PathBuf,
    checks: Option<a7gent::checks::ChecksConfig>,
    options: &RunOptions,
) -> Result<RunId, String> {
    let run = RunId::new();
    let runtime_snapshot = RuntimeSnapshot {
        provider: if options.claude {
            "claude"
        } else if options.real {
            "codex"
        } else {
            "demo"
        }
        .into(),
        supports_mailbox: false,
        supports_cancel: options.real || options.claude,
        checks_cfg_hash: checks.as_ref().map(|c| c.hash()).unwrap_or_default(),
        checks,
    };
    store
        .create_run_with_config(
            run,
            &plan,
            RunState::Draft,
            Some(&workspace),
            Some(&runtime_snapshot),
            Some(deadline_millis_for(&plan)),
        )
        .map_err(|e| format!("创建 run 失败: {e}"))?;
    if options.db.is_none() {
        println!("持久化: 内存（此 Run 无法 resume；用 --db 保留）");
    }

    let _lock =
        WorkspaceLock::acquire(&plan, &workspace).map_err(|e| format!("工作区锁获取失败: {e}"))?;

    let mut supervisor = RunSupervisor::new(store, run, format!("cli-{}", std::process::id()));
    let drive_options = DriveOptions {
        approve: options.approve,
        accept: options.accept,
        parallel: options.parallel,
        real: options.real,
        claude: options.claude,
        cwd: workspace.clone(),
        approve_plan: true,
        continuous: false,
    };
    let final_state = drive_supervisor(&mut supervisor, &plan, &drive_options)?;

    println!("Run {run}");
    println!("目标: {}", plan.objective);
    print_tasks(supervisor.store(), &plan, run);
    print_timeline(supervisor.store(), run);

    match final_state {
        Some(RunState::Accepted) => {
            println!("\n结果: 已验收");
        }
        Some(RunState::Blocked) => {
            println!("\n结果: 等待确认（未完成）");
            if !options.approve {
                println!("（加 --approve 自动放行；加 --accept 做最终验收）");
            }
        }
        Some(RunState::Failed) => {
            println!("\n结果: Failed");
        }
        Some(state) => println!("\n结果: {state:?}"),
        None => println!("\n结果: 未知"),
    }
    Ok(run)
}

fn resume_run(run_id_str: &str, args: &[String]) -> Result<(), String> {
    if !has(args, "--db") {
        return Err("resume 必须提供 --db <path>，内存库无法跨进程续跑".into());
    }
    if has(args, "--plan") {
        return Err("resume 不接受 --plan".into());
    }
    let run_id: RunId = run_id_str
        .parse()
        .map_err(|e| format!("run id 不合法: {e}"))?;
    let db = value(args, "--db").map(PathBuf::from).expect("--db");
    let approve = has(args, "--approve");
    let accept = has(args, "--accept");
    let yes = has(args, "--yes");
    let mut parallel = 1usize;
    if let Some(raw) = value(args, "--parallel") {
        parallel = raw
            .parse::<usize>()
            .map_err(|_| format!("--parallel 的值“{raw}”不合法"))?;
    }
    let real = has(args, "--real");
    let claude = has(args, "--claude");
    let requested_provider = if claude {
        Some("claude")
    } else if real {
        Some("codex")
    } else {
        None
    };

    let store = Store::open(&db).map_err(|e| format!("打开存储失败: {e}"))?;
    let mut supervisor = RunSupervisor::new(store, run_id, format!("cli-{}", std::process::id()));
    let config = supervisor
        .load_config()
        .map_err(|e| format!("读取执行配置失败: {e}"))?;
    let plan = supervisor
        .load_plan()
        .map_err(|e| format!("读取计划失败: {e}"))?;
    if let Some(provider) = requested_provider {
        a7gent::supervisor::ensure_provider_matches(&config, provider)
            .map_err(|e| format!("provider 不匹配: {e}"))?;
    }
    let provider = requested_provider.unwrap_or(config.runtime_snapshot.provider.as_str());
    let drive_options = DriveOptions {
        approve,
        accept,
        parallel,
        real: provider == "codex",
        claude: provider == "claude",
        cwd: config.workspace.clone(),
        approve_plan: false,
        continuous: false,
    };

    let _lock = WorkspaceLock::acquire(&plan, &config.workspace)
        .map_err(|e| format!("工作区锁获取失败: {e}"))?;
    if !yes && !approve && !accept {
        println!("Run {run_id}");
        print_tasks(supervisor.store(), &plan, run_id);
        print_timeline(supervisor.store(), run_id);
        return Err("resume 会推进执行；请加 --yes（可配 --approve/--accept）".into());
    }

    let final_state = drive_supervisor(&mut supervisor, &plan, &drive_options)?;
    println!("Run {run_id}");
    print_tasks(supervisor.store(), &plan, run_id);
    print_timeline(supervisor.store(), run_id);
    match final_state {
        Some(RunState::Accepted) => println!("\n结果: 已验收"),
        Some(RunState::Blocked) => println!("\n结果: 等待确认（未完成）"),
        Some(RunState::Failed) => println!("\n结果: Failed"),
        Some(state) => println!("\n结果: {state:?}"),
        None => println!("\n结果: 未知"),
    }
    Ok(())
}

fn show_run(run_id_str: &str, args: &[String]) -> Result<(), String> {
    let db = value(args, "--db")
        .ok_or_else(|| "show 需要 --db <path>（当前没有内存 Show 路径）".to_string())?;
    let run_id: RunId = run_id_str
        .parse()
        .map_err(|e| format!("run id 不合法: {e}"))?;
    let store = Store::open(&db).map_err(|e| format!("打开存储失败: {e}"))?;
    let plan = store
        .load_plan(run_id)
        .map_err(|e| format!("读取 run 失败: {e}"))?;
    let Some(plan) = plan else {
        return Err(format!("run {run_id} 不存在"));
    };
    let state = store.run_state(run_id).map_err(|e| e.to_string())?;
    println!("Run {run_id}");
    if store.needs_config(run_id).map_err(|e| e.to_string())? {
        println!("配置: 需要补配置（缺 workspace/runtime_snapshot）");
    } else {
        let workspace = store.run_workspace(run_id).map_err(|e| e.to_string())?;
        let snapshot = store
            .run_runtime_snapshot(run_id)
            .map_err(|e| e.to_string())?;
        let deadline = store.run_deadline(run_id).map_err(|e| e.to_string())?;
        println!(
            "配置: workspace={} provider={:?} deadline={:?} 状态={:?}",
            workspace
                .map(|p| p.to_string_lossy().into_owned())
                .unwrap_or_else(|| "无".into()),
            snapshot.map(|s| s.provider),
            deadline,
            state,
        );
    }
    print_tasks(&store, &plan, run_id);
    print_timeline(&store, run_id);
    Ok(())
}

fn serve(args: &[String]) -> ExitCode {
    if has(args, "--worker") {
        return match serve_worker(args) {
            Ok(()) => ExitCode::SUCCESS,
            Err(e) => {
                eprintln!("worker 启动失败: {e}");
                ExitCode::FAILURE
            }
        };
    }
    let bind = value(args, "--bind").unwrap_or_else(|| "127.0.0.1:7777".to_string());
    let db = value(args, "--db").unwrap_or_else(|| "a7gent.db".to_string());
    let shutdown = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let allow_remote_writes = has(args, "--allow-remote-writes");
    let config = a7gent::server::ServerConfig {
        bind,
        db_path: PathBuf::from(db),
        allow_remote_writes,
    };
    println!("按 Ctrl-C 停止");
    match a7gent::server::serve(config, shutdown) {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("服务启动失败: {e}");
            ExitCode::FAILURE
        }
    }
}

/// 常驻 owner：以稳定 device id 持有租约并推进指定 Run（D6）。
///
/// 与 `resume` 共用 `RunSupervisor` + `WorkspaceLock`；启动顺序为
/// `读配置 → WorkspaceLock → acquire_lease → recover_for_resume → 驱动`。
/// 不新建 Run——recover 语义负责接住遗留的 Running 任务。
fn serve_worker(args: &[String]) -> Result<(), String> {
    let db = value(args, "--db")
        .map(PathBuf::from)
        .ok_or_else(|| "serve --worker 需要 --db <path>".to_string())?;
    let run_id: RunId = value(args, "--run")
        .ok_or_else(|| "serve --worker 需要 --run <id>（队列调度留 M15'）".to_string())?
        .parse()
        .map_err(|e| format!("run id 不合法: {e}"))?;
    let name = value(args, "--name").unwrap_or_else(|| "worker".to_string());
    let approve = has(args, "--approve");
    let accept = has(args, "--accept");
    let parallel = value(args, "--parallel")
        .map(|raw| {
            raw.parse::<usize>()
                .map_err(|_| format!("--parallel 的值“{raw}”不合法"))
        })
        .transpose()?
        .unwrap_or(1);

    let identity = a7gent::fleet::load_or_create_device_identity(&name)
        .map_err(|e| format!("读取/创建设备身份失败: {e}"))?;
    let mut store = Store::open(&db).map_err(|e| format!("打开存储失败: {e}"))?;
    let device = a7gent::fleet::register_device_by_id(&mut store, &identity)
        .map_err(|e| format!("注册设备失败: {e}"))?;
    a7gent::fleet::bind_run_to_device(&mut store, run_id, &device.id)
        .map_err(|e| format!("绑定设备失败: {e}"))?;

    let mut supervisor = RunSupervisor::new(store, run_id, device.id.clone());
    let config = supervisor
        .load_config()
        .map_err(|e| format!("读取执行配置失败: {e}"))?;
    let plan = supervisor
        .load_plan()
        .map_err(|e| format!("读取计划失败: {e}"))?;
    let provider = config.runtime_snapshot.provider.as_str();
    let drive_options = DriveOptions {
        approve,
        accept,
        parallel,
        real: provider == "codex",
        claude: provider == "claude",
        cwd: config.workspace.clone(),
        approve_plan: false,
        continuous: true,
    };

    let _lock = WorkspaceLock::acquire(&plan, &config.workspace)
        .map_err(|e| format!("工作区锁获取失败: {e}"))?;
    println!("worker {}({}) 接管 Run {run_id}", device.name, device.id);
    let final_state = drive_supervisor(&mut supervisor, &plan, &drive_options)?;
    println!("Run {run_id}");
    print_tasks(supervisor.store(), &plan, run_id);
    print_timeline(supervisor.store(), run_id);
    match final_state {
        Some(RunState::Accepted) => println!("\n结果: 已验收"),
        Some(RunState::Blocked) => println!("\n结果: 等待确认（未完成）"),
        Some(RunState::Failed) => println!("\n结果: Failed"),
        Some(state) => println!("\n结果: {state:?}"),
        None => println!("\n结果: 未知"),
    }
    Ok(())
}

fn run_command(args: &[String]) -> Result<(), String> {
    let options = parse_run_args(args)?;
    let workspace = canonical_workspace(options.cwd.as_deref())?;
    let (plan, checks) = if let Some(path) = &options.plan_file {
        let (mut plan, text) = plan_from_file(path)?;
        if let Some(secs) = options.task_timeout {
            for task in &mut plan.tasks {
                task.timeout_secs = secs;
            }
        }
        let hits = a7gent::risk::scan_plan(&plan);
        if !hits.is_empty() {
            println!("危险命令检测命中:");
            for hit in &hits {
                println!("  - {}: {}", hit.rule, hit.detail);
            }
            print_risky_plan(&text);
            if !options.yes {
                return Err("计划含危险命令，已拒绝执行；确认风险后加 --yes 放行".into());
            }
        } else {
            print_risky_plan(&text);
            if !options.yes {
                println!("\n（未执行；加 --yes 执行此计划）");
                return Ok(());
            }
        }
        (plan, None)
    } else {
        let (Some(template), Some(objective)) = (&options.template, &options.objective) else {
            return Err("run 需要 <template> 与 <objective>，或使用 --plan <file>".into());
        };
        // D9/F-3：feature 的项目检查由 workspace 的 checks.cfg 提供，不默认 Cargo。
        let (mut plan, checks) = if template == "feature" {
            let loaded = a7gent::checks::load(&workspace)
                .map_err(|e| format!("加载项目检查配置失败: {e}"))?;
            let Some(config) = loaded else {
                return Err(
                    "run feature 需要项目检查配置：请在 workspace 放一个 checks.cfg，\
                     或改用 --plan 自定义计划"
                        .to_string(),
                );
            };
            if let Some((phase, command, hit)) = config.scan_dangerous() {
                return Err(format!("检查配置 {phase} 命令 {command} {hit}"));
            }
            let plan = workflow::feature_with_checks(objective, Some(&config))?;
            (plan, Some(config))
        } else {
            let Some(plan) = workflow::by_name(template, objective) else {
                return Err(format!("未知模板: {template}"));
            };
            (plan, None)
        };
        if let Some(secs) = options.task_timeout {
            for task in &mut plan.tasks {
                task.timeout_secs = secs;
            }
        }
        plan.validate()
            .map_err(|e| format!("模板生成的计划不合法: {e}"))?;
        print_plan(&plan);
        if !options.yes {
            println!("\n（未执行；加 --yes 执行此计划）");
            return Ok(());
        }
        (plan, checks)
    };

    let store = open_run_store(options.db.as_deref())?;
    if let Some(path) = &options.db {
        println!("持久化: {}", path.display());
    }
    execute_plan(store, plan, workspace, checks, &options)?;
    Ok(())
}

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let Some(command) = args.first().map(String::as_str) else {
        return usage();
    };
    let rest = &args[1..];

    let result = match command {
        "serve" => return serve(rest),
        "run" => run_command(rest),
        "resume" => {
            let Some(id) = rest.first() else {
                return usage();
            };
            resume_run(id, &rest[1..])
        }
        "show" => {
            let Some(id) = rest.first() else {
                return usage();
            };
            show_run(id, &rest[1..])
        }
        _ => return usage(),
    };

    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("错误: {e}");
            ExitCode::FAILURE
        }
    }
}
