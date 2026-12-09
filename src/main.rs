//! 最小 CLI：跑一个模板、打印状态迁移时间线、放行人工验收。
//!
//! 用法：
//!   a7gent run <template> "<objective>"
//!   a7gent run bug-fix "修滚动抖动" --approve
//!
//! 现阶段执行器是脚本化的演示执行器，用来证明调度与门禁链路真的在跑。

use a7gent::domain::{CheckPhase, RunId, RunState, TaskId, TaskState, Verdict};
use a7gent::engine::{drive_parallel_with_sink, drive_with_sink, Engine};
use a7gent::executor::{outcome, Executor, ScriptedExecutor, TaskOutcome};
use a7gent::plan::TaskSpec;
use a7gent::runtime::{ProcessEvent, ProcessSink};
use a7gent::store::{RuntimeSnapshot, Store};
use a7gent::workflow;
use std::collections::BTreeMap;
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
        _upstream: &[a7gent::executor::UpstreamInput],
        _sink: &mut dyn a7gent::runtime::ProcessSink,
    ) -> Result<TaskOutcome, a7gent::executor::ExecError> {
        self.inner.execute_task(task, _upstream, _sink)
    }
}

struct CliFactory {
    cwd: String,
    claude: bool,
    real: bool,
}

impl a7gent::executor::ExecutorFactory for CliFactory {
    fn create(&self) -> Box<dyn Executor + Send> {
        if self.claude {
            Box::new(a7gent::runtime::claude_exec::ClaudeExecExecutor::new(
                &self.cwd,
            ))
        } else if self.real {
            Box::new(a7gent::runtime::codex_exec::CodexExecExecutor::new(
                &self.cwd,
            ))
        } else {
            Box::new(ScriptedExecutor::new())
        }
    }
}

/// 实时把执行过程打印成人读的一行，而不是原始 JSON。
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

fn usage() -> ExitCode {
    eprintln!("用法:");
    eprintln!("  a7gent run <template> \"<objective>\" [选项]");
    eprintln!("  a7gent serve [--bind <addr>] [--db <path>] [--allow-remote-writes]");
    eprintln!();
    eprintln!("run 选项:");
    eprintln!("  --approve            自动放行人工门禁并验收");
    eprintln!("  --real --cwd <path>  用真实 Codex 执行（默认演示执行器）");
    eprintln!("  --claude --cwd <path> 用真实 Claude Code 执行");
    eprintln!("  --parallel <n>       并行执行（默认 1，即串行）");
    eprintln!("  --task-timeout <秒>  每个任务的整体执行时限（默认 1800；串行与并行均生效）");
    eprintln!("  --db <path>          持久化到该数据库（默认内存，仅本次有效）");
    eprintln!();
    eprintln!("可用模板: investigation | bug-fix | feature");
    ExitCode::from(2)
}

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();

    // 子命令：事件流服务
    if args.first().map(String::as_str) == Some("serve") {
        let bind = args
            .iter()
            .position(|a| a == "--bind")
            .and_then(|i| args.get(i + 1))
            .cloned()
            .unwrap_or_else(|| "127.0.0.1:7777".to_string());
        let db = args
            .iter()
            .position(|a| a == "--db")
            .and_then(|i| args.get(i + 1))
            .cloned()
            .unwrap_or_else(|| "a7gent.db".to_string());
        let shutdown = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let allow_remote_writes = args.iter().any(|a| a == "--allow-remote-writes");
        let config = a7gent::server::ServerConfig {
            bind,
            db_path: std::path::PathBuf::from(db),
            allow_remote_writes,
        };
        println!("按 Ctrl-C 停止");
        return match a7gent::server::serve(config, shutdown) {
            Ok(()) => ExitCode::SUCCESS,
            Err(e) => {
                eprintln!("服务启动失败: {e}");
                ExitCode::FAILURE
            }
        };
    }

    if args.len() < 3 || args[0] != "run" {
        return usage();
    }
    let template = &args[1];
    let objective = &args[2];
    let auto_approve = args.iter().any(|a| a == "--approve");
    let real = args.iter().any(|a| a == "--real");
    let claude = args.iter().any(|a| a == "--claude");
    let task_timeout = if let Some(index) = args.iter().position(|a| a == "--task-timeout") {
        let value = args.get(index + 1);
        let Some(value) = value else {
            eprintln!("--task-timeout 缺少参数；应为正整数秒");
            return ExitCode::FAILURE;
        };
        let Ok(secs) = value.parse::<u64>() else {
            eprintln!("--task-timeout 的值“{value}”不合法；应为正整数秒");
            return ExitCode::FAILURE;
        };
        if secs == 0 {
            eprintln!("--task-timeout 的值“{value}”不合法；应为正整数秒");
            return ExitCode::FAILURE;
        }
        Some(secs)
    } else {
        None
    };
    let cwd = args
        .iter()
        .position(|a| a == "--cwd")
        .and_then(|i| args.get(i + 1))
        .cloned();
    let configured_workspace = match cwd.as_deref() {
        Some(path) => match std::path::Path::new(path).canonicalize() {
            Ok(path) => Some(path),
            Err(e) => {
                eprintln!("工作目录 `{path}` 无法规范化: {e}");
                return ExitCode::FAILURE;
            }
        },
        None => None,
    };

    let Some(mut plan) = workflow::by_name(template, objective) else {
        eprintln!("未知模板: {template}");
        return usage();
    };
    if let Some(secs) = task_timeout {
        for task in &mut plan.tasks {
            task.timeout_secs = secs;
        }
    }
    if let Err(e) = plan.validate() {
        eprintln!("模板生成的计划不合法: {e}");
        return ExitCode::FAILURE;
    }

    let db_path = args
        .iter()
        .position(|a| a == "--db")
        .and_then(|i| args.get(i + 1))
        .cloned();
    let deadline_millis = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
        .saturating_add(plan.tasks.iter().fold(0_i64, |acc, task| {
            acc.saturating_add(task.timeout_secs as i64 * 1_000)
        }));
    let store = match &db_path {
        Some(path) => {
            println!("持久化: {path}");
            Store::open(path)
        }
        None => {
            println!("持久化: 内存（本次运行结束后丢弃；用 --db 保留以便订阅）");
            Store::open_in_memory()
        }
    };
    let mut store = match store {
        Ok(s) => s,
        Err(e) => {
            eprintln!("打开存储失败: {e}");
            return ExitCode::FAILURE;
        }
    };
    let run = RunId::new();
    let runtime_snapshot = RuntimeSnapshot {
        provider: if claude {
            "claude"
        } else if real {
            "codex"
        } else {
            "demo"
        }
        .into(),
        supports_mailbox: false,
        supports_cancel: real || claude,
    };
    if let Err(e) = store.create_run_with_config(
        run,
        &plan,
        RunState::Draft,
        configured_workspace.as_deref(),
        Some(&runtime_snapshot),
        Some(deadline_millis),
    ) {
        eprintln!("创建 run 失败: {e}");
        return ExitCode::FAILURE;
    }

    println!("Run {run}");
    println!("Workflow {} v{}", plan.workflow, plan.workflow_version);
    println!("目标: {objective}");

    let mut parallel: usize = args
        .iter()
        .position(|a| a == "--parallel")
        .and_then(|i| args.get(i + 1))
        .and_then(|v| v.parse().ok())
        .unwrap_or(1);
    if !real && !claude && parallel > 1 {
        println!("演示执行器不支持并行，已回退串行");
        parallel = 1;
    }

    let mut real_exec;
    let mut claude_exec;
    let mut demo_exec;
    let exec: &mut dyn Executor = if real || claude {
        let path = cwd.clone().unwrap_or_else(|| ".".to_string());
        if !std::path::Path::new(&path).is_dir() {
            eprintln!("工作目录不存在: {path}");
            return ExitCode::FAILURE;
        }
        if claude {
            println!("执行器: 真实 Claude Code（{}）", path);
            claude_exec = a7gent::runtime::claude_exec::ClaudeExecExecutor::new(&path);
            &mut claude_exec
        } else {
            println!("执行器: 真实 Codex（{}）", path);
            real_exec = a7gent::runtime::codex_exec::CodexExecExecutor::new(&path);
            &mut real_exec
        }
    } else {
        println!("执行器: 演示（模拟证据，不调用真实 Agent）");
        demo_exec = DemoExecutor::for_plan(&plan);
        &mut demo_exec
    };
    let factory = CliFactory {
        cwd: cwd.clone().unwrap_or_else(|| ".".to_string()),
        claude,
        real,
    };
    let mut awaiting: Vec<TaskId> = Vec::new();
    let final_state = {
        // CLI 是接管执行的路径：恢复上一个进程遗留的 Running 任务。
        let workspace = cwd.clone().unwrap_or_else(|| ".".to_string());
        let owner = format!("cli-{}", std::process::id());
        let engine = match Engine::recover_stale(&mut store, run, Some(&owner)) {
            Ok(e) => e,
            Err(e) => {
                eprintln!("初始化引擎失败: {e}");
                return ExitCode::FAILURE;
            }
        };

        let mut engine = engine.with_workspace(&workspace);
        if let Some(path) = &db_path {
            engine = engine.with_cancellation_db(path);
        }
        if let Err(e) = engine.approve_plan() {
            eprintln!("批准计划失败: {e}");
            return ExitCode::FAILURE;
        }
        println!("已批准计划，开始执行");

        let mut sink = CliSink;
        loop {
            let reports = if parallel > 1 {
                match drive_parallel_with_sink(&mut engine, &factory, &mut sink, parallel, 32) {
                    Err(e) => {
                        eprintln!("运行失败: {e}");
                        return ExitCode::FAILURE;
                    }
                    Ok(reports) => reports,
                }
            } else {
                match drive_with_sink(&mut engine, exec, &mut sink, 32) {
                    Ok(r) => r,
                    Err(e) => {
                        eprintln!("运行失败: {e}");
                        return ExitCode::FAILURE;
                    }
                }
            };
            awaiting.clear();
            for report in &reports {
                for id in &report.awaiting_human {
                    if !awaiting.contains(id) {
                        awaiting.push(*id);
                    }
                }
            }
            if !auto_approve || awaiting.is_empty() {
                break;
            }
            for id in awaiting.clone() {
                if let Err(e) = engine.approve(id) {
                    eprintln!("放行 {id} 失败: {e}");
                    return ExitCode::FAILURE;
                }
                println!("已放行人工门禁: {id}");
            }
        }

        if auto_approve {
            if let Err(e) = engine.accept() {
                eprintln!("验收失败: {e}");
                return ExitCode::FAILURE;
            }
            println!("已验收 run");
        }

        engine.run_state().unwrap_or(None)
    };

    if !awaiting.is_empty() && !auto_approve {
        println!("\n等待人工确认的任务:");
        for id in &awaiting {
            let task = plan.task(*id).expect("task exists");
            println!("  {id}  {}", task.title);
        }
        println!("（加 --approve 自动放行）");
    }

    print_tasks(&store, &plan, run);
    print_timeline(&store, run);

    match final_state {
        Some(RunState::Accepted) => {
            println!("\n结果: 已验收");
            ExitCode::SUCCESS
        }
        Some(RunState::Blocked) => {
            println!("\n结果: 等待确认（未完成）");
            ExitCode::from(3)
        }
        Some(state) => {
            println!("\n结果: {state:?}");
            if state == RunState::Failed {
                ExitCode::FAILURE
            } else {
                ExitCode::from(3)
            }
        }
        None => ExitCode::FAILURE,
    }
}
