//! 最小 CLI：跑一个模板、打印状态迁移时间线、放行人工验收。
//!
//! 用法：
//!   a7gent run <template> "<objective>"
//!   a7gent run bug-fix "修滚动抖动" --approve
//!
//! 现阶段执行器是脚本化的演示执行器，用来证明调度与门禁链路真的在跑。

use a7gent::domain::{CheckPhase, RunId, RunState, TaskId, TaskState, Verdict};
use a7gent::engine::{drive_with_sink, Engine};
use a7gent::executor::{outcome, Executor, ScriptedExecutor, TaskOutcome};
use a7gent::plan::TaskSpec;
use a7gent::runtime::{ProcessEvent, ProcessSink};
use a7gent::store::Store;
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
            a7gent::plan::Gate::CommandCheck { check_id } => {
                out = out.check(check_id, CheckPhase::After, true)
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
    fn execute(&mut self, task: &TaskSpec) -> Result<TaskOutcome, a7gent::executor::ExecError> {
        self.inner.execute(task)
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
    eprintln!("  a7gent run <template> \"<objective>\" [--approve]");
    eprintln!("  a7gent run <template> \"<objective>\" --real --cwd <path> [--approve]");
    eprintln!();
    eprintln!("可用模板: investigation | bug-fix | feature");
    ExitCode::from(2)
}

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.len() < 3 || args[0] != "run" {
        return usage();
    }
    let template = &args[1];
    let objective = &args[2];
    let auto_approve = args.iter().any(|a| a == "--approve");
    let real = args.iter().any(|a| a == "--real");
    let cwd = args
        .iter()
        .position(|a| a == "--cwd")
        .and_then(|i| args.get(i + 1))
        .cloned();

    let Some(plan) = workflow::by_name(template, objective) else {
        eprintln!("未知模板: {template}");
        return usage();
    };
    if let Err(e) = plan.validate() {
        eprintln!("模板生成的计划不合法: {e}");
        return ExitCode::FAILURE;
    }

    let mut store = match Store::open_in_memory() {
        Ok(s) => s,
        Err(e) => {
            eprintln!("打开存储失败: {e}");
            return ExitCode::FAILURE;
        }
    };
    let run = RunId::new();
    if let Err(e) = store.create_run(run, &plan, RunState::Draft) {
        eprintln!("创建 run 失败: {e}");
        return ExitCode::FAILURE;
    }

    println!("Run {run}");
    println!("Workflow {} v{}", plan.workflow, plan.workflow_version);
    println!("目标: {objective}");

    let mut real_exec;
    let mut demo_exec;
    let exec: &mut dyn Executor = if real {
        let path = cwd.clone().unwrap_or_else(|| ".".to_string());
        if !std::path::Path::new(&path).is_dir() {
            eprintln!("工作目录不存在: {path}");
            return ExitCode::FAILURE;
        }
        println!("执行器: 真实 codex（{}）", path);
        real_exec = a7gent::runtime::codex_exec::CodexExecExecutor::new(&path);
        &mut real_exec
    } else {
        println!("执行器: 演示（模拟证据，不调用真实 Agent）");
        demo_exec = DemoExecutor::for_plan(&plan);
        &mut demo_exec
    };
    let mut awaiting: Vec<TaskId> = Vec::new();
    let final_state = {
        let mut engine = match Engine::new(&mut store, run) {
            Ok(e) => e,
            Err(e) => {
                eprintln!("初始化引擎失败: {e}");
                return ExitCode::FAILURE;
            }
        };

        if let Err(e) = engine.approve_plan() {
            eprintln!("批准计划失败: {e}");
            return ExitCode::FAILURE;
        }
        println!("已批准计划，开始执行");

        let mut sink = CliSink;
        let reports = match drive_with_sink(&mut engine, exec, &mut sink, 32) {
            Ok(r) => r,
            Err(e) => {
                eprintln!("运行失败: {e}");
                return ExitCode::FAILURE;
            }
        };

        for report in &reports {
            awaiting.extend(report.awaiting_human.iter().copied());
        }

        if auto_approve {
            for id in &awaiting {
                if let Err(e) = engine.approve(*id) {
                    eprintln!("放行 {id} 失败: {e}");
                    return ExitCode::FAILURE;
                }
                println!("已放行人工门禁: {id}");
            }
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
