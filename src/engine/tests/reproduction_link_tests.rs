use super::*;
use crate::domain::{Access, CheckPhase, CheckSource, TaskState};
use crate::executor::{ExecError, Executor, TaskOutcome, UpstreamInput};
use crate::plan::{Gate, Plan, TaskSpec};
use crate::store::Store;

fn workspace() -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    std::process::Command::new("git")
        .args(["init", "-q"])
        .current_dir(dir.path())
        .output()
        .expect("git init");
    dir
}

struct MapFactory {
    outcomes: Vec<(String, TaskOutcome)>,
}

impl crate::executor::ExecutorFactory for MapFactory {
    fn create(&self, _task: &crate::plan::TaskSpec) -> Box<dyn Executor + Send> {
        let mut exec = crate::executor::ScriptedExecutor::new();
        for (title, outcome) in &self.outcomes {
            exec = exec.with(title, outcome.clone());
        }
        Box::new(exec)
    }
}

#[test]
fn cross_attempt_baseline_is_linked_verbatim_and_retry_does_not_duplicate() {
    struct Exec {
        repro_calls: usize,
        verify_calls: usize,
    }
    impl Executor for Exec {
        fn execute_task(
            &mut self,
            task: &TaskSpec,
            _upstream: &[UpstreamInput],
            _sink: &mut dyn crate::runtime::ProcessSink,
        ) -> Result<TaskOutcome, ExecError> {
            match task.title.as_str() {
                "repro" => {
                    self.repro_calls += 1;
                    let mut out = TaskOutcome::default();
                    if self.repro_calls > 1 {
                        out = out
                            .check("repro", CheckPhase::Before, false)
                            .reproduction_command("repro", "true");
                    }
                    Ok(out)
                }
                "fix" => Ok(crate::executor::outcome().check("other", CheckPhase::Before, false)),
                "verify" => {
                    self.verify_calls += 1;
                    Ok(TaskOutcome::default())
                }
                _ => Ok(TaskOutcome::default()),
            }
        }
    }

    let mut repro = TaskSpec::new("repro", "dev", Access::Read).reproduction_baseline("repro");
    repro.max_attempts = 2;
    let repro_id = repro.id;
    let mut fix = TaskSpec::new("fix", "dev", Access::Write).depends_on(repro_id);
    fix.max_attempts = 1;
    let fix_id = fix.id;
    let mut verify = TaskSpec::new("verify", "dev", Access::Read)
        .depends_on(fix_id)
        .depends_on(repro_id)
        .reproduction_source(repro_id)
        .gate(Gate::ReproductionChanged {
            check_id: "repro".into(),
        });
    verify.max_attempts = 2;
    let verify_id = verify.id;
    let plan = Plan {
        objective: "o".into(),
        workflow: "w".into(),
        workflow_version: 1,
        tasks: vec![repro, fix, verify],
        max_parallel: 1,
    };

    let mut store = Store::open_in_memory().unwrap();
    let run = RunId::new();
    store.create_run(run, &plan, RunState::Draft).unwrap();
    let ws = workspace();
    {
        let mut engine = Engine::new(&mut store, run)
            .unwrap()
            .with_workspace(ws.path());
        engine.approve_plan().unwrap();
        let mut exec = Exec {
            repro_calls: 0,
            verify_calls: 0,
        };
        drive(&mut engine, &mut exec, 32).unwrap();
        assert_eq!(exec.verify_calls, 1, "复验任务只执行一次");
    }

    assert_eq!(
        store.task_state(run, verify_id).unwrap(),
        Some(TaskState::Succeeded)
    );
    let evidence = store.evidence(run, verify_id).unwrap();
    assert_eq!(evidence.reproduction_links.len(), 1, "{:?}", evidence);
    let link = &evidence.reproduction_links[0];
    assert_eq!(link.task_id, repro_id);
    assert_eq!(link.check_id, "repro");
    assert_eq!(link.attempt, 2, "必须保留复现任务原始 attempt");

    let baselines: Vec<_> = evidence
        .checks
        .iter()
        .filter(|check| check.phase == CheckPhase::Before && check.check_id == "repro")
        .collect();
    assert_eq!(baselines.len(), 1, "基线不能被重复合并");
    assert_eq!(baselines[0].task_id, Some(repro_id));
    assert_eq!(baselines[0].attempt, 2, "基线不能被重标为复验任务代");
    assert!(
        evidence
            .checks
            .iter()
            .all(|check| check.check_id != "other"),
        "修复任务里的无关失败检查不能进入复验证据"
    );
}

#[test]
fn multiple_gates_link_only_their_declared_reproduction_sources() {
    let repro_a = TaskSpec::new("repro-a", "dev", Access::Read).reproduction_baseline("repro-a");
    let repro_b = TaskSpec::new("repro-b", "dev", Access::Read).reproduction_baseline("repro-b");
    let (id_a, id_b) = (repro_a.id, repro_b.id);
    let fix = TaskSpec::new("fix", "dev", Access::Write)
        .depends_on(id_a)
        .depends_on(id_b);
    let fix_id = fix.id;
    let verify = TaskSpec::new("verify", "verifier", Access::Read)
        .depends_on(fix_id)
        .depends_on(id_a)
        .depends_on(id_b)
        .script("true", &[])
        .gate(Gate::ReproductionChanged {
            check_id: "repro-a".into(),
        })
        .gate(Gate::ReproductionChanged {
            check_id: "repro-b".into(),
        });
    let verify_id = verify.id;
    let mut verify = verify;
    verify.max_attempts = 2;
    let plan = Plan {
        objective: "o".into(),
        workflow: "w".into(),
        workflow_version: 1,
        tasks: vec![repro_a, repro_b, fix, verify],
        max_parallel: 2,
    };

    let mut store = Store::open_in_memory().unwrap();
    let run = RunId::new();
    store.create_run(run, &plan, RunState::Draft).unwrap();
    let ws = workspace();
    let factory = MapFactory {
        outcomes: vec![
            (
                "repro-a".into(),
                crate::executor::outcome()
                    .check("repro-a", CheckPhase::Before, false)
                    .reproduction_command("repro-a", "false"),
            ),
            (
                "repro-b".into(),
                crate::executor::outcome()
                    .check("repro-b", CheckPhase::Before, false)
                    .reproduction_command("repro-b", "false"),
            ),
            (
                "fix".into(),
                crate::executor::outcome().check("other", CheckPhase::Before, false),
            ),
        ],
    };
    {
        let mut engine = Engine::new(&mut store, run)
            .unwrap()
            .with_workspace(ws.path());
        engine.approve_plan().unwrap();
        let mut sink = crate::runtime::NoopSink;
        for _ in 0..16 {
            let report = engine.step_parallel(&factory, &mut sink, 2).unwrap();
            if report.run_state == RunState::Reviewing {
                break;
            }
        }
    }

    let evidence = store.evidence(run, verify_id).unwrap();
    assert_eq!(evidence.reproduction_links.len(), 2, "{:?}", evidence);
    assert!(evidence
        .reproduction_links
        .iter()
        .any(|link| link.task_id == id_a && link.check_id == "repro-a"));
    assert!(evidence
        .reproduction_links
        .iter()
        .any(|link| link.task_id == id_b && link.check_id == "repro-b"));
    assert!(
        evidence
            .checks
            .iter()
            .all(|check| check.check_id != "other"),
        "未声明为复现源的修复检查不能被链接"
    );
    assert!(evidence
        .checks
        .iter()
        .filter(|check| check.phase == CheckPhase::Before)
        .all(|check| check.source != CheckSource::Agent || check.task_id.is_some()));
    for (source, check_id) in [(id_a, "repro-a"), (id_b, "repro-b")] {
        let baselines = evidence
            .checks
            .iter()
            .filter(|check| {
                check.task_id == Some(source)
                    && check.check_id == check_id
                    && check.phase == CheckPhase::Before
            })
            .collect::<Vec<_>>();
        assert_eq!(baselines.len(), 1, "每个来源只能有一份基线");
        assert_eq!(baselines[0].attempt, 1, "并行提交不得重标原始 attempt");
    }
}

#[test]
fn same_reproduction_command_closes_reproduce_fix_verify_chain() {
    struct Fix(std::path::PathBuf);
    impl Executor for Fix {
        fn execute_task(
            &mut self,
            _task: &TaskSpec,
            _upstream: &[UpstreamInput],
            _sink: &mut dyn crate::runtime::ProcessSink,
        ) -> Result<TaskOutcome, ExecError> {
            std::fs::write(self.0.join("fixed"), "yes").unwrap();
            Ok(crate::executor::outcome().artifact("diff"))
        }
    }
    let ws = workspace();
    let command = "test -f fixed && test \"$(cat fixed)\" = yes";
    let reproduce = TaskSpec::new("repro", "dev", Access::Read).reproduction_baseline("repro");
    let reproduce_id = reproduce.id;
    let fix = TaskSpec::new("fix", "dev", Access::Write)
        .depends_on(reproduce_id)
        .reproduction_source(reproduce_id)
        .gate(Gate::ArtifactRequired {
            kind: "diff".into(),
        })
        .gate(Gate::CommandCheck {
            check_id: "repro".into(),
            trust: crate::plan::CheckTrust::EngineOnly,
        });
    let fix_id = fix.id;
    let mut verify = TaskSpec::new("verify", "dev", Access::Read)
        .depends_on(fix_id)
        .depends_on(reproduce_id)
        .reproduction_source(reproduce_id)
        .gate(Gate::ReproductionChanged {
            check_id: "repro".into(),
        });
    verify.max_attempts = 2;
    let verify_id = verify.id;
    let plan = Plan {
        objective: "o".into(),
        workflow: "w".into(),
        workflow_version: 1,
        tasks: vec![reproduce, fix, verify],
        max_parallel: 1,
    };
    let mut store = Store::open_in_memory().unwrap();
    let run = RunId::new();
    store.create_run(run, &plan, RunState::Draft).unwrap();
    let mut engine = Engine::new(&mut store, run)
        .unwrap()
        .with_workspace(ws.path());
    engine.approve_plan().unwrap();
    let mut repro_exec = crate::executor::ScriptedExecutor::new().with(
        "repro",
        crate::executor::outcome()
            .check("repro", CheckPhase::Before, false)
            .reproduction_command("repro", command),
    );
    engine.step(&mut repro_exec).unwrap();
    let mut fix_exec = Fix(ws.path().to_path_buf());
    drive(&mut engine, &mut fix_exec, 8).unwrap();
    drop(engine);
    assert_eq!(
        store.task_state(run, verify_id).unwrap(),
        Some(TaskState::Succeeded)
    );
    let before = store.evidence(run, reproduce_id).unwrap();
    let before = before
        .checks
        .iter()
        .find(|check| check.phase == CheckPhase::Before)
        .unwrap();
    assert_eq!(before.reproduction_command.as_deref(), Some(command));
    let after = store.evidence(run, verify_id).unwrap();
    assert_eq!(after.reproduction_links[0].command, command);
    assert!(after
        .checks
        .iter()
        .any(|check| { check.phase == CheckPhase::After && check.passed && check.attempt == 1 }));
}

/// 真实适配器上报的失败命令 → 修复 → 复验重跑同一条命令。
#[test]
fn real_adapter_before_command_flows_to_same_command_verify() {
    struct Fix(std::path::PathBuf);
    impl Executor for Fix {
        fn execute_task(
            &mut self,
            _task: &TaskSpec,
            _upstream: &[UpstreamInput],
            _sink: &mut dyn crate::runtime::ProcessSink,
        ) -> Result<TaskOutcome, ExecError> {
            std::fs::write(self.0.join("fixed"), "yes").unwrap();
            Ok(crate::executor::outcome().artifact("diff"))
        }
    }

    let ws = workspace();
    let helper = crate::runtime::test_process::script(
        ws.path(),
        "agent.sh",
        "echo '{\"type\":\"thread.started\",\"thread_id\":\"t\"}'\n\
         echo '{\"type\":\"item.completed\",\"item\":{\"id\":\"i1\",\"type\":\"command_execution\",\"command\":\"test -f fixed\",\"aggregated_output\":\"missing\",\"exit_code\":1,\"status\":\"completed\"}}'",
    );
    let reproduce = TaskSpec::new("repro", "dev", Access::Read).reproduction_baseline("repro");
    let reproduce_id = reproduce.id;
    let fix = TaskSpec::new("fix", "dev", Access::Write)
        .depends_on(reproduce_id)
        .reproduction_source(reproduce_id)
        .gate(Gate::ArtifactRequired {
            kind: "diff".into(),
        });
    let fix_id = fix.id;
    let verify = TaskSpec::new("verify", "dev", Access::Read)
        .depends_on(fix_id)
        .depends_on(reproduce_id)
        .reproduction_source(reproduce_id)
        .gate(Gate::ReproductionChanged {
            check_id: "repro".into(),
        });
    let verify_id = verify.id;
    let plan = Plan {
        objective: "o".into(),
        workflow: "w".into(),
        workflow_version: 1,
        tasks: vec![reproduce, fix, verify],
        max_parallel: 1,
    };
    let mut store = Store::open_in_memory().unwrap();
    let run = RunId::new();
    store.create_run(run, &plan, RunState::Draft).unwrap();
    let mut engine = Engine::new(&mut store, run)
        .unwrap()
        .with_workspace(ws.path());
    engine.approve_plan().unwrap();

    let mut codex = crate::runtime::codex_exec::CodexExecExecutor::new(ws.path());
    codex.codex_bin = helper.display().to_string();
    engine.step(&mut codex).unwrap();

    let mut fix_exec = Fix(ws.path().to_path_buf());
    drive(&mut engine, &mut fix_exec, 8).unwrap();
    drop(engine);

    assert_eq!(
        store.task_state(run, verify_id).unwrap(),
        Some(TaskState::Succeeded)
    );
    let baseline = store
        .evidence(run, reproduce_id)
        .unwrap()
        .checks
        .into_iter()
        .find(|check| check.check_id == "repro" && check.phase == CheckPhase::Before)
        .expect("真实适配器应产出 Before");
    assert_eq!(
        baseline.reproduction_command.as_deref(),
        Some("test -f fixed")
    );
    let verify_evidence = store.evidence(run, verify_id).unwrap();
    assert_eq!(
        verify_evidence.reproduction_links[0].command,
        "test -f fixed"
    );
    assert!(verify_evidence
        .checks
        .iter()
        .any(|check| check.check_id == "repro"
            && check.phase == CheckPhase::After
            && check.passed));
}

#[test]
fn parallel_reproduction_retry_preserves_single_original_baseline() {
    let ws = workspace();
    let marker = ws.path().join("verify-attempt");
    let reproduce = TaskSpec::new("repro", "dev", Access::Read).reproduction_baseline("repro");
    let reproduce_id = reproduce.id;
    let fix = TaskSpec::new("fix", "dev", Access::Write).depends_on(reproduce_id);
    let fix_id = fix.id;
    let mut verify = TaskSpec::new("verify", "dev", Access::Read)
        .depends_on(fix_id)
        .depends_on(reproduce_id)
        .script(
            &format!(
                "if test -f '{}'; then exit 0; else touch '{}'; exit 1; fi",
                marker.display(),
                marker.display()
            ),
            &[],
        )
        .gate(Gate::ReproductionChanged {
            check_id: "repro".into(),
        });
    verify.max_attempts = 2;
    let verify_id = verify.id;
    let plan = Plan {
        objective: "o".into(),
        workflow: "w".into(),
        workflow_version: 1,
        tasks: vec![reproduce, fix, verify],
        max_parallel: 2,
    };
    let factory = MapFactory {
        outcomes: vec![(
            "repro".into(),
            crate::executor::outcome()
                .check("repro", CheckPhase::Before, false)
                .reproduction_command("repro", "false"),
        )],
    };
    let mut store = Store::open_in_memory().unwrap();
    let run = RunId::new();
    store.create_run(run, &plan, RunState::Draft).unwrap();
    {
        let mut engine = Engine::new(&mut store, run)
            .unwrap()
            .with_workspace(ws.path());
        engine.approve_plan().unwrap();
        for _ in 0..8 {
            let report = engine
                .step_parallel(&factory, &mut crate::runtime::NoopSink, 2)
                .unwrap();
            if report.run_state == RunState::Reviewing {
                break;
            }
        }
    }
    let evidence = store.evidence(run, verify_id).unwrap();
    assert_eq!(evidence.reproduction_links.len(), 1);
    let baselines = evidence
        .checks
        .iter()
        .filter(|check| check.phase == CheckPhase::Before)
        .collect::<Vec<_>>();
    assert_eq!(baselines.len(), 1, "{baselines:?}");
    assert_eq!(baselines[0].attempt, 1);
    assert_eq!(baselines[0].task_id, Some(reproduce_id));
    assert_eq!(
        store.task_runtime(run, verify_id).unwrap().unwrap().attempt,
        2,
        "测试必须实际制造复验重试"
    );
}

#[test]
fn engine_accepts_upstream_attempt_two_on_first_verification_attempt() {
    let mut repro = TaskSpec::new("repro", "dev", Access::Read).reproduction_baseline("repro");
    repro.max_attempts = 2;
    let repro_id = repro.id;
    let verify = TaskSpec::new("verify", "dev", Access::Read)
        .depends_on(repro_id)
        .script("true", &[])
        .gate(Gate::ReproductionChanged {
            check_id: "repro".into(),
        });
    let verify_id = verify.id;
    let plan = Plan {
        objective: "o".into(),
        workflow: "w".into(),
        workflow_version: 1,
        tasks: vec![repro, verify],
        max_parallel: 1,
    };
    let mut store = Store::open_in_memory().unwrap();
    let run = RunId::new();
    store.create_run(run, &plan, RunState::Draft).unwrap();
    let ws = workspace();
    let mut engine = Engine::new(&mut store, run)
        .unwrap()
        .with_workspace(ws.path());
    engine.approve_plan().unwrap();
    let mut missing = crate::executor::ScriptedExecutor::new();
    engine.step(&mut missing).unwrap();
    let mut baseline = crate::executor::ScriptedExecutor::new().with(
        "repro",
        crate::executor::outcome()
            .check("repro", CheckPhase::Before, false)
            .reproduction_command("repro", "false"),
    );
    engine.step(&mut baseline).unwrap();
    engine.step(&mut baseline).unwrap();
    drop(engine);
    assert_eq!(
        store.task_runtime(run, verify_id).unwrap().unwrap().attempt,
        1,
        "复验必须首次执行"
    );
    let evidence = store.evidence(run, verify_id).unwrap();
    assert_eq!(evidence.reproduction_links[0].attempt, 2);
    assert_eq!(
        store.task_state(run, verify_id).unwrap(),
        Some(TaskState::Succeeded)
    );
}

#[test]
fn dangerous_reproduction_command_is_rejected_before_replay() {
    let ws = workspace();
    let repro = TaskSpec::new("repro", "dev", Access::Read).reproduction_baseline("repro");
    let repro_id = repro.id;
    let verify = TaskSpec::new("verify", "dev", Access::Read)
        .depends_on(repro_id)
        .reproduction_source(repro_id)
        .gate(Gate::ReproductionChanged {
            check_id: "repro".into(),
        });
    let plan = Plan {
        objective: "o".into(),
        workflow: "w".into(),
        workflow_version: 1,
        tasks: vec![repro, verify],
        max_parallel: 1,
    };
    let mut store = Store::open_in_memory().unwrap();
    let run = RunId::new();
    store.create_run(run, &plan, RunState::Draft).unwrap();
    let mut engine = Engine::new(&mut store, run)
        .unwrap()
        .with_workspace(ws.path());
    engine.approve_plan().unwrap();
    let mut repro_exec = crate::executor::ScriptedExecutor::new().with(
        "repro",
        crate::executor::outcome()
            .check("repro", CheckPhase::Before, false)
            .reproduction_command("repro", "rm -rf /"),
    );
    engine.step(&mut repro_exec).unwrap();
    // 复验派发时引擎必须先过 risk 关卡再重放失败命令；危险命令必须 fail-closed。
    let mut verify_exec = crate::executor::ScriptedExecutor::new();
    let err = engine.step(&mut verify_exec).unwrap_err();
    let display = err.to_string();
    assert!(display.contains("危险"), "{display}");
}

#[test]
fn explicit_reproduction_approval_unlocks_risk_gate() {
    let ws = workspace();
    let command = "rm -rf /";
    let repro = TaskSpec::new("repro", "dev", Access::Read).reproduction_baseline("repro");
    let repro_id = repro.id;
    let verify = TaskSpec::new("verify", "dev", Access::Read)
        .depends_on(repro_id)
        .reproduction_source(repro_id)
        .gate(Gate::ReproductionChanged {
            check_id: "repro".into(),
        });
    let plan = Plan {
        objective: "o".into(),
        workflow: "w".into(),
        workflow_version: 1,
        tasks: vec![repro, verify.clone()],
        max_parallel: 1,
    };
    let mut store = Store::open_in_memory().unwrap();
    let run = RunId::new();
    store.create_run(run, &plan, RunState::Draft).unwrap();
    let mut engine = Engine::new(&mut store, run)
        .unwrap()
        .with_workspace(ws.path());
    engine.approve_plan().unwrap();
    let mut repro_exec = crate::executor::ScriptedExecutor::new().with(
        "repro",
        crate::executor::outcome()
            .check("repro", CheckPhase::Before, false)
            .reproduction_command("repro", command),
    );
    engine.step(&mut repro_exec).unwrap();

    // 未批准时 fail-closed。
    let err = engine.link_reproduction(&verify).unwrap_err();
    assert!(err.to_string().contains("危险"), "{err}");
    drop(engine);

    // 显式批准该命令后才放行 risk 关卡。
    crate::control::approve_reproduction_command(&mut store, run, command, "ui").unwrap();

    let engine = Engine::new(&mut store, run)
        .unwrap()
        .with_workspace(ws.path());
    let links = engine.link_reproduction(&verify).unwrap();
    assert_eq!(links.len(), 1, "批准后应解析出复现链接");
    assert_eq!(links[0].command, command);
}

#[test]
fn spec_or_tree_change_invalidates_frozen_approval() {
    let ws = workspace();
    let commit = |ws: &std::path::Path, file: &str| {
        std::fs::write(ws.join(file), file).unwrap();
        let add = std::process::Command::new("git")
            // 隔离全局 excludesfile：否则用户级 gitignore（如 **/*.txt）会让 add 暂存不到任何文件
            .arg("-c")
            .arg("core.excludesfile=")
            .args(["add", "."])
            .current_dir(ws)
            .status()
            .unwrap();
        assert!(add.success());
        let ok = std::process::Command::new("git")
            .arg("-c")
            .arg("user.name=test")
            .arg("-c")
            .arg("user.email=test@example.com")
            .args(["commit", "-q", "-m", file])
            .current_dir(ws)
            .status()
            .unwrap();
        assert!(ok.success());
    };
    commit(ws.path(), "one.txt");

    let task = TaskSpec::new("human", "dev", Access::Read).gate(Gate::HumanApproval);
    let task_id = task.id;
    let plan = Plan {
        objective: "o".into(),
        workflow: "w".into(),
        workflow_version: 1,
        tasks: vec![task],
        max_parallel: 1,
    };
    let mut store = Store::open_in_memory().unwrap();
    let run = RunId::new();
    store.create_run(run, &plan, RunState::Draft).unwrap();
    let mut engine = Engine::new(&mut store, run)
        .unwrap()
        .with_workspace(ws.path());
    engine.approve_plan().unwrap();
    let mut exec =
        crate::executor::ScriptedExecutor::new().with("human", crate::executor::outcome());
    engine.step(&mut exec).unwrap();

    // 派发后改变受检树，旧冻结失效：放行应被拒绝。
    commit(ws.path(), "two.txt");
    let err = engine.approve(task_id).unwrap_err();
    let display = err.to_string();
    assert!(
        display.contains("已变化") || display.contains("重新验证"),
        "{display}"
    );
}
