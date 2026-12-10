use super::*;
use crate::domain::{Access, CheckPhase, Verdict};
use crate::executor::{ExecError, Executor, ExecutorFactory, TaskOutcome, UpstreamInput};
use crate::plan::{Gate, Plan, TaskSpec};
use crate::store::EventEnvelope;
use crate::workflow;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

type ExecutionLog = Arc<Mutex<Vec<ExecutionRecord>>>;

fn phase_key(phase: CheckPhase) -> u8 {
    match phase {
        CheckPhase::Before => 0,
        CheckPhase::After => 1,
    }
}

fn source_key(source: crate::domain::CheckSource) -> u8 {
    match source {
        crate::domain::CheckSource::Agent => 0,
        crate::domain::CheckSource::Engine => 1,
    }
}

fn minimal_workspace() -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(dir.path().join("src")).unwrap();
    std::fs::write(
        dir.path().join("Cargo.toml"),
        "[package]\nname=\"t\"\nversion=\"0.1.0\"\nedition=\"2021\"\n",
    )
    .unwrap();
    std::fs::write(dir.path().join("src/lib.rs"), "").unwrap();
    dir
}

fn relax_diff_artifacts(plan: &mut Plan) {
    for task in &mut plan.tasks {
        for gate in &mut task.gates {
            if let Gate::ArtifactRequired { kind } = gate {
                if kind == "diff" {
                    *kind = "diff_differential".into();
                }
            }
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct ExecutionRecord {
    title: String,
    attempt: usize,
    upstream: Vec<String>,
}

#[derive(Clone, Debug, Default)]
struct SharedScript {
    log: ExecutionLog,
    first_empty: BTreeSet<String>,
    generational_upstream: BTreeSet<String>,
}

impl SharedScript {
    /// 从模板派生一份独立的脚本状态：编排（first_empty）相同，执行日志从零计数。
    /// 每次运行必须各持一份——`execute` 按日志内同名记录数判定第几次尝试，
    /// 两次运行共享日志会让后一次的尝试计数被前一次污染。
    fn fresh(&self) -> SharedScript {
        SharedScript {
            log: Arc::new(Mutex::new(Vec::new())),
            first_empty: self.first_empty.clone(),
            generational_upstream: self.generational_upstream.clone(),
        }
    }

    fn outcome(&self, task: &TaskSpec, attempt: usize) -> TaskOutcome {
        if self.generational_upstream.contains(&task.title) {
            return TaskOutcome::default()
                .reporting(&format!("{} done", task.title))
                .artifact(&format!("u-gen-{attempt}"));
        }
        let mut out = TaskOutcome::default().reporting(&format!("{} done", task.title));
        if let Some(check_id) = &task.reproduction_baseline {
            out = out
                .check(check_id, CheckPhase::Before, false)
                .reproduction_command(check_id, "true");
        }
        for gate in &task.gates {
            out = match gate {
                Gate::ArtifactRequired { kind } => out.artifact(kind),
                Gate::CommandCheck { check_id, .. } => out.check(check_id, CheckPhase::After, true),
                Gate::ReproductionBaseline { check_id }
                    if task.reproduction_baseline.as_deref() != Some(check_id.as_str()) =>
                {
                    out.check(check_id, CheckPhase::Before, false)
                        .reproduction_command(check_id, "true")
                }
                Gate::ReproductionBaseline { .. } => out,
                Gate::ReproductionChanged { check_id } => out
                    .check(check_id, CheckPhase::Before, false)
                    .check(check_id, CheckPhase::After, true),
                Gate::AgentReview { reviewer_role } => out.review(reviewer_role, Verdict::Pass),
                Gate::HumanApproval => out,
            };
        }
        if self.first_empty.contains(&task.title) && attempt == 1 {
            TaskOutcome::default()
        } else {
            out
        }
    }

    fn execute(
        &self,
        task: &TaskSpec,
        upstream: &[UpstreamInput],
    ) -> Result<TaskOutcome, ExecError> {
        let mut log = self.log.lock().unwrap();
        let attempt = log
            .iter()
            .filter(|record| record.title == task.title)
            .count()
            + 1;
        log.push(ExecutionRecord {
            title: task.title.clone(),
            attempt,
            upstream: upstream
                .iter()
                .flat_map(|input| input.artifacts.iter().map(|(kind, _)| kind.clone()))
                .collect(),
        });
        Ok(self.outcome(task, attempt))
    }
}

#[derive(Clone, Debug)]
struct DifferentialExecutor {
    script: SharedScript,
}

impl Executor for DifferentialExecutor {
    fn execute_task(
        &mut self,
        task: &TaskSpec,
        upstream: &[UpstreamInput],
        _sink: &mut dyn crate::runtime::ProcessSink,
    ) -> Result<TaskOutcome, ExecError> {
        self.script.execute(task, upstream)
    }
}

#[derive(Clone, Debug)]
struct DifferentialFactory {
    script: SharedScript,
}

struct TimeoutFactory {
    delay: Duration,
}

impl ExecutorFactory for TimeoutFactory {
    fn create(&self, _task: &crate::plan::TaskSpec) -> Box<dyn Executor + Send> {
        Box::new(TimeoutExecutor { delay: self.delay })
    }
}

struct TimeoutExecutor {
    delay: Duration,
}

#[derive(Clone, Default)]
struct CancelDuringCheckFactory {
    log: ExecutionLog,
    marker: std::path::PathBuf,
}

impl ExecutorFactory for CancelDuringCheckFactory {
    fn create(&self, _task: &crate::plan::TaskSpec) -> Box<dyn Executor + Send> {
        // S15：并发 1 时读任务线程可能先取得唯一许可，导致检查任务无法开始。
        // create() 在引擎线程上、读任务线程启动前调用；这里等检查任务写出 marker，
        // 保证检查任务已持有许可并进入检查，读任务只能等许可或与检查并发。
        let deadline = Instant::now() + Duration::from_secs(5);
        while !self.marker.exists() {
            assert!(
                Instant::now() < deadline,
                "场景 D：读任务派发前检查任务应在 5 秒内写出 marker"
            );
            std::thread::sleep(Duration::from_millis(5));
        }
        Box::new(CancelDuringCheckExecutor {
            log: Some(self.log.clone()),
        })
    }
}

#[derive(Clone, Default)]
struct CancelDuringCheckExecutor {
    log: Option<ExecutionLog>,
}

impl Executor for CancelDuringCheckExecutor {
    fn execute_task(
        &mut self,
        _task: &TaskSpec,
        _upstream: &[UpstreamInput],
        _sink: &mut dyn crate::runtime::ProcessSink,
    ) -> Result<TaskOutcome, ExecError> {
        Ok(TaskOutcome::default())
    }

    fn supports_cancel(&self) -> bool {
        true
    }

    fn execute_full(
        &mut self,
        _task: &TaskSpec,
        _upstream: &[UpstreamInput],
        _sink: &mut dyn crate::runtime::ProcessSink,
        cancel: &crate::executor::CancelToken,
        _mailbox: &crate::executor::MailboxReceiver,
    ) -> Result<TaskOutcome, ExecError> {
        if let Some(log) = &self.log {
            let attempt = log.lock().unwrap().len() + 1;
            log.lock().unwrap().push(ExecutionRecord {
                title: _task.title.clone(),
                attempt,
                upstream: _upstream
                    .iter()
                    .flat_map(|input| input.artifacts.iter().map(|(kind, _)| kind.clone()))
                    .collect(),
            });
        }
        while !cancel.is_cancelled() {
            std::thread::sleep(Duration::from_millis(5));
        }
        Err(ExecError("Agent 执行已取消".into()))
    }
}

impl Executor for TimeoutExecutor {
    fn execute_task(
        &mut self,
        _task: &TaskSpec,
        _upstream: &[UpstreamInput],
        _sink: &mut dyn crate::runtime::ProcessSink,
    ) -> Result<TaskOutcome, ExecError> {
        let deadline = Instant::now() + self.delay;
        while Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(50));
        }
        Ok(TaskOutcome::default().artifact("result"))
    }

    fn supports_cancel(&self) -> bool {
        true
    }

    fn execute_full(
        &mut self,
        _task: &TaskSpec,
        _upstream: &[UpstreamInput],
        _sink: &mut dyn crate::runtime::ProcessSink,
        cancel: &crate::executor::CancelToken,
        _mailbox: &crate::executor::MailboxReceiver,
    ) -> Result<TaskOutcome, ExecError> {
        let deadline = Instant::now() + self.delay;
        while Instant::now() < deadline && !cancel.is_cancelled() {
            std::thread::sleep(Duration::from_millis(50));
        }
        // 与真实 Agent 执行器一致：被取消时以 Err 返回。
        if cancel.is_cancelled() {
            Err(ExecError("Agent 执行已取消".into()))
        } else {
            Ok(TaskOutcome::default().artifact("result"))
        }
    }
}

impl ExecutorFactory for DifferentialFactory {
    fn create(&self, _task: &crate::plan::TaskSpec) -> Box<dyn Executor + Send> {
        Box::new(DifferentialExecutor {
            script: self.script.clone(),
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct TaskSnapshot {
    title: String,
    state: TaskState,
    attempt: u32,
    artifact_kinds: Vec<String>,
    checks: Vec<(String, CheckPhase, bool, crate::domain::CheckSource)>,
    reviews: usize,
    reason: Option<String>,
}

#[derive(Debug, PartialEq, Eq)]
struct RunSnapshot {
    run_state: RunState,
    tasks: Vec<TaskSnapshot>,
    events: Vec<NormalizedEvent>,
    executions: Vec<ExecutionRecord>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct NormalizedEvent {
    task_id: Option<TaskId>,
    task_title: Option<String>,
    actor: String,
    kind: String,
    payload: serde_json::Value,
}

fn snapshot(store: &Store, plan: &Plan, run: RunId, log: ExecutionLog) -> RunSnapshot {
    let mut tasks = Vec::new();
    for task in &plan.tasks {
        let evidence = store.evidence(run, task.id).unwrap();
        let mut checks: Vec<_> = evidence
            .checks
            .iter()
            .map(|check| {
                (
                    check.check_id.clone(),
                    check.phase,
                    check.passed,
                    check.source,
                )
            })
            .collect();
        checks.sort_by(|left, right| {
            (
                left.0.as_str(),
                phase_key(left.1),
                left.2,
                source_key(left.3),
            )
                .cmp(&(
                    right.0.as_str(),
                    phase_key(right.1),
                    right.2,
                    source_key(right.3),
                ))
        });
        let mut artifact_kinds: Vec<_> = evidence
            .artifacts
            .iter()
            .filter(|artifact| artifact.attempt == store.attempts(run, task.id).unwrap())
            .map(|artifact| artifact.kind.clone())
            .collect();
        artifact_kinds.sort();
        let reason = store
            .events(run)
            .unwrap()
            .into_iter()
            .filter(|event| event.task_id == Some(task.id) && event.kind == "task.state_changed")
            .filter_map(|event| {
                event
                    .payload
                    .get("reason")
                    .and_then(|value| value.as_str())
                    .map(str::to_string)
            })
            .next_back();
        tasks.push(TaskSnapshot {
            title: task.title.clone(),
            state: store.task_state(run, task.id).unwrap().unwrap(),
            attempt: store.attempts(run, task.id).unwrap(),
            artifact_kinds,
            checks,
            reviews: evidence.reviews.len(),
            reason,
        });
    }
    RunSnapshot {
        run_state: store.run_state(run).unwrap().unwrap(),
        tasks,
        events: normalize_events(&store.events(run).unwrap(), plan),
        executions: log.lock().unwrap().clone(),
    }
}

fn normalize_events(events: &[EventEnvelope], plan: &Plan) -> Vec<NormalizedEvent> {
    events
        .iter()
        .filter(|event| {
            // S8：线程后端的有界回收事件不影响业务结果。
            if event.kind == "worker.abandoned" {
                return false;
            }
            // S9/S11：派发、取消与重新排队的时间线不同；业务终态由任务快照比较。
            if event.kind == "task.state_changed" {
                return false;
            }
            // S6：过程事件只承诺送达 sink。串行与并行现在都把 task.activity 落库
            //（内联后端实时送 sink，线程后端缓冲后回放）；事件条数与顺序不比较。
            if event.kind == "task.activity" {
                return false;
            }
            // S9：返工取消在途兄弟后，该次执行的迟到结果提交时被栅栏拒绝。
            if event.kind == "execution.rejected" {
                return false;
            }
            true
        })
        .map(|event| NormalizedEvent {
            task_id: event.task_id,
            task_title: event
                .task_id
                .and_then(|id| plan.task(id))
                .map(|task| task.title.clone()),
            actor: event.actor.clone(),
            kind: event.kind.clone(),
            payload: event.payload.clone(),
        })
        .collect()
}

fn assert_snapshot_matches_serial(
    scenario: &str,
    plan: &Plan,
    mode: &str,
    serial: &RunSnapshot,
    actual: &RunSnapshot,
) {
    // S9：并行返工可能已派发同波兄弟任务；这次在途执行被取消且不会提交业务结果。
    // 它带来的首次执行记录、task.self_report 以及多出的 attempt 都不是业务差异。
    let serial_counts: BTreeMap<&str, usize> = {
        let mut counts = BTreeMap::new();
        for record in &serial.executions {
            *counts.entry(record.title.as_str()).or_insert(0) += 1;
        }
        counts
    };
    let actual_counts: BTreeMap<&str, usize> = {
        let mut counts = BTreeMap::new();
        for record in &actual.executions {
            *counts.entry(record.title.as_str()).or_insert(0) += 1;
        }
        counts
    };
    let redispatched: BTreeSet<&str> = serial_counts
        .keys()
        .chain(actual_counts.keys())
        .copied()
        .collect::<BTreeSet<_>>()
        .into_iter()
        .filter(|title| {
            actual_counts.get(*title).unwrap_or(&0) > serial_counts.get(*title).unwrap_or(&0)
        })
        .collect();

    let event_is_comparable = |event: &NormalizedEvent| {
        !(event.kind == "task.self_report"
            && event
                .task_title
                .as_deref()
                .is_some_and(|title| redispatched.contains(title)))
            && !(event.kind == "task.rework_reset"
                && event
                    .task_title
                    .as_deref()
                    .is_some_and(|title| redispatched.contains(title)))
    };
    let redispatched_ids: BTreeSet<TaskId> = plan
        .tasks
        .iter()
        .filter(|task| redispatched.contains(task.title.as_str()))
        .map(|task| task.id)
        .collect();
    let normalize_rework_payload = |event: &NormalizedEvent| {
        let mut normalized = event.clone();
        if normalized.kind == "rework.applied" {
            if let Some(reset_tasks) = normalized
                .payload
                .get_mut("reset_tasks")
                .and_then(|value| value.as_array_mut())
            {
                reset_tasks.retain(|task_id| {
                    task_id
                        .as_str()
                        .and_then(|id| id.parse::<TaskId>().ok())
                        .is_none_or(|id| !redispatched_ids.contains(&id))
                });
            }
        }
        normalized
    };
    let expected_events: Vec<_> = serial
        .events
        .iter()
        .filter(|event| event_is_comparable(event))
        .map(&normalize_rework_payload)
        .collect();
    let actual_events: Vec<_> = actual
        .events
        .iter()
        .filter(|event| event_is_comparable(event))
        .map(&normalize_rework_payload)
        .collect();
    assert_eq!(
        expected_events.len(),
        actual_events.len(),
        "{scenario}（{mode}）事件数量不一致：串行 {} 条，并行 {} 条",
        expected_events.len(),
        actual_events.len()
    );
    for (index, (expected, actual_event)) in
        expected_events.into_iter().zip(actual_events).enumerate()
    {
        if expected != actual_event {
            panic!(
                "{scenario}（{mode}）事件不一致：序号 {index}\n串行: {expected:#?}\n并行: {actual_event:#?}"
            );
        }
    }

    for (expected_task, actual_task) in serial.tasks.iter().zip(actual.tasks.iter()) {
        let serial_count = serial_counts
            .get(expected_task.title.as_str())
            .copied()
            .unwrap_or(0);
        let actual_count = actual_counts
            .get(expected_task.title.as_str())
            .copied()
            .unwrap_or(0);
        let extra_attempts = (actual_count - serial_count) as u32;
        if redispatched.contains(expected_task.title.as_str()) {
            assert_eq!(
                actual_task.attempt,
                expected_task.attempt + extra_attempts,
                "{scenario}（{mode}）任务执行次数不一致：{}",
                expected_task.title
            );
            let normalized_actual = TaskSnapshot {
                attempt: expected_task.attempt,
                ..actual_task.clone()
            };
            assert_eq!(
                expected_task, &normalized_actual,
                "{scenario}（{mode}）任务快照不一致（已排除 S9 多出的在途执行）"
            );
        } else {
            assert_eq!(
                expected_task, actual_task,
                "{scenario}（{mode}）任务快照不一致"
            );
        }
    }

    let mut serial_executions: Vec<_> = serial.executions.clone();
    serial_executions.sort_by(|left, right| {
        (left.title.as_str(), left.attempt).cmp(&(right.title.as_str(), right.attempt))
    });
    let mut actual_executions: Vec<_> = actual
        .executions
        .iter()
        .filter(|record| !(redispatched.contains(record.title.as_str()) && record.attempt == 1))
        .map(|record| {
            let mut normalized = record.clone();
            if redispatched.contains(normalized.title.as_str()) {
                normalized.attempt -= 1;
            }
            normalized
        })
        .collect();
    actual_executions.sort_by(|left, right| {
        (left.title.as_str(), left.attempt).cmp(&(right.title.as_str(), right.attempt))
    });
    assert_eq!(
        serial_executions, actual_executions,
        "{scenario}（{mode}）执行记录不一致（已排除 S9 被取消的在途执行）"
    );
}

fn run_serial(
    plan: &Plan,
    workspace: Option<&std::path::Path>,
    script: SharedScript,
    on_step: impl Fn(&mut Engine<'_>, &StepReport),
) -> RunSnapshot {
    let mut store = Store::open_in_memory().unwrap();
    let run = RunId::new();
    store.create_run(run, plan, RunState::Draft).unwrap();
    let mut engine = Engine::new(&mut store, run).unwrap();
    if let Some(workspace) = workspace {
        engine = engine.with_workspace(workspace);
    }
    engine.approve_plan().unwrap();
    let mut exec = DifferentialExecutor {
        script: script.clone(),
    };
    for _ in 0..64 {
        let mut report = engine.step(&mut exec).unwrap();
        let _ = &report;
        if !report.awaiting_human.is_empty() {
            for id in report.awaiting_human.clone() {
                engine.approve(id).unwrap();
            }
            report = engine.step(&mut exec).unwrap();
        }
        while !report.awaiting_human.is_empty() {
            for id in report.awaiting_human.clone() {
                engine.approve(id).unwrap();
            }
            report = engine.step(&mut exec).unwrap();
        }
        on_step(&mut engine, &report);
        if report.run_state == RunState::Reviewing {
            break;
        }
    }
    engine.accept().unwrap();
    drop(engine);
    snapshot(&store, plan, run, script.log)
}

fn run_parallel(
    plan: &Plan,
    workspace: Option<&std::path::Path>,
    script: SharedScript,
    threads: usize,
    on_step: impl Fn(&mut Engine<'_>, &StepReport),
) -> RunSnapshot {
    let mut store = Store::open_in_memory().unwrap();
    let run = RunId::new();
    store.create_run(run, plan, RunState::Draft).unwrap();
    let factory = DifferentialFactory {
        script: script.clone(),
    };
    let mut engine = Engine::new(&mut store, run).unwrap();
    if let Some(workspace) = workspace {
        engine = engine.with_workspace(workspace);
    }
    engine.approve_plan().unwrap();
    for _ in 0..64 {
        let mut report = engine
            .step_parallel(&factory, &mut crate::runtime::NoopSink, threads)
            .unwrap();
        if !report.awaiting_human.is_empty() {
            for id in report.awaiting_human.clone() {
                engine.approve(id).unwrap();
            }
            report = engine
                .step_parallel(&factory, &mut crate::runtime::NoopSink, threads)
                .unwrap();
        }
        while !report.awaiting_human.is_empty() {
            for id in report.awaiting_human.clone() {
                engine.approve(id).unwrap();
            }
            report = engine
                .step_parallel(&factory, &mut crate::runtime::NoopSink, threads)
                .unwrap();
        }
        on_step(&mut engine, &report);
        if report.run_state == RunState::Reviewing {
            break;
        }
    }
    engine.accept().unwrap();
    drop(engine);
    snapshot(&store, plan, run, script.log)
}

fn compare_scenario(
    scenario: &str,
    plan: &Plan,
    workspace: Option<&std::path::Path>,
    serial_script: SharedScript,
    parallel_scripts: [SharedScript; 2],
    validate: impl Fn(&str, &RunSnapshot),
) {
    let serial = run_serial(plan, workspace, serial_script.fresh(), |_, _| {});
    validate("串行", &serial);
    for (threads, script) in [1, 4].into_iter().zip(parallel_scripts) {
        let parallel = run_parallel(plan, workspace, script.fresh(), threads, |_, _| {});
        validate(&format!("并发 {threads}"), &parallel);
        assert_snapshot_matches_serial(
            scenario,
            plan,
            &format!("并发 {threads}"),
            &serial,
            &parallel,
        );
    }
}

fn assert_b_explicit_rework(mode: &str, snapshot: &RunSnapshot) {
    assert_eq!(
        snapshot.run_state,
        RunState::Accepted,
        "{mode} 场景 B① 应正常验收"
    );
    let u_attempts: Vec<usize> = snapshot
        .executions
        .iter()
        .filter(|record| record.title == "U")
        .map(|record| record.attempt)
        .collect();
    assert_eq!(u_attempts, vec![1, 2], "{mode} U 应被返工重跑一次");
    let a_attempts: Vec<usize> = snapshot
        .executions
        .iter()
        .filter(|record| record.title == "A")
        .map(|record| record.attempt)
        .collect();
    assert_eq!(a_attempts, vec![1, 2], "{mode} A 应重试一次");
    assert!(
        snapshot
            .executions
            .iter()
            .find(|record| record.title == "A" && record.attempt == 2)
            .expect("A 第二次执行应被记录")
            .upstream
            .contains(&"u-gen-2".to_string()),
        "{mode} A 第二次执行必须看到上游新一代产物"
    );
}

#[test]
fn differential_a_normal_templates_are_equivalent() {
    let plans = [
        workflow::bug_fix("差分正常"),
        workflow::investigation("差分正常"),
        workflow::feature("差分正常"),
    ];
    for mut plan in plans {
        relax_diff_artifacts(&mut plan);
        let workspace = minimal_workspace();
        let serial = SharedScript::default();
        let one = SharedScript::default();
        let four = SharedScript::default();
        compare_scenario(
            "场景 A 正常走完",
            &plan,
            Some(workspace.path()),
            serial,
            [one, four],
            |_, _| {},
        );
    }
}

#[test]
fn differential_b_rework_is_equivalent() {
    let u = TaskSpec::new("U", "dev", Access::Read);
    let u_id = u.id;
    let mut a = TaskSpec::new("A", "dev", Access::Read)
        .depends_on(u_id)
        .gate(Gate::ArtifactRequired {
            kind: "never-produced".into(),
        })
        .reject_to(u_id);
    a.max_attempts = 2;
    let b = TaskSpec::new("B", "dev", Access::Read).depends_on(u_id);
    let plan = Plan {
        objective: "o".into(),
        workflow: "w".into(),
        workflow_version: 1,
        tasks: vec![u, a, b],
        max_parallel: 2,
    };
    plan.validate().unwrap();
    let mut serial = SharedScript::default();
    serial.generational_upstream.insert("U".into());
    serial.first_empty.insert("A".into());
    let one = serial.clone();
    let four = serial.clone();
    compare_scenario(
        "场景 B 返工（显式 reject_to）",
        &plan,
        None,
        serial,
        [one, four],
        assert_b_explicit_rework,
    );
}

#[test]
fn parallel_step_after_cancelled_run_with_failed_upstream_emits_no_transitions() {
    let upstream = TaskSpec::new("upstream", "dev", Access::Read);
    let downstream = TaskSpec::new("downstream", "dev", Access::Read).depends_on(upstream.id);
    let plan = Plan {
        objective: "o".into(),
        workflow: "w".into(),
        workflow_version: 1,
        tasks: vec![upstream, downstream],
        max_parallel: 1,
    };
    let mut store = Store::open_in_memory().unwrap();
    let run = RunId::new();
    store.create_run(run, &plan, RunState::Draft).unwrap();
    let script = SharedScript::default();
    let factory = DifferentialFactory {
        script: script.clone(),
    };
    let mut engine = Engine::new(&mut store, run).unwrap();
    engine.approve_plan().unwrap();
    engine
        .set_task_state_stub(plan.tasks[0].id, TaskState::Failed)
        .unwrap();
    // 不经 cancel_run_atomic：它会把 Pending 任务一并改成 Cancelled，
    // 掩盖“Run 已终态但 step_parallel 仍继续派发/跳过任务”的差异。
    engine
        .store_mut()
        .transition_run_atomic(
            run,
            RunState::Cancelled,
            "test",
            "run.cancelled",
            serde_json::json!({ "reason": "run terminal" }),
            0,
        )
        .unwrap();
    let before = engine.store_mut().events(run).unwrap().len();
    let report = engine
        .step_parallel(&factory, &mut crate::runtime::NoopSink, 2)
        .unwrap();
    assert_eq!(report.run_state, RunState::Cancelled);
    assert!(report.started.is_empty());
    assert!(report.skipped.is_empty());
    assert_eq!(engine.store_mut().events(run).unwrap().len(), before);
}

fn timeout_task(id: &str, timeout_secs: u64) -> TaskSpec {
    let mut task = TaskSpec::new(id, "dev", Access::Read).gate(Gate::ArtifactRequired {
        kind: "result".into(),
    });
    task.timeout_secs = timeout_secs;
    task.max_attempts = 1;
    task
}

/// 用例一（S2）：会响应取消的执行器睡 10 秒、任务时限 1 秒，并行路径必须及时判失败。
#[test]
fn parallel_agent_task_timeout_fails_promptly() {
    let plan = Plan {
        objective: "o".into(),
        workflow: "w".into(),
        workflow_version: 1,
        tasks: vec![timeout_task("timeout", 1)],
        max_parallel: 2,
    };
    let mut store = Store::open_in_memory().unwrap();
    let run = RunId::new();
    store.create_run(run, &plan, RunState::Draft).unwrap();
    let factory = TimeoutFactory {
        delay: Duration::from_secs(10),
    };
    let mut engine = Engine::new(&mut store, run).unwrap();
    engine.approve_plan().unwrap();
    let started = Instant::now();
    let report = engine
        .step_parallel(&factory, &mut crate::runtime::NoopSink, 2)
        .unwrap();
    assert!(started.elapsed() < Duration::from_secs(3));
    assert_eq!(
        engine.store.task_state(run, plan.tasks[0].id).unwrap(),
        Some(TaskState::Failed)
    );
    assert!(report
        .failed
        .iter()
        .any(|(id, reason)| *id == plan.tasks[0].id && reason.contains("超过 1 秒任务时限")));
}

/// S4：Script 节点的自述文本两条路径必须相同（串行写法含“缺失产出 N 项”）。
#[test]
fn script_self_report_is_identical_in_serial_and_parallel() {
    let task = TaskSpec::new("build", "dev", Access::Read).script("true", &["missing.txt"]);
    let plan = Plan {
        objective: "o".into(),
        workflow: "w".into(),
        workflow_version: 1,
        tasks: vec![task],
        max_parallel: 2,
    };
    let workspace = tempfile::tempdir().unwrap();
    let report_of = |store: &Store, run: RunId| -> String {
        store
            .events(run)
            .unwrap()
            .iter()
            .find(|event| event.kind == "task.self_report")
            .and_then(|event| event.payload["text"].as_str().map(str::to_string))
            .expect("script task writes a self report")
    };
    let run = RunId::new();
    let mut store = Store::open_in_memory().unwrap();
    store.create_run(run, &plan, RunState::Draft).unwrap();
    let mut exec = DifferentialExecutor {
        script: SharedScript::default(),
    };
    let mut engine = Engine::new(&mut store, run)
        .unwrap()
        .with_workspace(workspace.path());
    engine.approve_plan().unwrap();
    engine.step(&mut exec).unwrap();
    drop(engine);
    let serial = report_of(&store, run);

    let run = RunId::new();
    let mut store = Store::open_in_memory().unwrap();
    store.create_run(run, &plan, RunState::Draft).unwrap();
    let factory = DifferentialFactory {
        script: SharedScript::default(),
    };
    let mut engine = Engine::new(&mut store, run)
        .unwrap()
        .with_workspace(workspace.path());
    engine.approve_plan().unwrap();
    engine
        .step_parallel(&factory, &mut crate::runtime::NoopSink, 2)
        .unwrap();
    drop(engine);
    let parallel = report_of(&store, run);
    assert_eq!(serial, parallel, "Script 自述文本两条路径不一致");
    assert!(
        serial.contains("缺失产出 1 项"),
        "自述文本应写明缺失产出数：{serial}"
    );
}

/// 用例二（S2）：同波兄弟任务不受影响，照常成功。
/// 永远不给证据的执行器：用于让 ArtifactRequired 门禁确定性地失败。
#[derive(Clone, Copy, Default)]
struct EmptyOutcomeFactory;

impl ExecutorFactory for EmptyOutcomeFactory {
    fn create(&self, _task: &crate::plan::TaskSpec) -> Box<dyn Executor + Send> {
        Box::new(EmptyOutcomeExecutor)
    }
}

#[derive(Clone, Copy, Default)]
struct EmptyOutcomeExecutor;

impl Executor for EmptyOutcomeExecutor {
    fn execute_task(
        &mut self,
        _task: &TaskSpec,
        _upstream: &[UpstreamInput],
        _sink: &mut dyn crate::runtime::ProcessSink,
    ) -> Result<TaskOutcome, ExecError> {
        Ok(TaskOutcome::default())
    }
}

/// S10：并行路径触发返工时，只写 rework.triggered，不再多写一条 rework.requested。
#[test]
fn parallel_rework_emits_only_rework_triggered() {
    let upstream = TaskSpec::new("U", "dev", Access::Read);
    let upstream_id = upstream.id;
    let downstream = TaskSpec::new("A", "dev", Access::Read)
        .depends_on(upstream_id)
        .gate(Gate::ArtifactRequired {
            kind: "never-produced".into(),
        })
        .reject_to(upstream_id);
    let plan = Plan {
        objective: "o".into(),
        workflow: "w".into(),
        workflow_version: 1,
        tasks: vec![upstream, downstream],
        max_parallel: 2,
    };
    let mut store = Store::open_in_memory().unwrap();
    let run = RunId::new();
    store.create_run(run, &plan, RunState::Draft).unwrap();
    // 不给证据的执行器：A 的门禁必然失败，从而打回 U。
    let factory = EmptyOutcomeFactory;
    let mut engine = Engine::new(&mut store, run).unwrap();
    engine.approve_plan().unwrap();
    // 第一波执行 U；第二波执行 A，门禁失败并打回 U。
    engine
        .step_parallel(&factory, &mut crate::runtime::NoopSink, 2)
        .unwrap();
    let report = engine
        .step_parallel(&factory, &mut crate::runtime::NoopSink, 2)
        .unwrap();
    assert!(
        report.failed.iter().any(|(id, _)| *id == plan.tasks[1].id),
        "第二波应由 A 触发返工并记为失败"
    );
    drop(engine);
    let rework_kinds: Vec<String> = store
        .events(run)
        .unwrap()
        .iter()
        .filter(|event| event.kind.starts_with("rework."))
        .map(|event| event.kind.clone())
        .collect();
    // rework.applied 由 rework_from 写入，两条路径都有；并行独有的只有 rework.requested。
    assert_eq!(
        rework_kinds
            .iter()
            .filter(|kind| *kind == "rework.triggered")
            .count(),
        1
    );
    assert!(
        !rework_kinds.iter().any(|kind| kind == "rework.requested"),
        "并行路径不应再写 rework.requested：{rework_kinds:?}"
    );
}

/// S2：Script 线程也必须尊重任务级 timeout_secs；失败原因与串行路径一致。
#[test]
fn parallel_script_task_timeout_matches_serial_failure() {
    let mut task = TaskSpec::new("slow-script", "dev", Access::Read).script("sleep 10", &[]);
    if let crate::plan::TaskKind::Script {
        timeout_secs: script_timeout_secs,
        ..
    } = &mut task.kind
    {
        *script_timeout_secs = 10;
    }
    task.timeout_secs = 1;
    let plan = Plan {
        objective: "o".into(),
        workflow: "w".into(),
        workflow_version: 1,
        tasks: vec![task],
        max_parallel: 1,
    };
    let workspace = tempfile::tempdir().unwrap();

    let mut store = Store::open_in_memory().unwrap();
    let run = RunId::new();
    store.create_run(run, &plan, RunState::Draft).unwrap();
    let mut engine = Engine::new(&mut store, run)
        .unwrap()
        .with_workspace(workspace.path());
    engine.approve_plan().unwrap();
    let serial = engine
        .step(&mut DifferentialExecutor {
            script: SharedScript::default(),
        })
        .unwrap();
    drop(engine);
    let serial_reason = serial
        .failed
        .iter()
        .find(|(id, _)| *id == plan.tasks[0].id)
        .map(|(_, reason)| reason.clone())
        .expect("串行 Script 超时应失败");

    let mut store = Store::open_in_memory().unwrap();
    let run = RunId::new();
    store.create_run(run, &plan, RunState::Draft).unwrap();
    let mut engine = Engine::new(&mut store, run)
        .unwrap()
        .with_workspace(workspace.path());
    engine.approve_plan().unwrap();
    let started = Instant::now();
    let parallel = engine
        .step_parallel(
            &DifferentialFactory {
                script: SharedScript::default(),
            },
            &mut crate::runtime::NoopSink,
            1,
        )
        .unwrap();
    let elapsed = started.elapsed();
    drop(engine);
    assert!(
        elapsed < Duration::from_secs(3),
        "并行 Script 任务超时应及时返回，实际耗时 {elapsed:?}"
    );
    assert_eq!(
        store.task_state(run, plan.tasks[0].id).unwrap(),
        Some(TaskState::Failed)
    );
    let parallel_reason = parallel
        .failed
        .iter()
        .find(|(id, _)| *id == plan.tasks[0].id)
        .map(|(_, reason)| reason.clone())
        .expect("并行 Script 超时应失败");
    assert_eq!(parallel_reason, serial_reason);
}

/// 用例二（S2）：同波兄弟任务不受影响，照常成功。
#[test]
fn parallel_agent_task_timeout_does_not_cancel_sibling() {
    let plan = Plan {
        objective: "o".into(),
        workflow: "w".into(),
        workflow_version: 1,
        tasks: vec![timeout_task("timeout", 1), timeout_task("sibling", 30)],
        max_parallel: 2,
    };
    let mut store = Store::open_in_memory().unwrap();
    let run = RunId::new();
    store.create_run(run, &plan, RunState::Draft).unwrap();
    let factory = TimeoutFactory {
        delay: Duration::from_secs(2),
    };
    let mut engine = Engine::new(&mut store, run).unwrap();
    engine.approve_plan().unwrap();
    let report = engine
        .step_parallel(&factory, &mut crate::runtime::NoopSink, 2)
        .unwrap();
    assert_eq!(
        engine.store.task_state(run, plan.tasks[0].id).unwrap(),
        Some(TaskState::Failed)
    );
    assert_eq!(
        engine.store.task_state(run, plan.tasks[1].id).unwrap(),
        Some(TaskState::Succeeded)
    );
    assert!(report.failed.iter().all(|(id, _)| *id == plan.tasks[0].id));
}

#[test]
fn differential_b_retry_is_equivalent() {
    let mut plan = workflow::bug_fix("差分返工");
    relax_diff_artifacts(&mut plan);
    let fix = plan
        .tasks
        .iter_mut()
        .find(|task| task.title == "实施修复")
        .unwrap();
    fix.max_attempts = 2;
    let serial = SharedScript {
        first_empty: ["实施修复".into()].into_iter().collect(),
        ..SharedScript::default()
    };
    let one = serial.clone();
    let four = serial.clone();
    let workspace = tempfile::tempdir().unwrap();
    compare_scenario(
        "场景 B 返工（缺少必需产物）",
        &plan,
        Some(workspace.path()),
        serial,
        [one, four],
        |_, _| {},
    );
}

#[test]
fn differential_c_cancel_before_dispatch_is_equivalent() {
    let first = TaskSpec::new("first", "dev", Access::Read);
    let second = TaskSpec::new("second", "dev", Access::Read).depends_on(first.id);
    let plan = Plan {
        objective: "o".into(),
        workflow: "w".into(),
        workflow_version: 1,
        tasks: vec![first, second],
        max_parallel: 2,
    };
    let mut store = Store::open_in_memory().unwrap();
    let run = RunId::new();
    store.create_run(run, &plan, RunState::Draft).unwrap();
    let registry = crate::executor::CancelRegistry::default();
    let script = SharedScript::default();
    let mut engine = Engine::new(&mut store, run)
        .unwrap()
        .with_cancel_registry(registry.clone());
    engine.approve_plan().unwrap();
    crate::control::cancel(engine.store_mut(), run, "test", &registry).unwrap();
    let report = engine
        .step(&mut DifferentialExecutor {
            script: script.clone(),
        })
        .unwrap();
    assert_eq!(report.run_state, RunState::Cancelled);
    assert!(report.started.is_empty());
    drop(engine);
    let serial = snapshot(&store, &plan, run, script.log);
    for threads in [1, 4] {
        let mut store = Store::open_in_memory().unwrap();
        let run = RunId::new();
        store.create_run(run, &plan, RunState::Draft).unwrap();
        let registry = crate::executor::CancelRegistry::default();
        let script = SharedScript::default();
        let factory = DifferentialFactory {
            script: script.clone(),
        };
        let mut engine = Engine::new(&mut store, run)
            .unwrap()
            .with_cancel_registry(registry.clone());
        engine.approve_plan().unwrap();
        crate::control::cancel(engine.store_mut(), run, "test", &registry).unwrap();
        let report = engine
            .step_parallel(&factory, &mut crate::runtime::NoopSink, threads)
            .unwrap();
        assert_eq!(report.run_state, RunState::Cancelled);
        assert!(report.started.is_empty());
        drop(engine);
        let parallel = snapshot(&store, &plan, run, script.log);
        assert_snapshot_matches_serial(
            "场景 C 派发前取消",
            &plan,
            &format!("并发 {threads}"),
            &serial,
            &parallel,
        );
    }
}

fn run_cancel_during_check(
    plan: &Plan,
    workspace: &std::path::Path,
    marker: &std::path::Path,
    db: &std::path::Path,
    parallel: bool,
    threads: usize,
) -> RunSnapshot {
    let _ = std::fs::remove_file(marker);
    let run = RunId::new();
    Store::open(db)
        .unwrap()
        .create_run(run, plan, RunState::Draft)
        .unwrap();
    let registry = crate::executor::CancelRegistry::default();
    let canceller_db = db.to_path_buf();
    let canceller_registry = registry.clone();
    let canceller_marker = marker.to_path_buf();
    let canceller = std::thread::spawn(move || {
        let deadline = Instant::now() + Duration::from_secs(5);
        while !canceller_marker.exists() {
            assert!(Instant::now() < deadline, "引擎检查应在 5 秒内写出 marker");
            std::thread::sleep(Duration::from_millis(5));
        }
        crate::control::cancel(
            &mut Store::open(&canceller_db).unwrap(),
            run,
            "differential D",
            &canceller_registry,
        )
        .unwrap();
    });

    let mut store = Store::open(db).unwrap();
    let mut engine = Engine::recover_stale(&mut store, run, None)
        .unwrap()
        .with_cancel_registry(registry)
        .with_cancellation_db(db)
        .with_workspace(workspace);
    engine.approve_plan().unwrap();
    let log: ExecutionLog = Arc::new(Mutex::new(Vec::new()));
    let report = if parallel {
        let factory = CancelDuringCheckFactory {
            log: log.clone(),
            marker: marker.to_path_buf(),
        };
        engine
            .step_parallel(&factory, &mut crate::runtime::NoopSink, threads)
            .unwrap()
    } else {
        let mut executor = CancelDuringCheckExecutor {
            log: Some(log.clone()),
        };
        engine.step(&mut executor).unwrap()
    };
    assert_eq!(report.run_state, RunState::Cancelled);
    canceller.join().unwrap();
    drop(engine);
    snapshot(&store, plan, run, log)
}

/// 场景 D：检查期间取消。脚本先写 marker 再长睡，读任务等待取消；
/// 控制线程看到 marker 后取消 Run，串行与并行的任务终态必须一致且不触发返工。
#[test]
fn differential_d_cancel_during_check_is_equivalent() {
    let root = tempfile::tempdir().unwrap();
    let marker = root.path().join("check-started");
    let script = TaskSpec::new("checked", "dev", Access::Read)
        .script(&format!("touch {:?}; sleep 60", marker), &[]);
    let reader = TaskSpec::new("reader", "dev", Access::Read);
    let plan = Plan {
        objective: "o".into(),
        workflow: "w".into(),
        workflow_version: 1,
        tasks: vec![script, reader],
        max_parallel: 2,
    };

    let serial_dir = tempfile::tempdir().unwrap();
    let serial_ws = serial_dir.path().join("ws");
    std::fs::create_dir_all(&serial_ws).unwrap();
    let serial = run_cancel_during_check(
        &plan,
        &serial_ws,
        &marker,
        &serial_dir.path().join("serial.db"),
        false,
        1,
    );

    for threads in [1, 4] {
        let run_dir = tempfile::tempdir().unwrap();
        let run_ws = run_dir.path().join("ws");
        std::fs::create_dir_all(&run_ws).unwrap();
        let parallel = run_cancel_during_check(
            &plan,
            &run_ws,
            &marker,
            &run_dir.path().join(format!("parallel-{threads}.db")),
            true,
            threads,
        );
        assert_snapshot_matches_serial(
            "场景 D 检查期间取消",
            &plan,
            &format!("并发 {threads}"),
            &serial,
            &parallel,
        );
    }

    assert_eq!(serial.run_state, RunState::Cancelled);
    assert!(
        serial
            .events
            .iter()
            .all(|event| !event.kind.starts_with("rework.")),
        "检查期间取消不得触发返工"
    );
    assert!(
        serial
            .tasks
            .iter()
            .all(|task| task.state == TaskState::Cancelled),
        "检查期间取消后的任务终态应全部为 Cancelled"
    );
}
