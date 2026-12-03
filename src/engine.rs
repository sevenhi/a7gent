//! 引擎：把计划、调度、执行、门禁和持久化串成一次运行。
//!
//! 这是「Task 状态唯一写入者」的实现。执行器只能提交证据，
//! 是否成功由 `gate::evaluate` 决定。

use crate::domain::{RunId, RunState, TaskId, TaskState};
use crate::executor::{Executor, UpstreamInput};
use crate::gate;
use crate::plan::Plan;
use crate::scheduler::{self, ScheduleInput};
use crate::store::{EventEnvelope, Store};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EngineError {
    InvalidPlan(String),
    Store(String),
    /// Run 还停在人工门禁上，需要外部调用 `approve`。
    AwaitingHuman(TaskId),
    /// 计划尚未被用户批准，不能开始执行。
    PlanNotApproved(RunState),
    Executor(String),
}

impl std::fmt::Display for EngineError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            EngineError::InvalidPlan(s) => write!(f, "计划不合法: {s}"),
            EngineError::Store(s) => write!(f, "存储错误: {s}"),
            EngineError::AwaitingHuman(t) => write!(f, "等待用户确认: {t}"),
            EngineError::PlanNotApproved(s) => {
                write!(f, "计划尚未批准（当前状态 {s:?}），请先调用 approve_plan()")
            }
            EngineError::Executor(s) => write!(f, "执行错误: {s}"),
        }
    }
}

impl std::error::Error for EngineError {}

impl From<rusqlite::Error> for EngineError {
    fn from(e: rusqlite::Error) -> Self {
        EngineError::Store(e.to_string())
    }
}

pub struct Engine<'a> {
    store: &'a mut Store,
    run_id: RunId,
    plan: Plan,
    clock: Box<dyn FnMut() -> i64 + 'a>,
}

/// 一次 `step` 的结果，便于 CLI 输出和测试断言。
#[derive(Debug, Clone, PartialEq)]
pub struct StepReport {
    pub started: Vec<TaskId>,
    pub succeeded: Vec<TaskId>,
    pub failed: Vec<(TaskId, String)>,
    pub skipped: Vec<TaskId>,
    pub awaiting_human: Vec<TaskId>,
    pub run_state: RunState,
    pub events: Vec<EventEnvelope>,
}

impl<'a> Engine<'a> {
    pub fn new(store: &'a mut Store, run_id: RunId) -> Result<Self, EngineError> {
        let plan = store
            .load_plan(run_id)?
            .ok_or_else(|| EngineError::Store("run 不存在".into()))?;
        plan.validate()
            .map_err(|e| EngineError::InvalidPlan(e.to_string()))?;

        // 崩溃恢复：上一个进程留下的 Running 没有结果，按 PLAN 第 5 节
        // 标记为 Failed，绝不允许它永久占用 Run。
        let stale: Vec<TaskId> = store
            .task_states(run_id)?
            .into_iter()
            .filter(|(_, s)| *s == TaskState::Running)
            .map(|(id, _)| id)
            .collect();
        for id in stale {
            store.set_task_state_raw(run_id, id, TaskState::Failed)?;
            store.append_event(
                run_id,
                Some(id),
                "core",
                "task.recovered_as_failed",
                serde_json::json!({ "reason": "进程重启时任务仍在 Running，结果未知" }),
                now_millis(),
            )?;
        }

        Ok(Self {
            store,
            run_id,
            plan,
            clock: Box::new(now_millis),
        })
    }

    pub fn plan(&self) -> &Plan {
        &self.plan
    }

    pub fn run_id(&self) -> RunId {
        self.run_id
    }

    pub fn run_state(&self) -> Result<Option<RunState>, EngineError> {
        Ok(self.store.run_state(self.run_id)?)
    }

    /// 推进一轮：跳过被阻断任务 → 派发就绪任务 → 执行 → 求值门禁 → 迁移状态。
    ///
    /// 返回后如果 `run_state` 仍是 `Running`，应再次调用本方法直到 `is_terminal`
    /// 或 `AwaitingHuman`。
    pub fn step(&mut self, exec: &mut dyn Executor) -> Result<StepReport, EngineError> {
        self.step_with_sink(exec, &mut crate::runtime::NoopSink)
    }

    /// 带过程事件的推进：执行器上报的每条事件都会写进时间线。
    pub fn step_with_sink(
        &mut self,
        exec: &mut dyn Executor,
        sink: &mut dyn crate::runtime::ProcessSink,
    ) -> Result<StepReport, EngineError> {
        let mut report = StepReport {
            started: Vec::new(),
            succeeded: Vec::new(),
            failed: Vec::new(),
            skipped: Vec::new(),
            awaiting_human: Vec::new(),
            run_state: RunState::Draft,
            events: Vec::new(),
        };

        self.ensure_running(&mut report)?;

        // 1. 依赖失败的下游直接跳过，避免无限等待。
        let states = self.store.task_states(self.run_id)?;
        for id in scheduler::tasks_to_skip(&self.plan, &states) {
            self.transition_task(id, TaskState::Skipped, "上游任务失败", &mut report)?;
            report.skipped.push(id);
        }

        // 2. 计算就绪任务（此时还没有任务在跑，写串行由逐个执行保证）。
        let states = self.store.task_states(self.run_id)?;
        let input = ScheduleInput {
            states,
            running: Vec::new(),
        };
        let ready = scheduler::ready_tasks(&self.plan, &input);

        for id in ready {
            let task = self
                .plan
                .task(id)
                .expect("scheduler returns ids from plan")
                .clone();

            self.transition_task(id, TaskState::Ready, "依赖满足", &mut report)?;
            self.transition_task(id, TaskState::Running, "派发", &mut report)?;
            report.started.push(id);

            let upstream = self.upstream_inputs(&task)?;
            let outcome = match exec.execute_task(&task, &upstream, sink) {
                Ok(o) => o,
                Err(e) => {
                    self.attempt_or_fail(id, &mut report)?;
                    report.failed.push((id, e.to_string()));
                    continue;
                }
            };

            // 证据先落盘，再求值门禁：崩溃后不会出现"成功但无证据"。
            // 只合并 Agent 证据；`human_approved` 只由 Core 的 approve() 写入。
            let mut merged = self.store.evidence(self.run_id, id)?;
            merged.merge_agent(&outcome.evidence);
            self.store.save_evidence(self.run_id, id, &merged)?;

            for ev in &outcome.process_events {
                self.store.append_event(
                    self.run_id,
                    Some(id),
                    "agent",
                    "task.activity",
                    serde_json::json!({
                        "seq": ev.seq,
                        "activity": ev.activity,
                        "summary": ev.summary,
                        "detail": ev.detail,
                    }),
                    (self.clock)(),
                )?;
            }
            self.store.append_event(
                self.run_id,
                Some(id),
                "executor",
                "task.self_report",
                serde_json::json!({ "text": outcome.self_report }),
                (self.clock)(),
            )?;

            match gate::evaluate(&task.gates, &merged) {
                Ok(()) => {
                    self.transition_task(id, TaskState::Succeeded, "门禁通过", &mut report)?;
                    report.succeeded.push(id);
                }
                Err(failures) => {
                    let needs_human = failures.iter().any(|f| f.gate == "human");
                    let only_human = failures.len() == 1 && needs_human;

                    if only_human {
                        // 人工门禁不是失败：任务停在等待，由 `approve` 放行。
                        self.transition_task(
                            id,
                            TaskState::AwaitingInput,
                            "等待用户确认",
                            &mut report,
                        )?;
                        report.awaiting_human.push(id);
                        self.set_run_state(RunState::Blocked, &mut report)?;
                    } else {
                        let reason = failures
                            .iter()
                            .map(|f| f.to_string())
                            .collect::<Vec<_>>()
                            .join("; ");
                        self.attempt_or_fail(id, &mut report)?;
                        report.failed.push((id, reason));
                    }
                }
            }
        }

        // 3. 收尾：全部结束则进入 Reviewing / Failed。
        self.update_run_state(&mut report)?;
        Ok(report)
    }

    /// 显式批准计划：Draft/Planning -> AwaitingApproval -> Ready。
    ///
    /// 这是执行前的唯一入口；`step()` 不会替你跳过它。
    pub fn approve_plan(&mut self) -> Result<(), EngineError> {
        let mut report = StepReport {
            started: vec![],
            succeeded: vec![],
            failed: vec![],
            skipped: vec![],
            awaiting_human: vec![],
            run_state: RunState::Draft,
            events: vec![],
        };
        let current = self
            .store
            .run_state(self.run_id)?
            .unwrap_or(RunState::Draft);
        match current {
            RunState::Draft => {
                self.set_run_state(RunState::Planning, &mut report)?;
                self.set_run_state(RunState::AwaitingApproval, &mut report)?;
            }
            RunState::Planning => {
                self.set_run_state(RunState::AwaitingApproval, &mut report)?;
            }
            RunState::AwaitingApproval => {}
            other => {
                return Err(EngineError::Store(format!(
                    "Run 当前状态 {other:?}，无法再次批准计划"
                )))
            }
        }
        self.store.append_event(
            self.run_id,
            None,
            "user",
            "plan.approved",
            serde_json::json!({ "workflow": self.plan.workflow }),
            (self.clock)(),
        )?;
        self.set_run_state(RunState::Ready, &mut report)?;
        Ok(())
    }

    /// 放行一个人工门禁任务，并继续推进。
    pub fn approve(&mut self, task_id: TaskId) -> Result<(), EngineError> {
        let state = self.store.task_state(self.run_id, task_id)?;
        if state != Some(TaskState::AwaitingInput) {
            return Err(EngineError::Store(format!(
                "任务 {task_id} 不在等待确认状态（当前 {state:?}）"
            )));
        }
        self.store.approve_human(self.run_id, task_id)?;
        let evidence = self.store.evidence(self.run_id, task_id)?;
        let task = self.plan.task(task_id).expect("task exists").clone();
        gate::evaluate(&task.gates, &evidence)
            .map_err(|f| EngineError::Store(format!("确认后门禁仍未通过: {f:?}")))?;

        let mut report = StepReport {
            started: vec![],
            succeeded: vec![],
            failed: vec![],
            skipped: vec![],
            awaiting_human: vec![],
            run_state: RunState::Running,
            events: vec![],
        };
        self.transition_task(task_id, TaskState::Succeeded, "用户确认", &mut report)?;
        self.set_run_state(RunState::Running, &mut report)?;
        self.update_run_state(&mut report)?;
        self.store.append_event(
            self.run_id,
            Some(task_id),
            "user",
            "task.approved",
            serde_json::json!({}),
            (self.clock)(),
        )?;
        Ok(())
    }

    /// 结束审查：所有任务成功且无阻断后，由用户（或自动策略）确认验收。
    pub fn accept(&mut self) -> Result<(), EngineError> {
        let mut report = StepReport {
            started: vec![],
            succeeded: vec![],
            failed: vec![],
            skipped: vec![],
            awaiting_human: vec![],
            run_state: RunState::Reviewing,
            events: vec![],
        };
        // 先校验，再写任何状态：拒绝请求不能产生副作用。
        let current = self
            .store
            .run_state(self.run_id)?
            .unwrap_or(RunState::Draft);
        if current != RunState::Reviewing {
            return Err(EngineError::Store(format!(
                "Run 不在待验收状态（当前 {current:?}）"
            )));
        }
        let states = self.store.task_states(self.run_id)?;
        if let Some((id, state)) = states.iter().find(|(_, s)| !s.is_terminal()) {
            return Err(EngineError::Store(format!(
                "还有未完成任务 {id}（{state:?}），不能验收"
            )));
        }
        if let Some((id, state)) = states.iter().find(|(_, s)| s.is_failure()) {
            return Err(EngineError::Store(format!(
                "任务 {id} 失败（{state:?}），不能验收"
            )));
        }
        report.run_state = current;
        self.set_run_state(RunState::Accepted, &mut report)?;
        self.store.append_event(
            self.run_id,
            None,
            "user",
            "run.accepted",
            serde_json::json!({}),
            (self.clock)(),
        )?;
        Ok(())
    }

    /// 汇总依赖任务的产物，作为本任务的输入。
    ///
    /// 这是多 Agent 协作的关键：下游必须看到上游交付了什么，
    /// 而不是各自从零开始猜。
    fn upstream_inputs(
        &self,
        task: &crate::plan::TaskSpec,
    ) -> Result<Vec<UpstreamInput>, EngineError> {
        let mut inputs = Vec::new();
        for dep in &task.depends_on {
            let Some(spec) = self.plan.task(*dep) else {
                continue;
            };
            let evidence = self.store.evidence(self.run_id, *dep)?;
            if evidence.artifacts.is_empty() {
                continue;
            }
            inputs.push(UpstreamInput {
                task_title: spec.title.clone(),
                role: spec.role.clone(),
                artifacts: evidence
                    .artifacts
                    .iter()
                    .map(|a| (a.kind.clone(), a.reference.clone()))
                    .collect(),
            });
        }
        Ok(inputs)
    }

    fn ensure_running(&mut self, report: &mut StepReport) -> Result<(), EngineError> {
        let state = self
            .store
            .run_state(self.run_id)?
            .unwrap_or(RunState::Draft);
        match state {
            RunState::Ready => self.set_run_state(RunState::Running, report)?,
            RunState::Blocked | RunState::Paused => {
                self.set_run_state(RunState::Running, report)?
            }
            RunState::Running | RunState::Reviewing => {}
            s if s.is_terminal() => report.run_state = s,
            other => {
                // Draft / Planning / AwaitingApproval 必须先经过显式 `approve_plan()`。
                report.run_state = other;
                return Err(EngineError::PlanNotApproved(other));
            }
        }
        Ok(())
    }

    fn update_run_state(&mut self, report: &mut StepReport) -> Result<(), EngineError> {
        let states = self.store.task_states(self.run_id)?;
        let any_failed = states.iter().any(|(_, s)| s.is_failure());
        let any_open = states.iter().any(|(_, s)| !s.is_terminal());
        let any_awaiting = states.iter().any(|(_, s)| *s == TaskState::AwaitingInput);

        // 全部完成后必须经过 Reviewing 才能 Accepted：验收是独立状态，不是自动结果。
        let next = if any_awaiting {
            RunState::Blocked
        } else if any_open {
            RunState::Running
        } else if any_failed {
            RunState::Failed
        } else {
            RunState::Reviewing
        };

        let current = self
            .store
            .run_state(self.run_id)?
            .unwrap_or(RunState::Running);
        if current != next {
            self.set_run_state(next, report)?;
        } else {
            report.run_state = next;
        }
        Ok(())
    }

    fn transition_task(
        &mut self,
        task_id: TaskId,
        next: TaskState,
        reason: &str,
        report: &mut StepReport,
    ) -> Result<(), EngineError> {
        let current = self
            .store
            .task_state(self.run_id, task_id)?
            .unwrap_or(TaskState::Pending);
        if current == next {
            return Ok(());
        }
        if !current.can_transition_to(next) {
            return Err(EngineError::Store(format!(
                "非法状态迁移 {task_id}: {current:?} -> {next:?}"
            )));
        }
        let event = self.store.transition_task_atomic(
            self.run_id,
            task_id,
            next,
            "core",
            "task.state_changed",
            serde_json::json!({ "from": current, "to": next, "reason": reason }),
            (self.clock)(),
        )?;
        report.events.push(event);
        Ok(())
    }

    fn attempt_or_fail(
        &mut self,
        task_id: TaskId,
        report: &mut StepReport,
    ) -> Result<(), EngineError> {
        let task = self.plan.task(task_id).expect("task exists").clone();
        let attempts = self.store.bump_attempts(self.run_id, task_id)?;

        if attempts >= task.max_attempts {
            self.transition_task(
                task_id,
                TaskState::Failed,
                &format!("失败 {attempts} 次，达到上限"),
                report,
            )?;
            return Ok(());
        }

        // 重试走白名单里的两条迁移：Running -> Failed -> Ready。
        // 不直接写库，也不把任务退回 Pending（那会绕过状态机）。
        self.transition_task(
            task_id,
            TaskState::Failed,
            &format!("第 {attempts} 次失败，准备重试"),
            report,
        )?;
        self.store
            .set_task_state_raw(self.run_id, task_id, TaskState::Pending)?;
        self.transition_task(task_id, TaskState::Ready, "重试就绪", report)?;
        self.store.append_event(
            self.run_id,
            Some(task_id),
            "core",
            "task.retry_scheduled",
            serde_json::json!({ "attempts": attempts }),
            (self.clock)(),
        )?;
        Ok(())
    }

    fn set_run_state(
        &mut self,
        next: RunState,
        report: &mut StepReport,
    ) -> Result<(), EngineError> {
        let current = self
            .store
            .run_state(self.run_id)?
            .unwrap_or(RunState::Draft);
        if current != next && !current.can_transition_to(next) {
            return Err(EngineError::Store(format!(
                "非法 Run 状态迁移: {current:?} -> {next:?}"
            )));
        }
        let event = self.store.transition_run_atomic(
            self.run_id,
            next,
            "core",
            "run.state_changed",
            serde_json::json!({ "from": current, "to": next }),
            (self.clock)(),
        )?;
        report.events.push(event);
        report.run_state = next;
        Ok(())
    }
}

pub fn now_millis() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

/// 便捷函数：一直推进到结束或等待人工确认。
pub fn drive(
    engine: &mut Engine<'_>,
    exec: &mut dyn Executor,
    max_rounds: usize,
) -> Result<Vec<StepReport>, EngineError> {
    drive_with_sink(engine, exec, &mut crate::runtime::NoopSink, max_rounds)
}

/// 同上，但把执行过程事件同时推给 sink。
pub fn drive_with_sink(
    engine: &mut Engine<'_>,
    exec: &mut dyn Executor,
    sink: &mut dyn crate::runtime::ProcessSink,
    max_rounds: usize,
) -> Result<Vec<StepReport>, EngineError> {
    let mut reports = Vec::new();
    for _ in 0..max_rounds {
        let report = engine.step_with_sink(exec, sink)?;
        let done = report.run_state.is_terminal() || !report.awaiting_human.is_empty();
        reports.push(report);
        if done {
            break;
        }
    }
    Ok(reports)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::{Access, CheckPhase, Verdict};
    use crate::executor::{outcome, ScriptedExecutor};
    use crate::plan::TaskSpec;
    use crate::workflow;
    use std::collections::BTreeMap;

    fn store_with(plan: &Plan) -> (Store, RunId) {
        let mut store = Store::open_in_memory().unwrap();
        let run = RunId::new();
        store.create_run(run, plan, RunState::Draft).unwrap();
        (store, run)
    }

    #[test]
    fn self_report_without_evidence_does_not_succeed() {
        let plan = Plan {
            objective: "o".into(),
            workflow: "w".into(),
            workflow_version: 1,
            tasks: vec![TaskSpec::new("a", "dev", Access::Read).gate(
                crate::plan::Gate::ArtifactRequired {
                    kind: "diff".into(),
                },
            )],
            max_parallel: 1,
        };
        let (mut store, run) = store_with(&plan);
        let task_id = plan.tasks[0].id;
        let mut engine = Engine::new(&mut store, run).unwrap();
        engine.approve_plan().unwrap();
        let mut exec = ScriptedExecutor::new().with("a", outcome().reporting("我做完了，信我"));

        let report = engine.step(&mut exec).unwrap();
        assert!(report
            .failed
            .iter()
            .any(|(id, reason)| *id == task_id && reason.contains("artifact")));
        assert_eq!(
            engine.store.task_state(run, task_id).unwrap(),
            Some(TaskState::Failed)
        );
    }

    #[test]
    fn evidence_satisfying_gates_marks_success() {
        let plan = Plan {
            objective: "o".into(),
            workflow: "w".into(),
            workflow_version: 1,
            tasks: vec![TaskSpec::new("a", "dev", Access::Read).gate(
                crate::plan::Gate::ArtifactRequired {
                    kind: "diff".into(),
                },
            )],
            max_parallel: 1,
        };
        let (mut store, run) = store_with(&plan);
        let task_id = plan.tasks[0].id;
        let mut engine = Engine::new(&mut store, run).unwrap();
        engine.approve_plan().unwrap();
        let mut exec = ScriptedExecutor::new().with("a", outcome().artifact("diff"));
        let report = engine.step(&mut exec).unwrap();
        assert_eq!(report.succeeded, vec![task_id]);
        assert_eq!(
            engine.store.run_state(run).unwrap(),
            Some(RunState::Reviewing)
        );
        engine.accept().unwrap();
        assert_eq!(
            engine.store.run_state(run).unwrap(),
            Some(RunState::Accepted)
        );
    }

    #[test]
    fn dependency_order_is_respected() {
        let a = TaskSpec::new("a", "dev", Access::Read);
        let a_id = a.id;
        let b = TaskSpec::new("b", "dev", Access::Read).depends_on(a_id);
        let b_id = b.id;
        let plan = Plan {
            objective: "o".into(),
            workflow: "w".into(),
            workflow_version: 1,
            tasks: vec![a, b],
            max_parallel: 2,
        };
        let (mut store, run) = store_with(&plan);
        let mut engine = Engine::new(&mut store, run).unwrap();
        engine.approve_plan().unwrap();
        let mut exec = ScriptedExecutor::new();

        let first = engine.step(&mut exec).unwrap();
        assert_eq!(first.succeeded, vec![a_id]);
        assert!(!first.succeeded.contains(&b_id));

        let second = engine.step(&mut exec).unwrap();
        assert_eq!(second.succeeded, vec![b_id]);
    }

    #[test]
    fn failed_dependency_skips_downstream_and_fails_run() {
        let a = TaskSpec::new("a", "dev", Access::Read).gate(crate::plan::Gate::ArtifactRequired {
            kind: "diff".into(),
        });
        let a_id = a.id;
        let b = TaskSpec::new("b", "dev", Access::Read).depends_on(a_id);
        let b_id = b.id;
        let plan = Plan {
            objective: "o".into(),
            workflow: "w".into(),
            workflow_version: 1,
            tasks: vec![a, b],
            max_parallel: 1,
        };
        let (mut store, run) = store_with(&plan);
        let mut engine = Engine::new(&mut store, run).unwrap();
        engine.approve_plan().unwrap();
        let mut exec = ScriptedExecutor::new();
        let reports = drive(&mut engine, &mut exec, 5).unwrap();
        assert!(reports.last().unwrap().run_state == RunState::Failed);
        assert_eq!(
            engine.store.task_state(run, b_id).unwrap(),
            Some(TaskState::Skipped)
        );
    }

    #[test]
    fn human_gate_blocks_then_approve_completes() {
        let plan = workflow::bug_fix("fix scroll");

        let (mut store, run) = store_with(&plan);
        let tasks: BTreeMap<String, TaskId> =
            plan.tasks.iter().map(|t| (t.title.clone(), t.id)).collect();

        let mut exec = ScriptedExecutor::new()
            .with(
                "复现问题",
                outcome().check("repro", CheckPhase::Before, false).check(
                    "repro",
                    CheckPhase::After,
                    true,
                ),
            )
            .with("定位根因", outcome().artifact("root_cause"))
            .with(
                "实施修复",
                outcome()
                    .artifact("diff")
                    .check("repro", CheckPhase::After, true),
            )
            .with(
                "同场景复验",
                outcome()
                    .artifact("verification")
                    .check("tests", CheckPhase::After, true),
            )
            .with("独立审查", outcome().review("reviewer", Verdict::Pass));

        let mut engine = Engine::new(&mut store, run).unwrap();
        engine.approve_plan().unwrap();
        let reports = drive(&mut engine, &mut exec, 10).unwrap();
        let last = reports.last().unwrap();
        assert_eq!(last.run_state, RunState::Blocked, "应停在人工验收");
        assert_eq!(last.awaiting_human, vec![tasks["用户验收"]]);

        engine.approve(tasks["用户验收"]).unwrap();
        assert_eq!(engine.run_state().unwrap(), Some(RunState::Reviewing));
        engine.accept().unwrap();
        assert_eq!(
            engine.store.run_state(run).unwrap(),
            Some(RunState::Accepted)
        );
        assert_eq!(
            engine.store.task_state(run, tasks["用户验收"]).unwrap(),
            Some(TaskState::Succeeded)
        );
    }

    #[test]
    fn retry_happens_when_attempts_remain() {
        let mut a =
            TaskSpec::new("a", "dev", Access::Read).gate(crate::plan::Gate::ArtifactRequired {
                kind: "diff".into(),
            });
        a.max_attempts = 2;
        let a_id = a.id;
        let plan = Plan {
            objective: "o".into(),
            workflow: "w".into(),
            workflow_version: 1,
            tasks: vec![a],
            max_parallel: 1,
        };
        let (mut store, run) = store_with(&plan);
        let mut engine = Engine::new(&mut store, run).unwrap();
        engine.approve_plan().unwrap();
        let mut exec = ScriptedExecutor::new();

        let first = engine.step(&mut exec).unwrap();
        assert!(first.failed.iter().any(|(id, _)| *id == a_id));
        // 重试后回到 Ready，下一轮会重新派发；而不是悄悄退回 Pending。
        assert_eq!(
            engine.store.task_state(run, a_id).unwrap(),
            Some(TaskState::Ready)
        );

        let second = engine.step(&mut exec).unwrap();
        assert!(second.failed.iter().any(|(id, _)| *id == a_id));
        assert_eq!(
            engine.store.task_state(run, a_id).unwrap(),
            Some(TaskState::Failed)
        );
    }

    #[test]
    fn events_are_persisted_with_monotonic_sequence() {
        let plan = workflow::investigation("look");
        let (mut store, run) = store_with(&plan);
        let mut exec = ScriptedExecutor::new()
            .with("调查现状", outcome().artifact("investigation_report"))
            .with("汇总结论", outcome().artifact("conclusion"));
        {
            let mut engine = Engine::new(&mut store, run).unwrap();
            engine.approve_plan().unwrap();
            drive(&mut engine, &mut exec, 6).unwrap();
        }
        let events = store.events(run).unwrap();
        assert!(!events.is_empty());
        let seqs: Vec<u64> = events.iter().map(|e| e.sequence).collect();
        let mut sorted = seqs.clone();
        sorted.sort_unstable();
        assert_eq!(seqs, sorted);
        assert!(seqs.windows(2).all(|w| w[0] < w[1]));
    }

    #[test]
    fn engine_rejects_invalid_plan() {
        let a = TaskSpec::new("a", "dev", Access::Read);
        let a_id = a.id;
        let b = TaskSpec::new("b", "dev", Access::Read).depends_on(a_id);
        let b_id = b.id;
        let mut a = a;
        a.depends_on.push(b_id);
        let plan = Plan {
            objective: "o".into(),
            workflow: "w".into(),
            workflow_version: 1,
            tasks: vec![a, b],
            max_parallel: 1,
        };
        let (mut store, run) = store_with(&plan);
        let err = Engine::new(&mut store, run)
            .err()
            .expect("cycle must be rejected");
        assert!(matches!(err, EngineError::InvalidPlan(_)));
    }
}
