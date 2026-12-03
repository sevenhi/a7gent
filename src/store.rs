//! SQLite 持久化。
//!
//! 不变式：
//! - Run 与 Task 的状态只通过本模块的 `set_*_state` 写入。
//! - 事件的 `sequence` 由数据库在事务内分配，调用方不维护计数器。
//! - 证据（产物、检查、评审）与状态分开存，避免"状态成功但证据丢失"。

use crate::domain::{
    Artifact, CheckResult, EventId, Review, RunId, RunState, TaskEvidence, TaskId, TaskState,
};
use crate::plan::{Plan, TaskSpec};
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use std::path::Path;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EventEnvelope {
    pub event_id: EventId,
    pub sequence: u64,
    pub ts_millis: i64,
    pub run_id: RunId,
    pub task_id: Option<TaskId>,
    pub actor: String,
    pub kind: String,
    pub payload: serde_json::Value,
}

pub struct Store {
    conn: Connection,
}

impl Store {
    pub fn open(path: impl AsRef<Path>) -> rusqlite::Result<Self> {
        Self::from_connection(Connection::open(path)?)
    }

    pub fn open_in_memory() -> rusqlite::Result<Self> {
        Self::from_connection(Connection::open_in_memory()?)
    }

    fn from_connection(conn: Connection) -> rusqlite::Result<Self> {
        conn.execute_batch(
            r#"
            PRAGMA foreign_keys = ON;
            PRAGMA busy_timeout = 5000;

            CREATE TABLE IF NOT EXISTS runs (
                id TEXT PRIMARY KEY,
                objective TEXT NOT NULL,
                workflow TEXT NOT NULL,
                workflow_version INTEGER NOT NULL,
                max_parallel INTEGER NOT NULL,
                state TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS tasks (
                run_id TEXT NOT NULL,
                id TEXT NOT NULL,
                spec TEXT NOT NULL,
                state TEXT NOT NULL,
                attempts INTEGER NOT NULL DEFAULT 0,
                evidence TEXT NOT NULL DEFAULT '{}',
                PRIMARY KEY (run_id, id),
                FOREIGN KEY (run_id) REFERENCES runs(id)
            );

            CREATE TABLE IF NOT EXISTS events (
                run_id TEXT NOT NULL,
                sequence INTEGER NOT NULL,
                event_id TEXT NOT NULL,
                ts_millis INTEGER NOT NULL,
                task_id TEXT,
                actor TEXT NOT NULL,
                kind TEXT NOT NULL,
                payload TEXT NOT NULL,
                PRIMARY KEY (run_id, sequence),
                FOREIGN KEY (run_id) REFERENCES runs(id)
            );
            "#,
        )?;
        Ok(Self { conn })
    }

    pub fn create_run(
        &mut self,
        run_id: RunId,
        plan: &Plan,
        state: RunState,
    ) -> rusqlite::Result<()> {
        let tx = self.conn.transaction()?;
        tx.execute(
            "INSERT INTO runs (id, objective, workflow, workflow_version, max_parallel, state)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            params![
                run_id.to_string(),
                plan.objective,
                plan.workflow,
                plan.workflow_version,
                plan.max_parallel as i64,
                json(&state),
            ],
        )?;
        for task in &plan.tasks {
            tx.execute(
                "INSERT INTO tasks (run_id, id, spec, state, attempts, evidence)
                 VALUES (?1, ?2, ?3, ?4, 0, '{}')",
                params![
                    run_id.to_string(),
                    task.id.to_string(),
                    json(task),
                    json(&TaskState::Pending),
                ],
            )?;
        }
        tx.commit()
    }

    pub fn run_state(&self, run_id: RunId) -> rusqlite::Result<Option<RunState>> {
        self.conn
            .query_row(
                "SELECT state FROM runs WHERE id = ?1",
                params![run_id.to_string()],
                |r| r.get::<_, String>(0),
            )
            .optional()
            .map(|v| v.map(|s| from_json(&s)))
    }

    pub fn load_plan(&self, run_id: RunId) -> rusqlite::Result<Option<Plan>> {
        let header: Option<(String, String, i64, i64)> = self
            .conn
            .query_row(
                "SELECT objective, workflow, workflow_version, max_parallel
                 FROM runs WHERE id = ?1",
                params![run_id.to_string()],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .optional()?;
        let Some((objective, workflow, workflow_version, max_parallel)) = header else {
            return Ok(None);
        };

        let mut stmt = self
            .conn
            .prepare("SELECT spec FROM tasks WHERE run_id = ?1 ORDER BY rowid ASC")?;
        let tasks = stmt
            .query_map(params![run_id.to_string()], |r| {
                Ok(from_json::<TaskSpec>(&r.get::<_, String>(0)?))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;

        Ok(Some(Plan {
            objective,
            workflow,
            workflow_version: workflow_version as u32,
            tasks,
            max_parallel: max_parallel as usize,
        }))
    }

    pub fn task_state(
        &self,
        run_id: RunId,
        task_id: TaskId,
    ) -> rusqlite::Result<Option<TaskState>> {
        self.conn
            .query_row(
                "SELECT state FROM tasks WHERE run_id = ?1 AND id = ?2",
                params![run_id.to_string(), task_id.to_string()],
                |r| r.get::<_, String>(0),
            )
            .optional()
            .map(|v| v.map(|s| from_json(&s)))
    }

    pub fn task_states(&self, run_id: RunId) -> rusqlite::Result<Vec<(TaskId, TaskState)>> {
        let mut stmt = self
            .conn
            .prepare("SELECT id, state FROM tasks WHERE run_id = ?1 ORDER BY rowid ASC")?;
        let rows = stmt
            .query_map(params![run_id.to_string()], |r| {
                let id = r
                    .get::<_, String>(0)?
                    .parse::<TaskId>()
                    .expect("id written by us");
                Ok((id, from_json::<TaskState>(&r.get::<_, String>(1)?)))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(rows)
    }

    /// 仅供引擎内部使用：外部模块不能直接改 Task 状态。
    pub(crate) fn set_task_state_raw(
        &mut self,
        run_id: RunId,
        task_id: TaskId,
        state: TaskState,
    ) -> rusqlite::Result<()> {
        self.conn.execute(
            "UPDATE tasks SET state = ?1 WHERE run_id = ?2 AND id = ?3",
            params![json(&state), run_id.to_string(), task_id.to_string()],
        )?;
        Ok(())
    }

    pub fn attempts(&self, run_id: RunId, task_id: TaskId) -> rusqlite::Result<u32> {
        self.conn
            .query_row(
                "SELECT attempts FROM tasks WHERE run_id = ?1 AND id = ?2",
                params![run_id.to_string(), task_id.to_string()],
                |r| r.get::<_, i64>(0),
            )
            .map(|v| v as u32)
    }

    pub fn bump_attempts(&mut self, run_id: RunId, task_id: TaskId) -> rusqlite::Result<u32> {
        self.conn.execute(
            "UPDATE tasks SET attempts = attempts + 1 WHERE run_id = ?1 AND id = ?2",
            params![run_id.to_string(), task_id.to_string()],
        )?;
        self.attempts(run_id, task_id)
    }

    pub fn evidence(&self, run_id: RunId, task_id: TaskId) -> rusqlite::Result<TaskEvidence> {
        let raw: Option<String> = self
            .conn
            .query_row(
                "SELECT evidence FROM tasks WHERE run_id = ?1 AND id = ?2",
                params![run_id.to_string(), task_id.to_string()],
                |r| r.get(0),
            )
            .optional()?;
        Ok(raw.map(|s| from_json(&s)).unwrap_or_default())
    }

    pub fn save_evidence(
        &mut self,
        run_id: RunId,
        task_id: TaskId,
        evidence: &TaskEvidence,
    ) -> rusqlite::Result<()> {
        self.conn.execute(
            "UPDATE tasks SET evidence = ?1 WHERE run_id = ?2 AND id = ?3",
            params![json(evidence), run_id.to_string(), task_id.to_string()],
        )?;
        Ok(())
    }

    pub fn record_artifact(
        &mut self,
        run_id: RunId,
        task_id: TaskId,
        artifact: &Artifact,
    ) -> rusqlite::Result<()> {
        let mut evidence = self.evidence(run_id, task_id)?;
        evidence.artifacts.push(artifact.clone());
        self.save_evidence(run_id, task_id, &evidence)
    }

    pub fn record_check(
        &mut self,
        run_id: RunId,
        task_id: TaskId,
        check: &CheckResult,
    ) -> rusqlite::Result<()> {
        let mut evidence = self.evidence(run_id, task_id)?;
        evidence.checks.push(check.clone());
        self.save_evidence(run_id, task_id, &evidence)
    }

    pub fn record_review(
        &mut self,
        run_id: RunId,
        task_id: TaskId,
        review: &Review,
    ) -> rusqlite::Result<()> {
        let mut evidence = self.evidence(run_id, task_id)?;
        evidence.reviews.push(review.clone());
        self.save_evidence(run_id, task_id, &evidence)
    }

    pub fn approve_human(&mut self, run_id: RunId, task_id: TaskId) -> rusqlite::Result<()> {
        let mut evidence = self.evidence(run_id, task_id)?;
        evidence.human_approved = true;
        self.save_evidence(run_id, task_id, &evidence)
    }

    /// 状态迁移与对应事件在同一事务内写入。
    ///
    /// 崩溃恢复看到的状态一定伴随事件；不会出现"状态变了但时间线里没有"。
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn transition_task_atomic(
        &mut self,
        run_id: RunId,
        task_id: TaskId,
        next: TaskState,
        actor: &str,
        kind: &str,
        payload: serde_json::Value,
        ts_millis: i64,
    ) -> rusqlite::Result<EventEnvelope> {
        let tx = self.conn.transaction()?;
        tx.execute(
            "UPDATE tasks SET state = ?1 WHERE run_id = ?2 AND id = ?3",
            params![json(&next), run_id.to_string(), task_id.to_string()],
        )?;
        let next_seq: i64 = tx.query_row(
            "SELECT COALESCE(MAX(sequence), 0) + 1 FROM events WHERE run_id = ?1",
            params![run_id.to_string()],
            |r| r.get(0),
        )?;
        let event = EventEnvelope {
            event_id: EventId::new(),
            sequence: next_seq as u64,
            ts_millis,
            run_id,
            task_id: Some(task_id),
            actor: actor.to_string(),
            kind: kind.to_string(),
            payload: payload.clone(),
        };
        tx.execute(
            "INSERT INTO events
                (run_id, sequence, event_id, ts_millis, task_id, actor, kind, payload)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
            params![
                run_id.to_string(),
                next_seq,
                event.event_id.to_string(),
                ts_millis,
                task_id.to_string(),
                actor,
                kind,
                payload.to_string(),
            ],
        )?;
        tx.commit()?;
        Ok(event)
    }

    /// Run 状态迁移与事件同事务写入。
    pub(crate) fn transition_run_atomic(
        &mut self,
        run_id: RunId,
        next: RunState,
        actor: &str,
        kind: &str,
        payload: serde_json::Value,
        ts_millis: i64,
    ) -> rusqlite::Result<EventEnvelope> {
        let tx = self.conn.transaction()?;
        tx.execute(
            "UPDATE runs SET state = ?1 WHERE id = ?2",
            params![json(&next), run_id.to_string()],
        )?;
        let next_seq: i64 = tx.query_row(
            "SELECT COALESCE(MAX(sequence), 0) + 1 FROM events WHERE run_id = ?1",
            params![run_id.to_string()],
            |r| r.get(0),
        )?;
        let event = EventEnvelope {
            event_id: EventId::new(),
            sequence: next_seq as u64,
            ts_millis,
            run_id,
            task_id: None,
            actor: actor.to_string(),
            kind: kind.to_string(),
            payload: payload.clone(),
        };
        tx.execute(
            "INSERT INTO events
                (run_id, sequence, event_id, ts_millis, task_id, actor, kind, payload)
             VALUES (?1, ?2, ?3, ?4, NULL, ?5, ?6, ?7)",
            params![
                run_id.to_string(),
                next_seq,
                event.event_id.to_string(),
                ts_millis,
                actor,
                kind,
                payload.to_string(),
            ],
        )?;
        tx.commit()?;
        Ok(event)
    }

    /// 追加事件；`sequence` 在事务内分配，调用方无需维护。
    pub fn append_event(
        &mut self,
        run_id: RunId,
        task_id: Option<TaskId>,
        actor: &str,
        kind: &str,
        payload: serde_json::Value,
        ts_millis: i64,
    ) -> rusqlite::Result<EventEnvelope> {
        let tx = self.conn.transaction()?;
        let next: i64 = tx.query_row(
            "SELECT COALESCE(MAX(sequence), 0) + 1 FROM events WHERE run_id = ?1",
            params![run_id.to_string()],
            |r| r.get(0),
        )?;
        let event = EventEnvelope {
            event_id: EventId::new(),
            sequence: next as u64,
            ts_millis,
            run_id,
            task_id,
            actor: actor.to_string(),
            kind: kind.to_string(),
            payload: payload.clone(),
        };
        tx.execute(
            "INSERT INTO events
                (run_id, sequence, event_id, ts_millis, task_id, actor, kind, payload)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
            params![
                run_id.to_string(),
                next,
                event.event_id.to_string(),
                ts_millis,
                task_id.map(|t| t.to_string()),
                actor,
                kind,
                payload.to_string(),
            ],
        )?;
        tx.commit()?;
        Ok(event)
    }

    pub fn events(&self, run_id: RunId) -> rusqlite::Result<Vec<EventEnvelope>> {
        let mut stmt = self.conn.prepare(
            "SELECT sequence, event_id, ts_millis, task_id, actor, kind, payload
             FROM events WHERE run_id = ?1 ORDER BY sequence ASC",
        )?;
        let rows = stmt
            .query_map(params![run_id.to_string()], |r| {
                let seq: i64 = r.get(0)?;
                let event_id: String = r.get(1)?;
                let task_id: Option<String> = r.get(3)?;
                Ok(EventEnvelope {
                    sequence: seq as u64,
                    event_id: event_id.parse::<EventId>().expect("id written by us"),
                    ts_millis: r.get(2)?,
                    run_id,
                    task_id: task_id.map(|t| t.parse::<TaskId>().expect("id written by us")),
                    actor: r.get(4)?,
                    kind: r.get(5)?,
                    payload: from_json(&r.get::<_, String>(6)?),
                })
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(rows)
    }
}

fn json<T: Serialize>(value: &T) -> String {
    serde_json::to_string(value).expect("serializable value")
}

fn from_json<T: for<'de> Deserialize<'de>>(raw: &str) -> T {
    serde_json::from_str(raw).expect("value written by this module")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::Access;
    use crate::plan::TaskSpec;

    fn plan() -> Plan {
        let a = TaskSpec::new("a", "dev", Access::Read);
        let a_id = a.id;
        let b = TaskSpec::new("b", "dev", Access::Write).depends_on(a_id);
        Plan {
            objective: "ship it".into(),
            workflow: "feature".into(),
            workflow_version: 3,
            tasks: vec![a, b],
            max_parallel: 2,
        }
    }

    #[test]
    fn roundtrip_plan() {
        let mut store = Store::open_in_memory().unwrap();
        let run = RunId::new();
        let p = plan();
        store.create_run(run, &p, RunState::Draft).unwrap();
        let loaded = store.load_plan(run).unwrap().unwrap();
        assert_eq!(loaded, p);
    }

    #[test]
    fn initial_task_state_is_pending() {
        let mut store = Store::open_in_memory().unwrap();
        let run = RunId::new();
        let p = plan();
        store.create_run(run, &p, RunState::Draft).unwrap();
        for t in &p.tasks {
            assert_eq!(
                store.task_state(run, t.id).unwrap(),
                Some(TaskState::Pending)
            );
        }
    }

    #[test]
    fn state_persists_across_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("a7gent.db");
        let run = RunId::new();
        let p = plan();
        let task = p.tasks[0].id;
        {
            let mut store = Store::open(&path).unwrap();
            store.create_run(run, &p, RunState::Draft).unwrap();
            store
                .set_task_state_raw(run, task, TaskState::Ready)
                .unwrap();
            store
                .transition_run_atomic(
                    run,
                    RunState::Ready,
                    "test",
                    "test",
                    serde_json::json!({}),
                    0,
                )
                .unwrap();
        }
        let store = Store::open(&path).unwrap();
        assert_eq!(store.task_state(run, task).unwrap(), Some(TaskState::Ready));
        assert_eq!(store.run_state(run).unwrap(), Some(RunState::Ready));
        assert_eq!(store.load_plan(run).unwrap().unwrap(), p);
    }

    #[test]
    fn event_sequence_is_monotonic() {
        let mut store = Store::open_in_memory().unwrap();
        let run = RunId::new();
        let p = plan();
        store.create_run(run, &p, RunState::Draft).unwrap();
        for _ in 0..3 {
            store
                .append_event(run, None, "core", "heartbeat", serde_json::json!({}), 1)
                .unwrap();
        }
        let events = store.events(run).unwrap();
        assert_eq!(
            events.iter().map(|e| e.sequence).collect::<Vec<_>>(),
            vec![1, 2, 3]
        );
    }

    #[test]
    fn evidence_is_accumulated() {
        let mut store = Store::open_in_memory().unwrap();
        let run = RunId::new();
        let p = plan();
        store.create_run(run, &p, RunState::Draft).unwrap();
        let task = p.tasks[0].id;
        store
            .record_artifact(
                run,
                task,
                &Artifact {
                    id: crate::domain::ArtifactId::new(),
                    task_id: task,
                    kind: "report".into(),
                    reference: "ref://r".into(),
                },
            )
            .unwrap();
        store
            .record_check(
                run,
                task,
                &CheckResult {
                    check_id: "c".into(),
                    phase: crate::domain::CheckPhase::After,
                    passed: true,
                    exit_code: Some(0),
                    output_ref: None,
                },
            )
            .unwrap();
        let e = store.evidence(run, task).unwrap();
        assert_eq!(e.artifacts.len(), 1);
        assert_eq!(e.checks.len(), 1);
    }
}
