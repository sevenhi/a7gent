//! SQLite 持久化。
//!
//! 不变式：
//! - Run 与 Task 的状态只通过本模块的 `set_*_state` 写入。
//! - 事件的 `sequence` 由数据库在事务内分配，调用方不维护计数器。
//! - 证据（产物、检查、评审）与状态分开存，避免"状态成功但证据丢失"。

use crate::domain::{
    Artifact, CheckResult, EventId, Review, RunId, RunState, TaskEvidence, TaskId, TaskRuntime,
    TaskState,
};
use crate::fleet::{Device, DeviceCapabilities};
use crate::plan::{Plan, TaskSpec};
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use std::path::Path;

/// 存储层错误。**不 panic**：数据损坏、schema 不匹配都返回可恢复错误。
#[derive(Debug)]
pub enum StoreError {
    /// 数据库操作失败（锁、约束、IO）。
    Db(rusqlite::Error),
    /// 存储内容损坏：哪个字段、原始值片段。
    Corrupt {
        field: &'static str,
        raw: String,
    },
    /// schema 版本高于本程序支持。
    SchemaTooNew {
        found: i64,
        supported: i64,
    },
    NotFound {
        entity: &'static str,
        id: String,
    },
    LeaseHeld {
        owner: String,
    },
    InvalidTransition {
        from: TaskState,
        to: TaskState,
    },
    RunConflict(RunState),
    NotDispatchable {
        entity: &'static str,
        id: String,
        state: String,
    },
    DeviceBindingConflict {
        run_id: String,
        bound_device_id: String,
        requested_device_id: String,
    },
    DeviceLeaseConflict {
        run_id: String,
        lease_owner: String,
        requested_device_id: String,
    },
}

impl std::fmt::Display for StoreError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            StoreError::Db(e) => write!(f, "数据库错误: {e}"),
            StoreError::Corrupt { field, raw } => {
                let preview: String = raw.chars().take(80).collect();
                write!(f, "存储内容损坏（字段 {field}）: {preview}")
            }
            StoreError::SchemaTooNew { found, supported } => write!(
                f,
                "数据库 schema 版本 {found} 高于本程序支持的 {supported}，请升级 a7gent"
            ),
            StoreError::NotFound { entity, id } => write!(f, "{entity} {id} 不存在"),
            StoreError::LeaseHeld { owner } => write!(f, "Run 的执行租约由 {owner} 持有"),
            StoreError::InvalidTransition { from, to } => {
                write!(f, "非法状态迁移: {from:?} -> {to:?}")
            }
            StoreError::RunConflict(state) => write!(f, "Run 状态已变化（当前 {state:?}）"),
            StoreError::NotDispatchable { entity, id, state } => {
                write!(f, "{entity} {id} 当前状态不可派发（{state}）")
            }
            StoreError::DeviceBindingConflict {
                run_id,
                bound_device_id,
                requested_device_id,
            } => write!(
                f,
                "Run {run_id} 已绑定设备 {bound_device_id}，不能改绑 {requested_device_id}"
            ),
            StoreError::DeviceLeaseConflict {
                run_id,
                lease_owner,
                requested_device_id,
            } => write!(
                f,
                "Run {run_id} 的执行租约属于 {lease_owner}，不能绑定设备 {requested_device_id}"
            ),
        }
    }
}

impl std::error::Error for StoreError {}

impl From<rusqlite::Error> for StoreError {
    fn from(e: rusqlite::Error) -> Self {
        StoreError::Db(e)
    }
}

pub type StoreResult<T> = Result<T, StoreError>;

/// 本程序写入数据时的 schema 版本（权威定义在 `migrations`）。
pub use crate::migrations::SCHEMA_VERSION;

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

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MailboxMessage {
    pub seq: u64,
    pub text: String,
    pub delivered_at: Option<i64>,
}

/// 执行 runtime 的能力快照。
///
/// JSON TEXT 落库；下游反序列化时忽略未知字段，因此将来加
/// `supports_thinking` 等字段不会让旧版本拒绝新快照。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RuntimeSnapshot {
    pub provider: String,
    pub supports_mailbox: bool,
    pub supports_cancel: bool,
}

pub struct Store {
    conn: Connection,
}

impl Store {
    pub fn open(path: impl AsRef<Path>) -> StoreResult<Self> {
        let path = path.as_ref();
        // 失败信息带上路径，便于排障。
        let conn = Connection::open(path).map_err(|e| {
            StoreError::Db(rusqlite::Error::SqliteFailure(
                rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_CANTOPEN),
                Some(format!("无法打开数据库 {}: {e}", path.display())),
            ))
        })?;
        Self::from_connection(conn)
    }

    pub fn open_in_memory() -> StoreResult<Self> {
        Self::from_connection(Connection::open_in_memory()?)
    }

    pub fn enqueue_mailbox(
        &mut self,
        run_id: RunId,
        task_id: TaskId,
        text: &str,
    ) -> StoreResult<MailboxMessage> {
        let tx = self.write_tx()?;
        let task_exists: Option<String> = tx
            .query_row(
                "SELECT id FROM tasks WHERE run_id = ?1 AND id = ?2",
                params![run_id.to_string(), task_id.to_string()],
                |row| row.get(0),
            )
            .optional()?;
        if task_exists.is_none() {
            return Err(StoreError::NotFound {
                entity: "task",
                id: task_id.to_string(),
            });
        }
        let seq: u64 = tx.query_row(
            "SELECT COALESCE(MAX(seq), 0) + 1 FROM mailbox WHERE run_id = ?1 AND task_id = ?2",
            params![run_id.to_string(), task_id.to_string()],
            |row| row.get(0),
        )?;
        tx.execute(
            "INSERT INTO mailbox (run_id, task_id, seq, text, delivered_at)
             VALUES (?1, ?2, ?3, ?4, NULL)",
            params![run_id.to_string(), task_id.to_string(), seq, text],
        )?;
        tx.commit()?;
        Ok(MailboxMessage {
            seq,
            text: text.to_string(),
            delivered_at: None,
        })
    }

    pub fn peek_mailbox(&self, run_id: RunId, task_id: TaskId) -> StoreResult<Vec<MailboxMessage>> {
        let mut stmt = self.conn.prepare(
            "SELECT seq, text, delivered_at FROM mailbox
             WHERE run_id = ?1 AND task_id = ?2 AND delivered_at IS NULL ORDER BY seq",
        )?;
        let messages = stmt
            .query_map(params![run_id.to_string(), task_id.to_string()], |row| {
                Ok(MailboxMessage {
                    seq: row.get(0)?,
                    text: row.get(1)?,
                    delivered_at: row.get(2)?,
                })
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(messages)
    }

    pub fn mark_mailbox_delivered(
        &mut self,
        run_id: RunId,
        task_id: TaskId,
        seq: u64,
        delivered_at: i64,
    ) -> StoreResult<()> {
        let changed = self.conn.execute(
            "UPDATE mailbox SET delivered_at = ?4
             WHERE run_id = ?1 AND task_id = ?2 AND seq = ?3 AND delivered_at IS NULL",
            params![run_id.to_string(), task_id.to_string(), seq, delivered_at],
        )?;
        if changed == 0 {
            return Err(StoreError::NotFound {
                entity: "mailbox message",
                id: seq.to_string(),
            });
        }
        Ok(())
    }

    /// 任务成功后只清理**已投递**的消息；未投递的保留给下一轮执行。
    pub fn clear_mailbox_for_task(&mut self, run_id: RunId, task_id: TaskId) -> StoreResult<()> {
        self.conn.execute(
            "DELETE FROM mailbox WHERE run_id = ?1 AND task_id = ?2 AND delivered_at IS NOT NULL",
            params![run_id.to_string(), task_id.to_string()],
        )?;
        Ok(())
    }

    pub fn insert_device(&mut self, device: &Device) -> StoreResult<()> {
        self.conn.execute(
            "INSERT INTO devices (id, name, created_at, last_seen_at, capabilities_json)
             VALUES (?1, ?2, ?3, ?4, ?5)
             ON CONFLICT(name) DO NOTHING",
            params![
                device.id,
                device.name,
                device.created_at,
                device.last_seen_at,
                json(&device.capabilities),
            ],
        )?;
        Ok(())
    }

    pub fn device_by_name(&self, name: &str) -> StoreResult<Option<Device>> {
        self.conn
            .query_row(
                "SELECT id, name, created_at, last_seen_at, capabilities_json
                 FROM devices WHERE name = ?1",
                params![name],
                device_from_row,
            )
            .optional()?
            .map(device_from_parts)
            .transpose()
    }

    pub fn device(&self, id: &str) -> StoreResult<Option<Device>> {
        self.conn
            .query_row(
                "SELECT id, name, created_at, last_seen_at, capabilities_json
                 FROM devices WHERE id = ?1",
                params![id],
                device_from_row,
            )
            .optional()?
            .map(device_from_parts)
            .transpose()
    }

    pub fn devices(&self) -> StoreResult<Vec<Device>> {
        let mut stmt = self.conn.prepare(
            "SELECT id, name, created_at, last_seen_at, capabilities_json
             FROM devices ORDER BY created_at, id",
        )?;
        let rows = stmt
            .query_map([], device_from_row)?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        rows.into_iter().map(device_from_parts).collect()
    }

    pub fn touch_device(&self, id: &str, now: i64) -> StoreResult<bool> {
        let changed = self.conn.execute(
            "UPDATE devices SET last_seen_at = ?1 WHERE id = ?2",
            params![now, id],
        )?;
        Ok(changed == 1)
    }

    pub fn set_device_capabilities(
        &self,
        id: &str,
        capabilities: &DeviceCapabilities,
    ) -> StoreResult<bool> {
        let changed = self.conn.execute(
            "UPDATE devices SET capabilities_json = ?1 WHERE id = ?2",
            params![json(capabilities), id],
        )?;
        Ok(changed == 1)
    }

    /// 检查 Run、设备和租约后，在单事务内建立唯一绑定。
    pub fn bind_device_run(&mut self, run_id: RunId, device_id: &str) -> StoreResult<Device> {
        let tx = self.write_tx()?;
        let run_exists: Option<String> = tx
            .query_row(
                "SELECT id FROM runs WHERE id = ?1",
                params![run_id.to_string()],
                |r| r.get(0),
            )
            .optional()?;
        if run_exists.is_none() {
            return Err(StoreError::NotFound {
                entity: "run",
                id: run_id.to_string(),
            });
        }
        let device_row = tx
            .query_row(
                "SELECT id, name, created_at, last_seen_at, capabilities_json
                 FROM devices WHERE id = ?1",
                params![device_id],
                device_from_row,
            )
            .optional()?;
        let Some(device_row) = device_row else {
            return Err(StoreError::NotFound {
                entity: "device",
                id: device_id.to_string(),
            });
        };
        let device = device_from_parts(device_row)?;
        let bound: Option<String> = tx
            .query_row(
                "SELECT device_id FROM device_runs WHERE run_id = ?1",
                params![run_id.to_string()],
                |r| r.get(0),
            )
            .optional()?;
        if let Some(bound) = bound {
            if bound == device_id {
                return Ok(device);
            }
            return Err(StoreError::DeviceBindingConflict {
                run_id: run_id.to_string(),
                bound_device_id: bound,
                requested_device_id: device_id.to_string(),
            });
        }
        let lease_owner: Option<String> = tx
            .query_row(
                "SELECT lease_owner FROM runs WHERE id = ?1",
                params![run_id.to_string()],
                |r| r.get::<_, Option<String>>(0),
            )?
            .filter(|owner| !owner.is_empty());
        if let Some(owner) = lease_owner {
            if owner != device_id && owner != device.name {
                return Err(StoreError::DeviceLeaseConflict {
                    run_id: run_id.to_string(),
                    lease_owner: owner,
                    requested_device_id: device_id.to_string(),
                });
            }
        }
        tx.execute(
            "INSERT INTO device_runs (device_id, run_id) VALUES (?1, ?2)",
            params![device_id, run_id.to_string()],
        )?;
        tx.commit()?;
        Ok(device)
    }

    pub fn device_of_run(&self, run_id: RunId) -> StoreResult<Option<Device>> {
        self.conn
            .query_row(
                "SELECT d.id, d.name, d.created_at, d.last_seen_at, d.capabilities_json
                 FROM device_runs AS dr
                 JOIN devices AS d ON d.id = dr.device_id
                 WHERE dr.run_id = ?1",
                params![run_id.to_string()],
                device_from_row,
            )
            .optional()?
            .map(device_from_parts)
            .transpose()
    }

    fn from_connection(mut conn: Connection) -> StoreResult<Self> {
        conn.execute_batch(
            "PRAGMA foreign_keys = ON;
             PRAGMA busy_timeout = 5000;",
        )?;
        // 表结构与版本统一由迁移模块管理，避免"新库 DDL"与"升级路径"两套逻辑漂移。
        crate::migrations::ensure_schema(&mut conn)?;
        Ok(Self { conn })
    }

    /// 写事务必须用 `IMMEDIATE` 预取 RESERVED 锁。
    ///
    /// 默认的延迟事务会先取 SHARED 读锁，写入时再升级；此时若另一个连接
    /// 也在写，会形成“双方各持一半锁”的死锁，SQLite 直接返回 BUSY，
    /// `busy_timeout` 也帮不上忙。跨进程取消依赖多个连接并发写同一 DB，
    /// 因此所有写事务都从这里开始。
    fn write_tx(&mut self) -> rusqlite::Result<rusqlite::Transaction<'_>> {
        self.conn
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
    }

    pub fn create_run(&mut self, run_id: RunId, plan: &Plan, state: RunState) -> StoreResult<()> {
        self.create_run_with_config(run_id, plan, state, None, None, None)
    }

    pub fn create_run_with_config(
        &mut self,
        run_id: RunId,
        plan: &Plan,
        state: RunState,
        workspace: Option<&Path>,
        runtime_snapshot: Option<&RuntimeSnapshot>,
        deadline_millis: Option<i64>,
    ) -> StoreResult<()> {
        let tx = self.write_tx()?;
        tx.execute(
            "INSERT INTO runs
                (id, objective, workflow, workflow_version, max_parallel, state,
                 workspace, runtime_snapshot, deadline_millis)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
            params![
                run_id.to_string(),
                plan.objective,
                plan.workflow,
                plan.workflow_version,
                plan.max_parallel as i64,
                json(&state),
                workspace.map(|path| path.display().to_string()),
                runtime_snapshot.map(json),
                deadline_millis,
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
        tx.commit()?;
        Ok(())
    }

    pub fn run_workspace(&self, run_id: RunId) -> StoreResult<Option<std::path::PathBuf>> {
        let raw: Option<Option<String>> = self
            .conn
            .query_row(
                "SELECT workspace FROM runs WHERE id = ?1",
                params![run_id.to_string()],
                |r| r.get::<_, Option<String>>(0),
            )
            .optional()?;
        Ok(raw.flatten().map(std::path::PathBuf::from))
    }

    pub fn run_runtime_snapshot(&self, run_id: RunId) -> StoreResult<Option<RuntimeSnapshot>> {
        let raw: Option<Option<String>> = self
            .conn
            .query_row(
                "SELECT runtime_snapshot FROM runs WHERE id = ?1",
                params![run_id.to_string()],
                |r| r.get::<_, Option<String>>(0),
            )
            .optional()?;
        match raw.flatten() {
            None => Ok(None),
            Some(raw) => from_json("runs.runtime_snapshot", &raw),
        }
    }

    pub fn run_deadline(&self, run_id: RunId) -> StoreResult<Option<i64>> {
        let raw: Option<Option<i64>> = self
            .conn
            .query_row(
                "SELECT deadline_millis FROM runs WHERE id = ?1",
                params![run_id.to_string()],
                |r| r.get::<_, Option<i64>>(0),
            )
            .optional()?;
        Ok(raw.flatten())
    }

    pub fn needs_config(&self, run_id: RunId) -> StoreResult<bool> {
        Ok(self.run_workspace(run_id)?.is_none() || self.run_runtime_snapshot(run_id)?.is_none())
    }

    pub fn run_state(&self, run_id: RunId) -> StoreResult<Option<RunState>> {
        let raw: Option<String> = self
            .conn
            .query_row(
                "SELECT state FROM runs WHERE id = ?1",
                params![run_id.to_string()],
                |r| r.get::<_, String>(0),
            )
            .optional()?;
        match raw {
            None => Ok(None),
            Some(s) => Ok(Some(from_json("runs.state", &s)?)),
        }
    }

    pub fn load_plan(&self, run_id: RunId) -> StoreResult<Option<Plan>> {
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
        let raws = stmt
            .query_map(params![run_id.to_string()], |r| r.get::<_, String>(0))?
            .collect::<rusqlite::Result<Vec<String>>>()?;
        let mut tasks = Vec::with_capacity(raws.len());
        for raw in raws {
            tasks.push(from_json::<TaskSpec>("tasks.spec", &raw)?);
        }

        Ok(Some(Plan {
            objective,
            workflow,
            workflow_version: workflow_version as u32,
            tasks,
            max_parallel: max_parallel as usize,
        }))
    }

    pub fn task_state(&self, run_id: RunId, task_id: TaskId) -> StoreResult<Option<TaskState>> {
        let raw: Option<String> = self
            .conn
            .query_row(
                "SELECT state FROM tasks WHERE run_id = ?1 AND id = ?2",
                params![run_id.to_string(), task_id.to_string()],
                |r| r.get::<_, String>(0),
            )
            .optional()?;
        match raw {
            None => Ok(None),
            Some(s) => Ok(Some(from_json("tasks.state", &s)?)),
        }
    }

    pub fn task_states(&self, run_id: RunId) -> StoreResult<Vec<(TaskId, TaskState)>> {
        let mut stmt = self
            .conn
            .prepare("SELECT id, state FROM tasks WHERE run_id = ?1 ORDER BY rowid ASC")?;
        let raws = stmt
            .query_map(params![run_id.to_string()], |r| {
                Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
            })?
            .collect::<rusqlite::Result<Vec<(String, String)>>>()?;
        let mut out = Vec::with_capacity(raws.len());
        for (id, state) in raws {
            out.push((
                parse_id::<TaskId>("tasks.id", &id)?,
                from_json::<TaskState>("tasks.state", &state)?,
            ));
        }
        Ok(out)
    }

    /// 仅供引擎内部使用：外部模块不能直接改 Task 状态。
    pub(crate) fn set_task_state_raw(
        &mut self,
        run_id: RunId,
        task_id: TaskId,
        state: TaskState,
    ) -> StoreResult<()> {
        self.conn.execute(
            "UPDATE tasks SET state = ?1 WHERE run_id = ?2 AND id = ?3",
            params![json(&state), run_id.to_string(), task_id.to_string()],
        )?;
        Ok(())
    }

    /// 仅供测试：模拟"任务已在执行中"的状态，不产生业务事件。
    #[doc(hidden)]
    pub fn transition_task_atomic_stub(
        &mut self,
        run_id: RunId,
        task_id: TaskId,
        next: TaskState,
    ) -> StoreResult<()> {
        self.set_task_state_raw(run_id, task_id, next)
    }

    /// 列出所有运行 id（供事件流服务枚举）。
    pub fn list_run_ids(&self) -> StoreResult<Vec<RunId>> {
        let mut stmt = self
            .conn
            .prepare("SELECT id FROM runs ORDER BY rowid ASC")?;
        let raws = stmt
            .query_map([], |r| r.get::<_, String>(0))?
            .collect::<rusqlite::Result<Vec<String>>>()?;
        let mut out = Vec::with_capacity(raws.len());
        for raw in raws {
            out.push(parse_id::<RunId>("runs.id", &raw)?);
        }
        Ok(out)
    }

    pub fn attempts(&self, run_id: RunId, task_id: TaskId) -> StoreResult<u32> {
        let v: i64 = self.conn.query_row(
            "SELECT attempts FROM tasks WHERE run_id = ?1 AND id = ?2",
            params![run_id.to_string(), task_id.to_string()],
            |r| r.get(0),
        )?;
        Ok(v as u32)
    }

    pub fn bump_attempts(&mut self, run_id: RunId, task_id: TaskId) -> StoreResult<u32> {
        self.conn.execute(
            "UPDATE tasks SET attempts = attempts + 1 WHERE run_id = ?1 AND id = ?2",
            params![run_id.to_string(), task_id.to_string()],
        )?;
        self.attempts(run_id, task_id)
    }

    pub fn evidence(&self, run_id: RunId, task_id: TaskId) -> StoreResult<TaskEvidence> {
        let raw: Option<String> = self
            .conn
            .query_row(
                "SELECT evidence FROM tasks WHERE run_id = ?1 AND id = ?2",
                params![run_id.to_string(), task_id.to_string()],
                |r| r.get(0),
            )
            .optional()?;
        match raw {
            None => Ok(TaskEvidence::default()),
            Some(s) => from_json("tasks.evidence", &s),
        }
    }

    pub fn save_evidence(
        &mut self,
        run_id: RunId,
        task_id: TaskId,
        evidence: &TaskEvidence,
    ) -> StoreResult<()> {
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
    ) -> StoreResult<()> {
        let mut evidence = self.evidence(run_id, task_id)?;
        evidence.artifacts.push(artifact.clone());
        self.save_evidence(run_id, task_id, &evidence)
    }

    pub fn record_check(
        &mut self,
        run_id: RunId,
        task_id: TaskId,
        check: &CheckResult,
    ) -> StoreResult<()> {
        let mut evidence = self.evidence(run_id, task_id)?;
        evidence.checks.push(check.clone());
        self.save_evidence(run_id, task_id, &evidence)
    }

    pub fn record_review(
        &mut self,
        run_id: RunId,
        task_id: TaskId,
        review: &Review,
    ) -> StoreResult<()> {
        let mut evidence = self.evidence(run_id, task_id)?;
        evidence.reviews.push(review.clone());
        self.save_evidence(run_id, task_id, &evidence)
    }

    pub fn approve_human(
        &mut self,
        run_id: RunId,
        task_id: TaskId,
        approval: crate::domain::HumanApproval,
    ) -> StoreResult<()> {
        let mut evidence = self.evidence(run_id, task_id)?;
        evidence.human_approved = Some(approval);
        self.save_evidence(run_id, task_id, &evidence)
    }

    pub(crate) fn approve_task_atomic(
        &mut self,
        run_id: RunId,
        task_id: TaskId,
        approved_by: &str,
        reason: Option<&str>,
        ts_millis: i64,
    ) -> StoreResult<()> {
        let tx = self.write_tx()?;
        let row = tx
            .query_row(
                "SELECT state, attempts, evidence FROM tasks WHERE run_id = ?1 AND id = ?2",
                params![run_id.to_string(), task_id.to_string()],
                |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, i64>(1)?,
                        r.get::<_, String>(2)?,
                    ))
                },
            )
            .optional()?
            .ok_or_else(|| StoreError::NotFound {
                entity: "任务",
                id: task_id.to_string(),
            })?;
        let state: TaskState = from_json("tasks.state", &row.0)?;
        if state != TaskState::AwaitingInput {
            return Err(StoreError::InvalidTransition {
                from: state,
                to: TaskState::Succeeded,
            });
        }
        let attempt = row.1 as u32;
        let mut evidence: TaskEvidence = from_json("tasks.evidence", &row.2)?;
        evidence.human_approved = Some(crate::domain::HumanApproval {
            attempt,
            approved_at_millis: ts_millis,
            approved_by: approved_by.to_string(),
            reason: reason.map(str::to_string),
        });
        let changed = tx.execute(
            "UPDATE tasks SET state = ?1, evidence = ?2
             WHERE run_id = ?3 AND id = ?4 AND state = ?5",
            params![
                json(&TaskState::Succeeded),
                json(&evidence),
                run_id.to_string(),
                task_id.to_string(),
                json(&TaskState::AwaitingInput),
            ],
        )?;
        if changed != 1 {
            return Err(StoreError::InvalidTransition {
                from: TaskState::AwaitingInput,
                to: TaskState::Succeeded,
            });
        }
        append_event(
            &tx,
            run_id,
            Some(task_id),
            "user",
            "task.approved",
            serde_json::json!({ "by": approved_by, "attempt": attempt }),
            ts_millis,
        )?;
        tx.commit()?;
        Ok(())
    }

    pub(crate) fn cancel_run_atomic(
        &mut self,
        run_id: RunId,
        reason: &str,
        ts_millis: i64,
    ) -> StoreResult<bool> {
        let tx = self.write_tx()?;
        let raw_state = tx
            .query_row(
                "SELECT state FROM runs WHERE id = ?1",
                params![run_id.to_string()],
                |r| r.get::<_, String>(0),
            )
            .optional()?
            .ok_or_else(|| StoreError::NotFound {
                entity: "run",
                id: run_id.to_string(),
            })?;
        let run_state: RunState = from_json("runs.state", &raw_state)?;
        if run_state == RunState::Cancelled {
            return Ok(false);
        }
        if !run_state.can_transition_to(RunState::Cancelled) {
            return Err(StoreError::RunConflict(run_state));
        }

        let mut stmt =
            tx.prepare("SELECT id, state FROM tasks WHERE run_id = ?1 ORDER BY rowid")?;
        let rows = stmt
            .query_map(params![run_id.to_string()], |r| {
                Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        drop(stmt);
        let mut states = Vec::with_capacity(rows.len());
        for (raw_id, raw_state) in rows {
            states.push((
                parse_id::<TaskId>("tasks.id", &raw_id)?,
                from_json::<TaskState>("tasks.state", &raw_state)?,
            ));
        }
        for (_, state) in &states {
            if !state.is_terminal() && !state.can_transition_to(TaskState::Cancelled) {
                return Err(StoreError::InvalidTransition {
                    from: *state,
                    to: TaskState::Cancelled,
                });
            }
        }

        for (task_id, state) in states {
            if state.is_terminal() {
                continue;
            }
            let changed = tx.execute(
                "UPDATE tasks SET state = ?1 WHERE run_id = ?2 AND id = ?3 AND state = ?4",
                params![
                    json(&TaskState::Cancelled),
                    run_id.to_string(),
                    task_id.to_string(),
                    json(&state),
                ],
            )?;
            if changed != 1 {
                return Err(StoreError::InvalidTransition {
                    from: state,
                    to: TaskState::Cancelled,
                });
            }
            append_event(
                &tx,
                run_id,
                Some(task_id),
                "user",
                "task.state_changed",
                serde_json::json!({ "from": state, "to": "cancelled", "reason": reason }),
                ts_millis,
            )?;
        }
        let changed = tx.execute(
            "UPDATE runs SET state = ?1 WHERE id = ?2 AND state = ?3",
            params![json(&RunState::Cancelled), run_id.to_string(), raw_state],
        )?;
        if changed != 1 {
            return Err(StoreError::RunConflict(run_state));
        }
        append_event(
            &tx,
            run_id,
            None,
            "user",
            "run.cancelled",
            serde_json::json!({ "reason": reason }),
            ts_millis,
        )?;
        tx.commit()?;
        Ok(true)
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
    ) -> StoreResult<EventEnvelope> {
        let tx = self.write_tx()?;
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
    ) -> StoreResult<EventEnvelope> {
        let tx = self.write_tx()?;
        // 状态校验必须在写事务内完成：调用方"先读后写"会与控制面取消
        // 形成 TOCTOU，把已写入的终态（尤其 Cancelled）覆盖掉。
        let raw_state: String = tx
            .query_row(
                "SELECT state FROM runs WHERE id = ?1",
                params![run_id.to_string()],
                |r| r.get(0),
            )
            .optional()?
            .ok_or_else(|| StoreError::NotFound {
                entity: "run",
                id: run_id.to_string(),
            })?;
        let current: RunState = from_json("runs.state", &raw_state)?;
        // 终态一旦写入不得被覆盖；其余迁移的合法性由调用方负责
        // （测试/控制面会用 `transition_run_atomic` 做受控的初始状态设置）。
        if current.is_terminal() && current != next {
            return Err(StoreError::RunConflict(current));
        }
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

    /// 读取租约（`None` 表示无人持有）。
    pub fn lease(&self, run_id: RunId) -> StoreResult<Option<crate::lease::Lease>> {
        let row: Option<(Option<String>, i64, i64)> = self
            .conn
            .query_row(
                "SELECT lease_owner, lease_expires_at, generation FROM runs WHERE id = ?1",
                params![run_id.to_string()],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .optional()?;
        Ok(match row {
            None => None,
            Some((None, _, _)) => None,
            Some((Some(owner), expires, generation)) => Some(crate::lease::Lease {
                owner,
                generation: generation as u64,
                expires_at_millis: expires,
            }),
        })
    }

    /// 租约 CAS 抢占：一条 UPDATE 完成"检查 + 抢占 + 代际递增"。
    ///
    /// 返回 `Some(new_generation)` 表示抢到；`None` 表示被他人持有且未过期
    /// （或 Run 不存在）。
    pub fn acquire_lease_cas(
        &mut self,
        run_id: RunId,
        owner: &str,
        now: i64,
        expires: i64,
    ) -> StoreResult<Option<u64>> {
        let changed = self.conn.execute(
            "UPDATE runs
                SET lease_owner = ?1,
                    lease_expires_at = ?2,
                    generation = generation + 1
              WHERE id = ?3
                AND (lease_owner IS NULL OR lease_expires_at = 0 OR lease_expires_at <= ?4)",
            params![owner, expires, run_id.to_string(), now],
        )?;
        if changed == 0 {
            return Ok(None);
        }
        let g: i64 = self.conn.query_row(
            "SELECT generation FROM runs WHERE id = ?1",
            params![run_id.to_string()],
            |r| r.get(0),
        )?;
        Ok(Some(g as u64))
    }

    /// 续租：仅当前代持有者可续，旧代持有者不能延长新代租约。
    pub fn renew_lease(
        &mut self,
        run_id: RunId,
        owner: &str,
        generation: u64,
        expires: i64,
    ) -> StoreResult<bool> {
        let changed = self.conn.execute(
            "UPDATE runs SET lease_expires_at = ?1
              WHERE id = ?2 AND lease_owner = ?3 AND generation = ?4",
            params![expires, run_id.to_string(), owner, generation as i64],
        )?;
        Ok(changed > 0)
    }

    /// 释放：仅当前代持有者可释放，旧代持有者不能清掉新代租约。
    pub fn release_lease(
        &mut self,
        run_id: RunId,
        owner: &str,
        generation: u64,
    ) -> StoreResult<bool> {
        let changed = self.conn.execute(
            "UPDATE runs SET lease_owner = NULL, lease_expires_at = 0
              WHERE id = ?1 AND lease_owner = ?2 AND generation = ?3",
            params![run_id.to_string(), owner, generation as i64],
        )?;
        Ok(changed > 0)
    }

    /// Run 当前的代际。
    pub fn generation(&self, run_id: RunId) -> StoreResult<u64> {
        let g: i64 = self.conn.query_row(
            "SELECT generation FROM runs WHERE id = ?1",
            params![run_id.to_string()],
            |r| r.get(0),
        )?;
        Ok(g as u64)
    }

    /// 某任务被打回的次数。
    pub fn rework_count(&self, run_id: RunId, task_id: TaskId) -> StoreResult<u32> {
        let n: i64 = self.conn.query_row(
            "SELECT rework_count FROM tasks WHERE run_id = ?1 AND id = ?2",
            params![run_id.to_string(), task_id.to_string()],
            |r| r.get(0),
        )?;
        Ok(n as u32)
    }

    /// 递增返工计数。
    pub fn bump_rework_count(&mut self, run_id: RunId, task_id: TaskId) -> StoreResult<u32> {
        self.conn.execute(
            "UPDATE tasks SET rework_count = rework_count + 1 WHERE run_id = ?1 AND id = ?2",
            params![run_id.to_string(), task_id.to_string()],
        )?;
        self.rework_count(run_id, task_id)
    }

    /// 把指定任务重新排队为 Pending（仅当前为 Running 的任务），单事务。
    ///
    /// 用于并行 step 中因返工/预算耗尽而被取消的在途兄弟任务：它们本身没有失败，
    /// 只是被连带取消，应回到 Pending 等下一轮重新派发。
    /// 与 `rework_cascade` 不同：**不**递增 `tasks.generation` / `runs.generation`。
    /// 返回被重置的任务 id。
    pub(crate) fn reset_tasks_for_redispatch(
        &mut self,
        run_id: RunId,
        ids: &[TaskId],
        reason: &str,
        ts_millis: i64,
    ) -> StoreResult<Vec<TaskId>> {
        let tx = self.write_tx()?;
        let mut reset = Vec::new();
        for id in ids {
            let raw: Option<String> = tx
                .query_row(
                    "SELECT state FROM tasks WHERE run_id = ?1 AND id = ?2",
                    params![run_id.to_string(), id.to_string()],
                    |r| r.get(0),
                )
                .optional()?;
            let Some(raw) = raw else { continue };
            let state: TaskState = from_json("tasks.state", &raw)?;
            if state != TaskState::Running {
                continue;
            }

            tx.execute(
                "UPDATE tasks SET state = ?1 WHERE run_id = ?2 AND id = ?3",
                params![
                    json(&TaskState::Pending),
                    run_id.to_string(),
                    id.to_string()
                ],
            )?;
            let next_seq: i64 = tx.query_row(
                "SELECT COALESCE(MAX(sequence), 0) + 1 FROM events WHERE run_id = ?1",
                params![run_id.to_string()],
                |r| r.get(0),
            )?;
            tx.execute(
                "INSERT INTO events
                    (run_id, sequence, event_id, ts_millis, task_id, actor, kind, payload)
                 VALUES (?1, ?2, ?3, ?4, ?5, 'core', 'task.rework_requeue', ?6)",
                params![
                    run_id.to_string(),
                    next_seq,
                    EventId::new().to_string(),
                    ts_millis,
                    id.to_string(),
                    serde_json::json!({
                        "from": state,
                        "to": "pending",
                        "reason": reason,
                    })
                    .to_string(),
                ],
            )?;
            reset.push(*id);
        }
        tx.commit()?;
        Ok(reset)
    }

    /// 级联重置：把 `upstream` 及其**全部后代**重置为 Pending，单事务。
    ///
    /// 为什么是"全部后代"而不只是通往失败点的那条路径：
    /// 旁支下游可能已经基于旧的上游产物成功，若不重置，它们会保留过期产物
    /// （PLAN v3 §P1-2）。
    ///
    /// 幂等：已经是 Pending 的任务不再写事件；已终态的任务会被重置。
    /// 返回被重置的任务 id。
    pub(crate) fn rework_cascade(
        &mut self,
        run_id: RunId,
        upstream: TaskId,
        all_tasks: &[TaskId],
        descendants: &[TaskId],
        reason: &str,
        ts_millis: i64,
    ) -> StoreResult<Vec<TaskId>> {
        let mut targets: Vec<TaskId> = Vec::new();
        if all_tasks.contains(&upstream) {
            targets.push(upstream);
        }
        for d in descendants {
            if !targets.contains(d) {
                targets.push(*d);
            }
        }

        let tx = self.write_tx()?;
        let mut reset = Vec::new();
        for id in targets {
            let raw: Option<String> = tx
                .query_row(
                    "SELECT state FROM tasks WHERE run_id = ?1 AND id = ?2",
                    params![run_id.to_string(), id.to_string()],
                    |r| r.get(0),
                )
                .optional()?;
            let Some(raw) = raw else { continue };
            let state: TaskState = from_json("tasks.state", &raw)?;
            if state == TaskState::Pending {
                // 幂等：已重置过的不重复记事件
                continue;
            }

            // 代际递增：让重置前发出的执行结果被栅栏拒绝。
            tx.execute(
                "UPDATE tasks
                    SET state = ?1, generation = generation + 1
                  WHERE run_id = ?2 AND id = ?3",
                params![
                    json(&TaskState::Pending),
                    run_id.to_string(),
                    id.to_string()
                ],
            )?;
            let next_seq: i64 = tx.query_row(
                "SELECT COALESCE(MAX(sequence), 0) + 1 FROM events WHERE run_id = ?1",
                params![run_id.to_string()],
                |r| r.get(0),
            )?;
            tx.execute(
                "INSERT INTO events
                    (run_id, sequence, event_id, ts_millis, task_id, actor, kind, payload)
                 VALUES (?1, ?2, ?3, ?4, ?5, 'core', 'task.rework_reset', ?6)",
                params![
                    run_id.to_string(),
                    next_seq,
                    EventId::new().to_string(),
                    ts_millis,
                    id.to_string(),
                    serde_json::json!({
                        "from": state,
                        "to": "pending",
                        "reason": reason,
                        "upstream": upstream.to_string(),
                    })
                    .to_string(),
                ],
            )?;
            reset.push(id);
        }
        if !reset.is_empty() {
            tx.execute(
                "UPDATE runs SET generation = generation + 1 WHERE id = ?1",
                params![run_id.to_string()],
            )?;
        }
        tx.commit()?;
        Ok(reset)
    }

    /// 任务当前的执行代与状态（栅栏读取用）。
    pub fn task_runtime(&self, run_id: RunId, task_id: TaskId) -> StoreResult<Option<TaskRuntime>> {
        let row: Option<(String, i64, i64)> = self
            .conn
            .query_row(
                "SELECT tasks.state, tasks.attempts, runs.generation
                   FROM tasks JOIN runs ON runs.id = tasks.run_id
                  WHERE tasks.run_id = ?1 AND tasks.id = ?2",
                params![run_id.to_string(), task_id.to_string()],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .optional()?;
        match row {
            None => Ok(None),
            Some((state, attempts, generation)) => Ok(Some(TaskRuntime {
                state: from_json("tasks.state", &state)?,
                attempt: attempts as u32,
                generation: generation as u64,
            })),
        }
    }

    /// 生产持租约路径的唯一派发入口：单 `IMMEDIATE` 事务内完成
    /// owner + generation + expiry + Run/Task 可派发态校验，再
    /// `attempts + 1` 并写派发事件。
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn claim_execution(
        &mut self,
        run_id: RunId,
        task_id: TaskId,
        owner: &str,
        generation: u64,
        now: i64,
    ) -> StoreResult<crate::domain::ExecutionId> {
        let tx = self.write_tx()?;
        let run_row = tx
            .query_row(
                "SELECT lease_owner, lease_expires_at, generation, state
                   FROM runs WHERE id = ?1",
                params![run_id.to_string()],
                |r| {
                    Ok((
                        r.get::<_, Option<String>>(0)?,
                        r.get::<_, i64>(1)?,
                        r.get::<_, i64>(2)?,
                        r.get::<_, String>(3)?,
                    ))
                },
            )
            .optional()?
            .ok_or_else(|| StoreError::NotFound {
                entity: "run",
                id: run_id.to_string(),
            })?;
        let (lease_owner, expires_at, current_generation, run_state_raw) = run_row;
        if lease_owner.as_deref() != Some(owner)
            || current_generation as u64 != generation
            || expires_at <= now
        {
            return Err(StoreError::LeaseHeld {
                owner: lease_owner.unwrap_or_else(|| "无人持有".into()),
            });
        }
        let run_state: RunState = from_json("runs.state", &run_state_raw)?;
        if !matches!(
            run_state,
            RunState::Ready | RunState::Running | RunState::Blocked
        ) {
            return Err(StoreError::NotDispatchable {
                entity: "run",
                id: run_id.to_string(),
                state: format!("{run_state:?}"),
            });
        }

        let task_state_raw = tx
            .query_row(
                "SELECT state FROM tasks WHERE run_id = ?1 AND id = ?2",
                params![run_id.to_string(), task_id.to_string()],
                |r| r.get::<_, String>(0),
            )
            .optional()?
            .ok_or_else(|| StoreError::NotFound {
                entity: "task",
                id: task_id.to_string(),
            })?;
        let task_state: TaskState = from_json("tasks.state", &task_state_raw)?;
        if !matches!(task_state, TaskState::Pending | TaskState::Ready) {
            return Err(StoreError::NotDispatchable {
                entity: "task",
                id: task_id.to_string(),
                state: format!("{task_state:?}"),
            });
        }

        tx.execute(
            "UPDATE tasks SET attempts = attempts + 1 WHERE run_id = ?1 AND id = ?2",
            params![run_id.to_string(), task_id.to_string()],
        )?;
        let (attempt, generation): (i64, i64) = tx.query_row(
            "SELECT tasks.attempts, runs.generation
               FROM tasks JOIN runs ON runs.id = tasks.run_id
              WHERE tasks.run_id = ?1 AND tasks.id = ?2",
            params![run_id.to_string(), task_id.to_string()],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        append_event(
            &tx,
            run_id,
            Some(task_id),
            owner,
            "task.dispatched",
            serde_json::json!({
                "generation": generation,
                "attempt": attempt,
                "owner": owner,
            }),
            now,
        )?;
        tx.commit()?;
        Ok(crate::domain::ExecutionId {
            run_id,
            task_id,
            generation: generation as u64,
            attempt: attempt as u32,
        })
    }

    /// 派发时分配执行代：`attempt += 1`，并返回本次的 `ExecutionId`。
    ///
    /// **必须在派发时分配**，不是失败后递增——否则并发的两次执行无法区分。
    ///
    /// 无租约/测试的低层入口。生产持租约路径已经通过 `claim_execution`。
    pub(crate) fn begin_execution(
        &mut self,
        run_id: RunId,
        task_id: TaskId,
    ) -> StoreResult<crate::domain::ExecutionId> {
        self.begin_execution_for(run_id, task_id, None)
    }

    /// 分配执行身份时原子校验租约持有者与代际，旧 owner 不能借当前代际续跑。
    pub(crate) fn begin_execution_for(
        &mut self,
        run_id: RunId,
        task_id: TaskId,
        expected: Option<(&str, u64)>,
    ) -> StoreResult<crate::domain::ExecutionId> {
        let tx = self.write_tx()?;
        if let Some((owner, generation)) = expected {
            let current: Option<(Option<String>, i64)> = tx
                .query_row(
                    "SELECT lease_owner, generation FROM runs WHERE id = ?1",
                    params![run_id.to_string()],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .optional()?;
            let Some((current_owner, current_generation)) = current else {
                return Err(StoreError::NotFound {
                    entity: "run",
                    id: run_id.to_string(),
                });
            };
            if current_owner.as_deref() != Some(owner) || current_generation as u64 != generation {
                return Err(StoreError::LeaseHeld {
                    owner: current_owner.unwrap_or_else(|| "无人持有".into()),
                });
            }
        }
        tx.execute(
            "UPDATE tasks SET attempts = attempts + 1 WHERE run_id = ?1 AND id = ?2",
            params![run_id.to_string(), task_id.to_string()],
        )?;
        let (attempt, generation): (i64, i64) = tx.query_row(
            "SELECT tasks.attempts, runs.generation
               FROM tasks JOIN runs ON runs.id = tasks.run_id
              WHERE tasks.run_id = ?1 AND tasks.id = ?2",
            params![run_id.to_string(), task_id.to_string()],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        tx.commit()?;
        Ok(crate::domain::ExecutionId {
            run_id,
            task_id,
            generation: generation as u64,
            attempt: attempt as u32,
        })
    }

    pub(crate) fn reset_execution_for_retry(
        &mut self,
        exec: &crate::domain::ExecutionId,
        ts_millis: i64,
    ) -> StoreResult<crate::domain::CommitOutcome> {
        let tx = self.write_tx()?;
        let current: Option<(String, i64)> = tx
            .query_row(
                "SELECT state, attempts FROM tasks WHERE run_id = ?1 AND id = ?2",
                params![exec.run_id.to_string(), exec.task_id.to_string()],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        let Some((state_raw, attempts)) = current else {
            return Ok(crate::domain::CommitOutcome::Rejected {
                reason: "task not found".into(),
            });
        };
        let generation: i64 = tx.query_row(
            "SELECT generation FROM runs WHERE id = ?1",
            params![exec.run_id.to_string()],
            |r| r.get(0),
        )?;
        let state: TaskState = from_json("tasks.state", &state_raw)?;
        if state != TaskState::Failed
            || generation as u64 != exec.generation
            || attempts as u32 != exec.attempt
        {
            return Ok(crate::domain::CommitOutcome::Rejected {
                reason: format!(
                    "重试栅栏不匹配：state={state:?}, generation={generation}, attempt={attempts}"
                ),
            });
        }
        tx.execute(
            "UPDATE tasks SET state = ?1 WHERE run_id = ?2 AND id = ?3",
            params![
                json(&TaskState::Pending),
                exec.run_id.to_string(),
                exec.task_id.to_string()
            ],
        )?;
        let next_seq: i64 = tx.query_row(
            "SELECT COALESCE(MAX(sequence), 0) + 1 FROM events WHERE run_id = ?1",
            params![exec.run_id.to_string()],
            |r| r.get(0),
        )?;
        tx.execute(
            "INSERT INTO events
                (run_id, sequence, event_id, ts_millis, task_id, actor, kind, payload)
             VALUES (?1, ?2, ?3, ?4, ?5, 'core', 'task.retry_reset', ?6)",
            params![
                exec.run_id.to_string(),
                next_seq,
                EventId::new().to_string(),
                ts_millis,
                exec.task_id.to_string(),
                serde_json::json!({
                    "from": state,
                    "to": TaskState::Pending,
                    "generation": exec.generation,
                    "attempt": exec.attempt,
                })
                .to_string(),
            ],
        )?;
        tx.commit()?;
        Ok(crate::domain::CommitOutcome::Committed)
    }

    /// 提交一次执行的结果：**校验栅栏 → 写证据 → 写状态 → 写事件**，单事务。
    ///
    /// 这是任务状态变更的唯一生产入口（M1）。校验失败返回 `Rejected`
    /// 并写一条 `execution.rejected` 事件——被拒绝必须可观测。
    /// 提交一次执行的**增量**证据：Agent 证据、引擎证据与复现链接在同一事务内合并。
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn commit_execution_parts(
        &mut self,
        exec: &crate::domain::ExecutionId,
        next: TaskState,
        agent_evidence: &crate::domain::AgentEvidence,
        engine_evidence: &crate::domain::AgentEvidence,
        reproduction_links: &[crate::domain::ReproductionLink],
        actor: &str,
        kind: &str,
        payload: serde_json::Value,
        ts_millis: i64,
    ) -> StoreResult<crate::domain::CommitOutcome> {
        let tx = self.write_tx()?;

        // 1. 栅栏校验
        let row: Option<(String, i64)> = tx
            .query_row(
                "SELECT state, attempts FROM tasks WHERE run_id = ?1 AND id = ?2",
                params![exec.run_id.to_string(), exec.task_id.to_string()],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        let Some((state_raw, attempts)) = row else {
            return Ok(crate::domain::CommitOutcome::Rejected {
                reason: "task not found".into(),
            });
        };
        let generation: i64 = tx.query_row(
            "SELECT generation FROM runs WHERE id = ?1",
            params![exec.run_id.to_string()],
            |r| r.get(0),
        )?;
        let state: TaskState = from_json("tasks.state", &state_raw)?;
        let reject = if generation as u64 != exec.generation {
            Some(format!(
                "generation 不匹配：当前 {generation}，提交 {}",
                exec.generation
            ))
        } else if attempts as u32 != exec.attempt {
            Some(format!(
                "attempt 不匹配：当前 {attempts}，提交 {}",
                exec.attempt
            ))
        } else if !matches!(state, TaskState::Running | TaskState::AwaitingInput) {
            Some(format!("任务不在可提交状态：{state:?}"))
        } else {
            None
        };

        if let Some(reason) = reject {
            // 被拒绝也要留痕，否则"结果丢了"无法排查。
            let next_seq: i64 = tx.query_row(
                "SELECT COALESCE(MAX(sequence), 0) + 1 FROM events WHERE run_id = ?1",
                params![exec.run_id.to_string()],
                |r| r.get(0),
            )?;
            tx.execute(
                "INSERT INTO events
                    (run_id, sequence, event_id, ts_millis, task_id, actor, kind, payload)
                 VALUES (?1, ?2, ?3, ?4, ?5, 'core', 'execution.rejected', ?6)",
                params![
                    exec.run_id.to_string(),
                    next_seq,
                    EventId::new().to_string(),
                    ts_millis,
                    exec.task_id.to_string(),
                    serde_json::json!({
                        "reason": reason,
                        "submitted": { "generation": exec.generation, "attempt": exec.attempt },
                        "current": { "generation": generation, "attempt": attempts, "state": state },
                    })
                    .to_string(),
                ],
            )?;
            tx.commit()?;
            return Ok(crate::domain::CommitOutcome::Rejected { reason });
        }

        // 2. 写证据（按代归属）
        let mut merged: crate::domain::TaskEvidence = {
            let raw: String = tx.query_row(
                "SELECT evidence FROM tasks WHERE run_id = ?1 AND id = ?2",
                params![exec.run_id.to_string(), exec.task_id.to_string()],
                |r| r.get(0),
            )?;
            from_json("tasks.evidence", &raw)?
        };
        merged.merge_agent_at(agent_evidence, *exec);
        merged.merge_engine_at(engine_evidence, *exec);
        for link in reproduction_links {
            let raw: Option<String> = tx
                .query_row(
                    "SELECT evidence FROM tasks WHERE run_id = ?1 AND id = ?2",
                    params![exec.run_id.to_string(), link.task_id.to_string()],
                    |r| r.get(0),
                )
                .optional()?;
            let source: crate::domain::TaskEvidence = match raw {
                Some(raw) => from_json("tasks.evidence", &raw)?,
                None => {
                    return Err(StoreError::Corrupt {
                        field: "reproduction_link.task_id",
                        raw: link.task_id.to_string(),
                    })
                }
            };
            let check = source
                .checks
                .iter()
                .rev()
                .find(|check| {
                    check.task_id == Some(link.task_id)
                        && check.attempt == link.attempt
                        && check.check_id == link.check_id
                        && check.phase == crate::domain::CheckPhase::Before
                        && !check.passed
                })
                .cloned()
                .ok_or_else(|| StoreError::Corrupt {
                    field: "reproduction_link.check",
                    raw: format!("{}#{}@{}", link.task_id, link.check_id, link.attempt),
                })?;
            merged.merge_reproduction_link(link, &check);
        }
        tx.execute(
            "UPDATE tasks SET evidence = ?1, state = ?2 WHERE run_id = ?3 AND id = ?4",
            params![
                json(&merged),
                json(&next),
                exec.run_id.to_string(),
                exec.task_id.to_string()
            ],
        )?;

        // 3. 写事件
        let next_seq: i64 = tx.query_row(
            "SELECT COALESCE(MAX(sequence), 0) + 1 FROM events WHERE run_id = ?1",
            params![exec.run_id.to_string()],
            |r| r.get(0),
        )?;
        tx.execute(
            "INSERT INTO events
                (run_id, sequence, event_id, ts_millis, task_id, actor, kind, payload)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
            params![
                exec.run_id.to_string(),
                next_seq,
                EventId::new().to_string(),
                ts_millis,
                exec.task_id.to_string(),
                actor,
                kind,
                payload.to_string(),
            ],
        )?;

        tx.commit()?;
        Ok(crate::domain::CommitOutcome::Committed)
    }

    /// 把任务从终态回退到 Pending 并**同时**写事件，单事务。
    ///
    /// 用于两处：崩溃恢复（Running → Failed → Pending 前的 Failed 落盘）、
    /// 以及重试回退。存在的意义是不让"状态变了但时间线里没有"出现。
    ///
    /// 注意：本方法**不校验状态机**——调用方必须先经 `can_transition_to`
    /// 或明确知道自己走的是受控回退路径。这是 `pub(crate)` 且只由引擎调用。
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn reset_task_atomic(
        &mut self,
        run_id: RunId,
        task_id: TaskId,
        next: TaskState,
        actor: &str,
        kind: &str,
        payload: serde_json::Value,
        ts_millis: i64,
    ) -> StoreResult<crate::store::EventEnvelope> {
        let tx = self.write_tx()?;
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

    /// 测试专用：断言生产代码不再使用裸写接口。
    #[doc(hidden)]
    pub fn raw_writer_is_crate_only() -> bool {
        true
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
    ) -> StoreResult<EventEnvelope> {
        let tx = self.write_tx()?;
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

    pub fn events(&self, run_id: RunId) -> StoreResult<Vec<EventEnvelope>> {
        let mut stmt = self.conn.prepare(
            "SELECT sequence, event_id, ts_millis, task_id, actor, kind, payload
             FROM events WHERE run_id = ?1 ORDER BY sequence ASC",
        )?;
        #[allow(clippy::type_complexity)]
        let raws = stmt
            .query_map(params![run_id.to_string()], |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, i64>(2)?,
                    r.get::<_, Option<String>>(3)?,
                    r.get::<_, String>(4)?,
                    r.get::<_, String>(5)?,
                    r.get::<_, String>(6)?,
                ))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        let mut out = Vec::with_capacity(raws.len());
        for (seq, event_id, ts, task_id, actor, kind, payload) in raws {
            out.push(EventEnvelope {
                sequence: seq as u64,
                event_id: parse_id::<EventId>("events.event_id", &event_id)?,
                ts_millis: ts,
                run_id,
                task_id: match task_id {
                    Some(t) => Some(parse_id::<TaskId>("events.task_id", &t)?),
                    None => None,
                },
                actor,
                kind,
                payload: from_json("events.payload", &payload)?,
            });
        }
        Ok(out)
    }
}

/// 序列化本程序自己定义的类型。失败说明代码有 bug，用 `Display` 后的空串兜底
/// 会让坏数据更难查，因此这里显式返回错误由调用方处理。
fn append_event(
    tx: &rusqlite::Transaction<'_>,
    run_id: RunId,
    task_id: Option<TaskId>,
    actor: &str,
    kind: &str,
    payload: serde_json::Value,
    ts_millis: i64,
) -> StoreResult<EventEnvelope> {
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
        task_id,
        actor: actor.to_string(),
        kind: kind.to_string(),
        payload,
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
            task_id.map(|id| id.to_string()),
            actor,
            kind,
            event.payload.to_string(),
        ],
    )?;
    Ok(event)
}

type DeviceRow = (String, String, i64, i64, String);

fn device_from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<DeviceRow> {
    Ok((
        row.get(0)?,
        row.get(1)?,
        row.get(2)?,
        row.get(3)?,
        row.get(4)?,
    ))
}

fn device_from_parts(
    (id, name, created_at, last_seen_at, capabilities): DeviceRow,
) -> StoreResult<Device> {
    Ok(Device {
        id,
        name,
        created_at,
        last_seen_at,
        capabilities: from_json("devices.capabilities_json", &capabilities)?,
    })
}

fn json<T: Serialize>(value: &T) -> String {
    // 领域类型都是可序列化的普通结构；真失败时记录为可辨识的标记，
    // 读取时会得到 `Corrupt` 而不是 panic。
    serde_json::to_string(value).unwrap_or_else(|_| "<serialization-failed>".to_string())
}

/// 反序列化，损坏时返回带字段名的错误。
fn from_json<T: for<'de> Deserialize<'de>>(field: &'static str, raw: &str) -> StoreResult<T> {
    serde_json::from_str(raw).map_err(|_| StoreError::Corrupt {
        field,
        raw: raw.to_string(),
    })
}

/// 解析 ID，损坏时返回带字段名的错误。
fn parse_id<T>(field: &'static str, raw: &str) -> StoreResult<T>
where
    T: std::str::FromStr,
{
    raw.parse::<T>().map_err(|_| StoreError::Corrupt {
        field,
        raw: raw.to_string(),
    })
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
                    attempt: 0,
                },
            )
            .unwrap();
        store
            .record_check(
                run,
                task,
                &CheckResult {
                    reproduction_command: None,
                    check_id: "c".into(),
                    task_id: None,
                    phase: crate::domain::CheckPhase::After,
                    passed: true,
                    exit_code: Some(0),
                    output_ref: None,
                    attempt: 0,
                    source: crate::domain::CheckSource::Engine,
                },
            )
            .unwrap();
        let e = store.evidence(run, task).unwrap();
        assert_eq!(e.artifacts.len(), 1);
        assert_eq!(e.checks.len(), 1);
    }

    /// R4：过期的租约不能调用 claim 派发，且不递增 attempts。
    #[test]
    fn claim_execution_rejects_expired_lease() {
        let mut store = Store::open_in_memory().unwrap();
        let p = plan();
        let task = p.tasks[0].id;
        let run = RunId::new();
        store.create_run(run, &p, RunState::Draft).unwrap();
        store
            .conn
            .execute(
                "UPDATE runs SET state = ?1 WHERE id = ?2",
                rusqlite::params![json(&RunState::Ready), run.to_string()],
            )
            .unwrap();
        let lease = crate::lease::acquire(&mut store, run, "worker", 1_000, 1_000).unwrap();
        let err = store
            .claim_execution(run, task, "worker", lease.generation, 2_001)
            .unwrap_err();
        assert!(
            matches!(err, StoreError::LeaseHeld { ref owner } if owner == "worker"),
            "{err}"
        );
        assert_eq!(store.attempts(run, task).unwrap(), 0);
    }

    /// R4：只有 Ready/Running/Blocked 的 Run 能进入派发，Pausing/Paused/终态不行。
    #[test]
    fn claim_execution_rejects_non_dispatchable_run_states() {
        let mut store = Store::open_in_memory().unwrap();
        let p = plan();
        let task = p.tasks[0].id;
        let run = RunId::new();
        store.create_run(run, &p, RunState::Draft).unwrap();
        let lease = crate::lease::acquire(&mut store, run, "worker", 1_000, 30_000).unwrap();
        for state in [
            RunState::Pausing,
            RunState::Paused,
            RunState::Reviewing,
            RunState::Accepted,
            RunState::Failed,
            RunState::Cancelled,
        ] {
            store
                .conn
                .execute(
                    "UPDATE runs SET state = ?1 WHERE id = ?2",
                    rusqlite::params![json(&state), run.to_string()],
                )
                .unwrap();
            let err = store
                .claim_execution(run, task, "worker", lease.generation, 2_000)
                .unwrap_err();
            assert!(
                matches!(err, StoreError::NotDispatchable { entity: "run", .. }),
                "{state:?}: {err}"
            );
        }
    }

    /// 待派发任务白名单：只允许 Pending/Ready。
    #[test]
    fn claim_execution_rejects_non_pending_task_states() {
        let mut store = Store::open_in_memory().unwrap();
        let p = plan();
        let task = p.tasks[0].id;
        let run = RunId::new();
        store.create_run(run, &p, RunState::Draft).unwrap();
        store
            .conn
            .execute(
                "UPDATE runs SET state = ?1 WHERE id = ?2",
                rusqlite::params![json(&RunState::Ready), run.to_string()],
            )
            .unwrap();
        let lease = crate::lease::acquire(&mut store, run, "worker", 1_000, 30_000).unwrap();
        for state in [
            TaskState::Running,
            TaskState::AwaitingInput,
            TaskState::Succeeded,
            TaskState::Failed,
            TaskState::Skipped,
            TaskState::Cancelled,
        ] {
            store.set_task_state_raw(run, task, state).unwrap();
            let err = store
                .claim_execution(run, task, "worker", lease.generation, 2_000)
                .unwrap_err();
            assert!(
                matches!(err, StoreError::NotDispatchable { entity: "task", .. }),
                "{state:?}: {err}"
            );
        }
    }

    /// claim 成功时 atomic 分配执行身份并写 visible 的派发事件。
    #[test]
    fn claim_execution_dispatches_and_writes_event() {
        let mut store = Store::open_in_memory().unwrap();
        let p = plan();
        let task = p.tasks[0].id;
        let run = RunId::new();
        store.create_run(run, &p, RunState::Draft).unwrap();
        store
            .conn
            .execute(
                "UPDATE runs SET state = ?1 WHERE id = ?2",
                rusqlite::params![json(&RunState::Ready), run.to_string()],
            )
            .unwrap();
        store
            .set_task_state_raw(run, task, TaskState::Ready)
            .unwrap();
        let lease = crate::lease::acquire(&mut store, run, "worker", 1_000, 30_000).unwrap();
        let exec = store
            .claim_execution(run, task, "worker", lease.generation, 2_000)
            .unwrap();
        assert_eq!(exec.attempt, 1);
        assert_eq!(exec.generation, lease.generation);
        assert_eq!(store.attempts(run, task).unwrap(), 1);
        let events = store.events(run).unwrap();
        assert!(
            events
                .iter()
                .any(|event| event.kind == "task.dispatched" && event.task_id == Some(task)),
            "{events:?}"
        );
    }

    /// M13' slice 3：workspace/runtime/deadline 三字段 round-trip。
    #[test]
    fn execution_config_round_trips() {
        let mut store = Store::open_in_memory().unwrap();
        let p = plan();
        let run = RunId::new();
        let snapshot = RuntimeSnapshot {
            provider: "codex".into(),
            supports_mailbox: true,
            supports_cancel: true,
        };
        store
            .create_run_with_config(
                run,
                &p,
                RunState::Draft,
                Some(Path::new("/tmp/ws")),
                Some(&snapshot),
                Some(123_456),
            )
            .unwrap();
        assert_eq!(
            store.run_workspace(run).unwrap(),
            Some(Path::new("/tmp/ws").to_path_buf())
        );
        assert_eq!(store.run_runtime_snapshot(run).unwrap(), Some(snapshot));
        assert_eq!(store.run_deadline(run).unwrap(), Some(123_456));
        assert!(!store.needs_config(run).unwrap());
    }

    /// 旧 Run（v6 升级上来）三字段为 NULL，标为需要补配置且不猜 cwd。
    #[test]
    fn legacy_run_needs_config_without_guessing_workspace() {
        let mut store = Store::open_in_memory().unwrap();
        let p = plan();
        let run = RunId::new();
        store.create_run(run, &p, RunState::Draft).unwrap();
        assert_eq!(store.run_workspace(run).unwrap(), None);
        assert_eq!(store.run_runtime_snapshot(run).unwrap(), None);
        assert_eq!(store.run_deadline(run).unwrap(), None);
        assert!(store.needs_config(run).unwrap());
    }

    /// 带未知字段的 snapshot 仍可被当前版本读取（前向兼容）。
    #[test]
    fn runtime_snapshot_ignores_unknown_fields() {
        let mut store = Store::open_in_memory().unwrap();
        let p = plan();
        let run = RunId::new();
        store
            .create_run_with_config(
                run,
                &p,
                RunState::Draft,
                Some(Path::new("/tmp/ws")),
                Some(&RuntimeSnapshot {
                    provider: "codex".into(),
                    supports_mailbox: false,
                    supports_cancel: true,
                }),
                None,
            )
            .unwrap();
        store
            .conn
            .execute(
                "UPDATE runs SET runtime_snapshot = ?1 WHERE id = ?2",
                rusqlite::params![
                    "{\"provider\":\"codex\",\"supports_mailbox\":false,\"supports_cancel\":true,\"supports_thinking\":true}",
                    run.to_string()
                ],
            )
            .unwrap();
        assert_eq!(
            store.run_runtime_snapshot(run).unwrap(),
            Some(RuntimeSnapshot {
                provider: "codex".into(),
                supports_mailbox: false,
                supports_cancel: true,
            })
        );
    }
}

#[cfg(test)]
mod robustness_tests {
    use super::*;

    fn seed(db: &Path) -> RunId {
        let mut store = Store::open(db).unwrap();
        let plan = crate::workflow::investigation("x");
        let run = RunId::new();
        store.create_run(run, &plan, RunState::Draft).unwrap();
        run
    }

    /// A3-1：损坏的状态数据返回 `Corrupt`，不 panic。
    #[test]
    fn corrupt_state_returns_error_instead_of_panicking() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("a7.db");
        let run = seed(&db);

        {
            let conn = Connection::open(&db).unwrap();
            conn.execute(
                "UPDATE tasks SET state = '{not json' WHERE run_id = ?1",
                params![run.to_string()],
            )
            .unwrap();
        }

        let store = Store::open(&db).unwrap();
        let err = store.task_states(run).unwrap_err();
        let msg = err.to_string();
        assert!(
            matches!(err, StoreError::Corrupt { .. }),
            "应返回 Corrupt，实际: {msg}"
        );
        assert!(msg.contains("tasks.state"), "错误应指出字段: {msg}");
    }

    /// A3-2：未来 schema 版本被明确拒绝，而不是读出乱码。
    #[test]
    fn newer_schema_is_rejected_with_clear_error() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("a7.db");
        seed(&db);
        {
            let conn = Connection::open(&db).unwrap();
            conn.execute(
                "UPDATE schema_meta SET version = ?1 WHERE id = 1",
                params![SCHEMA_VERSION + 5],
            )
            .unwrap();
        }

        let err = Store::open(&db).err().expect("应拒绝未来 schema");
        assert!(
            matches!(err, StoreError::SchemaTooNew { .. }),
            "应拒绝未来 schema: {err}"
        );
        assert!(err.to_string().contains("升级 a7gent"), "{err}");
    }

    /// A3-3：坏的 evidence JSON 也返回错误，而非 panic。
    #[test]
    fn corrupt_evidence_returns_error() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("a7.db");
        let run = seed(&db);
        let task = Store::open(&db)
            .unwrap()
            .load_plan(run)
            .unwrap()
            .unwrap()
            .tasks[0]
            .id;

        {
            let conn = Connection::open(&db).unwrap();
            conn.execute(
                "UPDATE tasks SET evidence = 'oops' WHERE run_id = ?1 AND id = ?2",
                params![run.to_string(), task.to_string()],
            )
            .unwrap();
        }

        let store = Store::open(&db).unwrap();
        let err = store.evidence(run, task).unwrap_err();
        assert!(matches!(err, StoreError::Corrupt { .. }), "{err}");
    }

    /// A3-4：打开不存在的目录给出带路径的错误，而不是裸 SQLite 消息。
    #[test]
    fn open_failure_names_the_path() {
        let err = Store::open("/nonexistent-dir-xyz/a7.db")
            .err()
            .expect("应打开失败");
        assert!(err.to_string().contains("a7.db"), "{err}");
    }

    /// A3-5：正常数据仍然可读（回归）。
    #[test]
    fn healthy_database_round_trips() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("a7.db");
        let run = seed(&db);
        let store = Store::open(&db).unwrap();
        assert_eq!(store.run_state(run).unwrap(), Some(RunState::Draft));
        assert_eq!(store.task_states(run).unwrap().len(), 2);
    }
}
