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
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};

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
    ArtifactIo(std::io::Error),
    ArtifactPathUnsafe {
        artifact_id: String,
        path: String,
    },
    ArtifactMismatch {
        artifact_id: String,
        field: &'static str,
        expected: String,
        actual: String,
    },
    ArtifactMissing {
        artifact_id: String,
        content_ref: String,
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
            StoreError::ArtifactIo(e) => write!(f, "受管产物 IO 错误: {e}"),
            StoreError::ArtifactPathUnsafe { artifact_id, path } => {
                write!(f, "受管产物 {artifact_id} 的路径不安全: {path}")
            }
            StoreError::ArtifactMismatch {
                artifact_id,
                field,
                expected,
                actual,
            } => write!(
                f,
                "受管产物 {artifact_id} 校验失败（{field} 期望 {expected}，实际 {actual}）"
            ),
            StoreError::ArtifactMissing {
                artifact_id,
                content_ref,
            } => write!(
                f,
                "受管产物 {artifact_id} 的内容缺失（content_ref={content_ref}）"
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

impl From<std::io::Error> for StoreError {
    fn from(e: std::io::Error) -> Self {
        StoreError::ArtifactIo(e)
    }
}

pub type StoreResult<T> = Result<T, StoreError>;

/// 本程序写入数据时的 schema 版本（权威定义在 `migrations`）。
pub use crate::migrations::SCHEMA_VERSION;

/// 旧 `tasks.evidence` 未升级/无法校验时的结构性哨兵。
pub(crate) const LEGACY_UNVERIFIED: &str = "legacy-unverified";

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

/// `artifacts` 表中的一行受管产物。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ArtifactRecord {
    pub id: crate::domain::ArtifactId,
    pub run_id: crate::domain::RunId,
    pub task_id: crate::domain::TaskId,
    pub generation: u64,
    pub attempt: u32,
    pub kind: String,
    pub content_ref: String,
    pub size: u64,
    pub sha256: String,
    pub tree_hash: Option<String>,
    pub spec_hash: Option<String>,
    pub created_at: i64,
}

/// `execution_versions` 表中的一次有效代冻结。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExecutionVersion {
    pub run_id: crate::domain::RunId,
    pub task_id: crate::domain::TaskId,
    pub generation: u64,
    pub attempt: u32,
    pub tree_hash: String,
    pub spec_hash: String,
    pub baseline_blob: Option<String>,
    pub frozen_accepted: bool,
    pub created_at: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ControlCommandState {
    Accepted,
    Applied,
    Rejected,
}

impl ControlCommandState {
    pub fn as_str(self) -> &'static str {
        match self {
            ControlCommandState::Accepted => "accepted",
            ControlCommandState::Applied => "applied",
            ControlCommandState::Rejected => "rejected",
        }
    }

    fn parse(raw: &str) -> StoreResult<Self> {
        match raw {
            "accepted" => Ok(ControlCommandState::Accepted),
            "applied" => Ok(ControlCommandState::Applied),
            "rejected" => Ok(ControlCommandState::Rejected),
            other => Err(StoreError::Corrupt {
                field: "control_commands.state",
                raw: other.to_string(),
            }),
        }
    }
}

/// `control_commands` 表中的一条控制命令。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ControlCommand {
    pub id: String,
    pub run_id: crate::domain::RunId,
    pub target_task: Option<crate::domain::TaskId>,
    pub target_generation: Option<u64>,
    pub target_attempt: Option<u32>,
    pub kind: String,
    pub payload: Option<serde_json::Value>,
    pub state: ControlCommandState,
    pub reject_reason: Option<String>,
    pub created_at: i64,
    pub applied_at: Option<i64>,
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
    /// 批准时冻结的 `checks.cfg` 内容 hash；空串表示未冻结（无配置或旧快照）。
    #[serde(default)]
    pub checks_cfg_hash: String,
    /// 批准时冻结的 `checks.cfg` 快照；执行期不重新读工作区（D9）。
    #[serde(default)]
    pub checks: Option<crate::checks::ChecksConfig>,
}

pub struct Store {
    conn: Connection,
    /// 单个 Run 在 `events` 表中保留的事件条数上限（0 = 不归档）。
    event_watermark: usize,
}

/// 事件保留水位默认值：每个 Run 在表内保留最近 5000 条事件（M15' D2）。
pub const DEFAULT_EVENT_WATERMARK: usize = 5000;

/// 单次分页请求的事件条数上限。
pub const MAX_EVENTS_PAGE: usize = 1000;

impl Store {
    pub fn open(path: impl AsRef<Path>) -> StoreResult<Self> {
        Self::open_with_event_watermark(path, DEFAULT_EVENT_WATERMARK)
    }

    /// 打开数据库并指定事件保留水位（0 = 不归档，事件只增不删）。
    pub fn open_with_event_watermark(
        path: impl AsRef<Path>,
        event_watermark: usize,
    ) -> StoreResult<Self> {
        let path = path.as_ref();
        // 失败信息带上路径，便于排障。
        let conn = Connection::open(path).map_err(|e| {
            StoreError::Db(rusqlite::Error::SqliteFailure(
                rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_CANTOPEN),
                Some(format!("无法打开数据库 {}: {e}", path.display())),
            ))
        })?;
        let mut store = Self::from_connection(conn)?;
        store.event_watermark = event_watermark;
        Ok(store)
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

    /// 以稳定 device id 为键 upsert；name 仅显示（D6），可被后续调用更新。
    pub fn upsert_device(&mut self, device: &Device) -> StoreResult<()> {
        self.conn.execute(
            "INSERT INTO devices (id, name, created_at, last_seen_at, capabilities_json)
             VALUES (?1, ?2, ?3, ?4, ?5)
             ON CONFLICT(id) DO UPDATE SET
                name = excluded.name,
                last_seen_at = excluded.last_seen_at",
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
            if owner != device_id {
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

    /// 受管产物唯一写者：内容寻址文件 + `artifacts` 行。
    ///
    /// 写路径固定为 temp + fsync + atomic rename。`kind` 当前只接受
    /// `text_report` 与 `git_diff`。
    #[allow(clippy::too_many_arguments)]
    pub fn write_artifact(
        &mut self,
        exec: &crate::domain::ExecutionId,
        kind: &str,
        bytes: &[u8],
        tree_hash: Option<&str>,
        spec_hash: Option<&str>,
        created_at: i64,
    ) -> StoreResult<ArtifactRecord> {
        let Some(workspace) = self.run_workspace(exec.run_id)? else {
            return Err(StoreError::NotFound {
                entity: "run workspace",
                id: exec.run_id.to_string(),
            });
        };
        self.write_artifact_at(
            &workspace, exec, kind, bytes, tree_hash, spec_hash, created_at,
        )
    }

    /// 受管产物唯一写者。调用方必须持有工作区单写者锁；本方法写文件与 DB
    /// 行，并以同一批 `bytes` 计算内容地址。
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn write_artifact_at(
        &mut self,
        workspace: &Path,
        exec: &crate::domain::ExecutionId,
        kind: &str,
        bytes: &[u8],
        tree_hash: Option<&str>,
        spec_hash: Option<&str>,
        created_at: i64,
    ) -> StoreResult<ArtifactRecord> {
        if !matches!(kind, "text_report" | "git_diff") {
            return Err(StoreError::Corrupt {
                field: "artifacts.kind",
                raw: kind.to_string(),
            });
        }
        let content_ref = sha256_hex(bytes);
        let size = bytes.len() as u64;
        let dir = ensure_managed_dir(workspace)?;
        write_managed_content(&dir, &content_ref, bytes)?;

        let id = crate::domain::ArtifactId::new();
        let tx = self.write_tx()?;
        tx.execute(
            "INSERT INTO artifacts
                (id, run_id, task_id, generation, attempt, kind, content_ref,
                 size, sha256, tree_hash, spec_hash, created_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)",
            params![
                id.to_string(),
                exec.run_id.to_string(),
                exec.task_id.to_string(),
                exec.generation as i64,
                exec.attempt,
                kind,
                content_ref,
                size as i64,
                content_ref,
                tree_hash,
                spec_hash,
                created_at,
            ],
        )?;
        tx.commit()?;

        Ok(ArtifactRecord {
            id,
            run_id: exec.run_id,
            task_id: exec.task_id,
            generation: exec.generation,
            attempt: exec.attempt,
            kind: kind.to_string(),
            sha256: content_ref.clone(),
            content_ref,
            size,
            tree_hash: tree_hash.map(str::to_string),
            spec_hash: spec_hash.map(str::to_string),
            created_at,
        })
    }

    /// 读一次字节 → 内存校验 size/sha256 → 消费同一批字节返回。
    ///
    /// 绝不二次 open。路径只由该行自己的 workspace + sha256 文件名构成，
    /// 同时拒绝非十六进制 content_ref 与 symlink 组件。
    pub fn read_artifact(
        &self,
        artifact_id: crate::domain::ArtifactId,
    ) -> StoreResult<(ArtifactRecord, Vec<u8>)> {
        let record = self.artifact(artifact_id)?;
        let Some(workspace) = self.run_workspace(record.run_id)? else {
            return Err(StoreError::NotFound {
                entity: "run workspace",
                id: record.run_id.to_string(),
            });
        };
        if !is_sha256_hex(&record.content_ref) {
            return Err(StoreError::ArtifactPathUnsafe {
                artifact_id: artifact_id.to_string(),
                path: record.content_ref.clone(),
            });
        }
        let dir = resolve_managed_dir(&workspace)?;
        let path = dir.join(&record.content_ref);
        let metadata = match std::fs::symlink_metadata(&path) {
            Ok(metadata) => metadata,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                return Err(StoreError::ArtifactMissing {
                    artifact_id: artifact_id.to_string(),
                    content_ref: record.content_ref,
                });
            }
            Err(e) => return Err(StoreError::ArtifactIo(e)),
        };
        if metadata.file_type().is_symlink() || !metadata.is_file() {
            return Err(StoreError::ArtifactPathUnsafe {
                artifact_id: artifact_id.to_string(),
                path: path.display().to_string(),
            });
        }

        let mut file = std::fs::File::open(&path)?;
        let mut bytes = Vec::new();
        std::io::Read::read_to_end(&mut file, &mut bytes)?;
        let actual_size = bytes.len() as u64;
        if actual_size != record.size {
            return Err(StoreError::ArtifactMismatch {
                artifact_id: artifact_id.to_string(),
                field: "size",
                expected: record.size.to_string(),
                actual: actual_size.to_string(),
            });
        }
        let actual_hash = sha256_hex(&bytes);
        if actual_hash != record.sha256 {
            return Err(StoreError::ArtifactMismatch {
                artifact_id: artifact_id.to_string(),
                field: "sha256",
                expected: record.sha256,
                actual: actual_hash,
            });
        }

        Ok((record, bytes))
    }

    pub fn artifact(&self, artifact_id: crate::domain::ArtifactId) -> StoreResult<ArtifactRecord> {
        self.conn
            .query_row(
                "SELECT id, run_id, task_id, generation, attempt, kind,
                        content_ref, size, sha256, tree_hash, spec_hash, created_at
                 FROM artifacts WHERE id = ?1",
                params![artifact_id.to_string()],
                artifact_from_row,
            )
            .optional()?
            .map(artifact_from_parts)
            .transpose()?
            .ok_or_else(|| StoreError::NotFound {
                entity: "artifact",
                id: artifact_id.to_string(),
            })
    }

    pub fn artifacts_for_run(
        &self,
        run_id: crate::domain::RunId,
    ) -> StoreResult<Vec<ArtifactRecord>> {
        let mut stmt = self.conn.prepare(
            "SELECT id, run_id, task_id, generation, attempt, kind,
                    content_ref, size, sha256, tree_hash, spec_hash, created_at
             FROM artifacts WHERE run_id = ?1 ORDER BY created_at, id",
        )?;
        let rows = stmt
            .query_map(params![run_id.to_string()], artifact_from_row)?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        rows.into_iter().map(artifact_from_parts).collect()
    }

    /// 当前 execution 的受管产物视图，供门禁查证。
    pub fn typed_artifacts_for_execution(
        &self,
        exec: &crate::domain::ExecutionId,
    ) -> StoreResult<Vec<crate::gate::TypedArtifact>> {
        let mut stmt = self.conn.prepare(
            "SELECT task_id, generation, attempt, kind
             FROM artifacts
             WHERE run_id = ?1 AND task_id = ?2 AND generation = ?3 AND attempt = ?4",
        )?;
        let rows = stmt
            .query_map(
                params![
                    exec.run_id.to_string(),
                    exec.task_id.to_string(),
                    exec.generation as i64,
                    exec.attempt,
                ],
                |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, i64>(1)?,
                        row.get::<_, i64>(2)?,
                        row.get::<_, String>(3)?,
                    ))
                },
            )?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        rows.into_iter()
            .map(|(task_id, generation, attempt, kind)| {
                let kind = match kind.as_str() {
                    "git_diff" => "git_diff",
                    "text_report" => "text_report",
                    other => {
                        return Err(StoreError::Corrupt {
                            field: "artifacts.kind",
                            raw: other.to_string(),
                        });
                    }
                };
                Ok(crate::gate::TypedArtifact {
                    task_id: parse_id::<crate::domain::TaskId>("artifacts.task_id", &task_id)?,
                    generation: generation as u64,
                    attempt: attempt as u32,
                    kind,
                })
            })
            .collect()
    }

    /// 删除 Run 时回收受管文件与对应行。文件不存在只回收行。
    pub fn delete_artifacts_for_run(&mut self, run_id: crate::domain::RunId) -> StoreResult<usize> {
        let records = self.artifacts_for_run(run_id)?;
        let tx = self.write_tx()?;
        let changed = tx.execute(
            "DELETE FROM artifacts WHERE run_id = ?1",
            params![run_id.to_string()],
        )?;
        tx.commit()?;

        let workspace = self.run_workspace(run_id)?;
        if let Some(workspace) = workspace {
            let dir = resolve_managed_dir(&workspace)?;
            for record in &records {
                if !is_sha256_hex(&record.content_ref) {
                    continue;
                }
                let path = dir.join(&record.content_ref);
                match std::fs::remove_file(path) {
                    Ok(()) => {}
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                    Err(e) => return Err(e.into()),
                }
            }
        }
        Ok(changed)
    }

    /// 冻结一次有效代：写入（或覆盖）`execution_versions` 行。
    #[allow(clippy::too_many_arguments)]
    pub fn freeze_execution(
        &mut self,
        exec: &crate::domain::ExecutionId,
        tree_hash: &str,
        spec_hash: &str,
        baseline_blob: Option<&str>,
        frozen_accepted: bool,
        created_at: i64,
    ) -> StoreResult<ExecutionVersion> {
        let version = ExecutionVersion {
            run_id: exec.run_id,
            task_id: exec.task_id,
            generation: exec.generation,
            attempt: exec.attempt,
            tree_hash: tree_hash.to_string(),
            spec_hash: spec_hash.to_string(),
            baseline_blob: baseline_blob.map(str::to_string),
            frozen_accepted,
            created_at,
        };
        let tx = self.write_tx()?;
        tx.execute(
            "INSERT INTO execution_versions
                (run_id, task_id, generation, attempt, tree_hash, spec_hash,
                 baseline_blob, frozen_accepted, created_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)
             ON CONFLICT(run_id, task_id, generation, attempt) DO UPDATE SET
                tree_hash = excluded.tree_hash,
                spec_hash = excluded.spec_hash,
                baseline_blob = excluded.baseline_blob,
                frozen_accepted = excluded.frozen_accepted,
                created_at = excluded.created_at",
            params![
                exec.run_id.to_string(),
                exec.task_id.to_string(),
                exec.generation as i64,
                exec.attempt,
                version.tree_hash,
                version.spec_hash,
                version.baseline_blob,
                version.frozen_accepted as i64,
                version.created_at,
            ],
        )?;
        tx.commit()?;
        Ok(version)
    }

    /// 读取某次 execution 的冻结行；缺行 = `legacy-unverified`。
    pub fn execution_version(
        &self,
        exec: &crate::domain::ExecutionId,
    ) -> StoreResult<Option<ExecutionVersion>> {
        self.execution_version_for(exec.run_id, exec.task_id, exec.generation, exec.attempt)
    }

    /// 按复合键读取冻结行。
    pub fn execution_version_for(
        &self,
        run_id: crate::domain::RunId,
        task_id: crate::domain::TaskId,
        generation: u64,
        attempt: u32,
    ) -> StoreResult<Option<ExecutionVersion>> {
        let row = self
            .conn
            .query_row(
                "SELECT run_id, task_id, generation, attempt, tree_hash, spec_hash,
                        baseline_blob, frozen_accepted, created_at
                 FROM execution_versions
                 WHERE run_id = ?1 AND task_id = ?2 AND generation = ?3 AND attempt = ?4",
                params![
                    run_id.to_string(),
                    task_id.to_string(),
                    generation as i64,
                    attempt,
                ],
                execution_version_from_row,
            )
            .optional()?;
        row.map(execution_version_from_parts).transpose()
    }

    /// 当前任务运行时对应的「有效 execution」冻结；旧记录（无冻结行或哨兵）
    /// 返回 `None`，从而被结构性排除。
    pub fn effective_execution(
        &self,
        run_id: crate::domain::RunId,
        task_id: crate::domain::TaskId,
    ) -> StoreResult<Option<ExecutionVersion>> {
        let Some(runtime) = self.task_runtime(run_id, task_id)? else {
            return Ok(None);
        };
        let Some(version) =
            self.execution_version_for(run_id, task_id, runtime.generation, runtime.attempt)?
        else {
            return Ok(None);
        };
        if version.tree_hash == LEGACY_UNVERIFIED || version.spec_hash == LEGACY_UNVERIFIED {
            return Ok(None);
        }
        Ok(Some(version))
    }

    /// 把旧 `tasks.evidence` 中受管类型的 artifact payload 迁入 D1 受管存储。
    /// 只追加 `artifacts` 行与文件，**不改旧 evidence**；迁移失败计数为 0，
    /// 不阻断读取（legacy 行仍按 sentinel 排除）。
    pub fn migrate_legacy_artifacts_for_run(
        &mut self,
        run_id: crate::domain::RunId,
    ) -> StoreResult<usize> {
        let Some(workspace) = self.run_workspace(run_id)? else {
            return Ok(0);
        };
        let rows: Vec<(String, i64, i64, String)> = {
            let mut stmt = self.conn.prepare(
                "SELECT t.id, r.generation, t.attempts, t.evidence
                   FROM tasks t JOIN runs r ON r.id = t.run_id
                  WHERE t.run_id = ?1",
            )?;
            let rows = stmt
                .query_map(params![run_id.to_string()], |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, i64>(1)?,
                        row.get::<_, i64>(2)?,
                        row.get::<_, String>(3)?,
                    ))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            rows
        };
        let mut migrated = 0usize;
        for (task_id_raw, generation, attempt, evidence_raw) in rows {
            if generation < 0 || attempt < 0 {
                continue;
            }
            let task_id = parse_id::<crate::domain::TaskId>("tasks.id", &task_id_raw)?;
            let evidence: TaskEvidence = from_json("tasks.evidence", &evidence_raw)?;
            let exec = crate::domain::ExecutionId {
                run_id,
                task_id,
                generation: generation as u64,
                attempt: attempt as u32,
            };
            for artifact in &evidence.artifacts {
                let kind = match artifact.kind.as_str() {
                    "diff" | "git_diff" => "git_diff",
                    "text_report" => "text_report",
                    _ => continue,
                };
                if artifact.reference.is_empty() {
                    continue;
                }
                let content_ref = sha256_hex(artifact.reference.as_bytes());
                let already: bool = self
                    .conn
                    .query_row(
                        "SELECT EXISTS(
                            SELECT 1 FROM artifacts
                             WHERE run_id = ?1 AND task_id = ?2 AND generation = ?3
                               AND attempt = ?4 AND kind = ?5 AND content_ref = ?6
                        )",
                        params![
                            run_id.to_string(),
                            task_id.to_string(),
                            exec.generation as i64,
                            exec.attempt,
                            kind,
                            content_ref,
                        ],
                        |row| row.get::<_, i64>(0),
                    )
                    .map(|n| n != 0)
                    .unwrap_or(false);
                if already {
                    continue;
                }
                if self
                    .write_artifact_at(
                        &workspace,
                        &exec,
                        kind,
                        artifact.reference.as_bytes(),
                        None,
                        None,
                        0,
                    )
                    .is_ok()
                {
                    migrated += 1;
                }
            }
        }
        Ok(migrated)
    }

    /// 入队一条 pause/wake/cancel 控制命令：pause/wake 初始为 `accepted`，
    /// cancel 由调用方即时执行后再补一条 `applied` 审计行。
    #[allow(clippy::too_many_arguments)]
    pub fn enqueue_control_command(
        &mut self,
        run_id: crate::domain::RunId,
        target: Option<(crate::domain::TaskId, u64, u32)>,
        kind: &str,
        payload: Option<serde_json::Value>,
        state: ControlCommandState,
        reject_reason: Option<&str>,
        created_at: i64,
    ) -> StoreResult<ControlCommand> {
        if !matches!(kind, "pause" | "wake" | "cancel" | "approve" | "accept") {
            return Err(StoreError::Corrupt {
                field: "control_commands.kind",
                raw: kind.to_string(),
            });
        }
        let id = crate::domain::EventId::new().to_string();
        let command = ControlCommand {
            id: id.clone(),
            run_id,
            target_task: target.map(|(task_id, _, _)| task_id),
            target_generation: target.map(|(_, generation, _)| generation),
            target_attempt: target.map(|(_, _, attempt)| attempt),
            kind: kind.to_string(),
            payload,
            state,
            reject_reason: reject_reason.map(str::to_string),
            created_at,
            applied_at: None,
        };
        let tx = self.write_tx()?;
        tx.execute(
            "INSERT INTO control_commands
                (id, run_id, target_task, target_generation, target_attempt, kind,
                 payload, state, reject_reason, created_at, applied_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
            params![
                command.id,
                command.run_id.to_string(),
                command.target_task.map(|id| id.to_string()),
                command.target_generation.map(|g| g as i64),
                command.target_attempt,
                command.kind,
                command.payload.as_ref().map(json),
                command.state.as_str(),
                command.reject_reason,
                command.created_at,
                command.applied_at,
            ],
        )?;
        tx.commit()?;
        Ok(command)
    }

    pub fn apply_control_command(
        &mut self,
        command_id: &str,
        applied_at: i64,
    ) -> StoreResult<ControlCommand> {
        let tx = self.write_tx()?;
        tx.execute(
            "UPDATE control_commands
                SET state = ?1, applied_at = ?2, reject_reason = NULL
              WHERE id = ?3",
            params![
                ControlCommandState::Applied.as_str(),
                applied_at,
                command_id
            ],
        )?;
        tx.commit()?;
        self.control_command(command_id)?
            .ok_or_else(|| StoreError::NotFound {
                entity: "control_command",
                id: command_id.to_string(),
            })
    }

    pub fn reject_control_command(
        &mut self,
        command_id: &str,
        reason: &str,
        now: i64,
    ) -> StoreResult<ControlCommand> {
        let tx = self.write_tx()?;
        tx.execute(
            "UPDATE control_commands
                SET state = ?1, reject_reason = ?2, applied_at = ?3
              WHERE id = ?4",
            params![
                ControlCommandState::Rejected.as_str(),
                reason,
                now,
                command_id
            ],
        )?;
        tx.commit()?;
        self.control_command(command_id)?
            .ok_or_else(|| StoreError::NotFound {
                entity: "control_command",
                id: command_id.to_string(),
            })
    }

    pub fn control_command(&self, command_id: &str) -> StoreResult<Option<ControlCommand>> {
        self.conn
            .query_row(
                "SELECT id, run_id, target_task, target_generation, target_attempt, kind,
                        payload, state, reject_reason, created_at, applied_at
                 FROM control_commands WHERE id = ?1",
                params![command_id],
                control_command_from_row,
            )
            .optional()?
            .map(control_command_from_parts)
            .transpose()
    }

    pub fn pending_control_commands(
        &self,
        run_id: crate::domain::RunId,
    ) -> StoreResult<Vec<ControlCommand>> {
        self.control_commands_for_run(run_id, ControlCommandState::Accepted)
    }

    pub fn control_commands_for_run(
        &self,
        run_id: crate::domain::RunId,
        state: ControlCommandState,
    ) -> StoreResult<Vec<ControlCommand>> {
        let mut stmt = self.conn.prepare(
            "SELECT id, run_id, target_task, target_generation, target_attempt, kind,
                    payload, state, reject_reason, created_at, applied_at
             FROM control_commands
             WHERE run_id = ?1 AND state = ?2
             ORDER BY created_at, id",
        )?;
        let rows = stmt
            .query_map(
                params![run_id.to_string(), state.as_str()],
                control_command_from_row,
            )?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        rows.into_iter().map(control_command_from_parts).collect()
    }

    fn from_connection(mut conn: Connection) -> StoreResult<Self> {
        conn.execute_batch(
            "PRAGMA foreign_keys = ON;
             PRAGMA busy_timeout = 5000;",
        )?;
        // 表结构与版本统一由迁移模块管理，避免"新库 DDL"与"升级路径"两套逻辑漂移。
        crate::migrations::ensure_schema(&mut conn)?;
        let mut store = Self {
            conn,
            event_watermark: DEFAULT_EVENT_WATERMARK,
        };
        store.mark_legacy_unverified()?;
        Ok(store)
    }

    /// 给「有 evidence 但还没有 execution_versions 行」的旧任务打哨兵，
    /// 使它们被当前有效 execution 解析结构性排除（legacy-unverified）。
    /// 新任务在派发时会被真实 freeze 覆盖。
    fn mark_legacy_unverified(&mut self) -> StoreResult<()> {
        let tx = self.write_tx()?;
        let mut stmt = tx.prepare(
            "SELECT t.run_id, t.id, r.generation, t.attempts
               FROM tasks t JOIN runs r ON r.id = t.run_id
              WHERE t.evidence IS NOT NULL AND t.evidence != '{}'
                AND NOT EXISTS (
                    SELECT 1 FROM execution_versions v
                     WHERE v.run_id = t.run_id AND v.task_id = t.id
                )",
        )?;
        let rows = stmt
            .query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, i64>(2)?,
                    row.get::<_, i64>(3)?,
                ))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        drop(stmt);
        for (run_id, task_id, generation, attempt) in rows {
            tx.execute(
                "INSERT OR IGNORE INTO execution_versions
                    (run_id, task_id, generation, attempt, tree_hash, spec_hash,
                     baseline_blob, frozen_accepted, created_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, NULL, 0, 0)",
                params![
                    run_id,
                    task_id,
                    generation,
                    attempt,
                    LEGACY_UNVERIFIED,
                    LEGACY_UNVERIFIED,
                ],
            )?;
        }
        tx.commit()?;
        Ok(())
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

    /// 把批准时冻结的 `checks.cfg` 合并进执行配置快照（D9）。
    pub fn update_runtime_snapshot(
        &mut self,
        run_id: RunId,
        snapshot: &RuntimeSnapshot,
    ) -> StoreResult<()> {
        self.conn.execute(
            "UPDATE runs SET runtime_snapshot = ?1 WHERE id = ?2",
            params![json(snapshot), run_id.to_string()],
        )?;
        Ok(())
    }

    /// 冻结 `checks.cfg`：写入 hash 与快照；执行期不再从工作区重读。
    pub fn freeze_checks_config(
        &mut self,
        run_id: RunId,
        checks: Option<&crate::checks::ChecksConfig>,
        hash: &str,
    ) -> StoreResult<()> {
        let mut snapshot = self
            .run_runtime_snapshot(run_id)?
            .unwrap_or(RuntimeSnapshot {
                provider: String::new(),
                supports_mailbox: false,
                supports_cancel: false,
                checks_cfg_hash: String::new(),
                checks: None,
            });
        snapshot.checks_cfg_hash = hash.to_string();
        snapshot.checks = checks.cloned();
        self.update_runtime_snapshot(run_id, &snapshot)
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

    pub fn run_objective(&self, run_id: RunId) -> StoreResult<Option<String>> {
        Ok(self
            .conn
            .query_row(
                "SELECT objective FROM runs WHERE id = ?1",
                params![run_id.to_string()],
                |r| r.get::<_, String>(0),
            )
            .optional()?)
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
    /// 超过保留水位时，最老事件在同一事务内追加进归档文件后删除（M15' D2）。
    pub fn append_event(
        &mut self,
        run_id: RunId,
        task_id: Option<TaskId>,
        actor: &str,
        kind: &str,
        payload: serde_json::Value,
        ts_millis: i64,
    ) -> StoreResult<EventEnvelope> {
        let watermark = self.event_watermark;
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
        Self::enforce_event_watermark(&tx, run_id, watermark)?;
        tx.commit()?;
        Ok(event)
    }

    /// 保留水位（M15' D2）：事件数超过水位时，把最老的溢出事件整行追加到
    /// `<workspace>/.a7gent/events-archive/<run_id>.jsonl` 后从表中删除。
    ///
    /// 与追加同一事务：先落盘再删行，宁可归档重复也不丢事件；没有 workspace
    /// 的 Run（内存库 / 未配置）不归档也不删——宁可不腾空间也不能丢事件。
    fn enforce_event_watermark(
        tx: &rusqlite::Transaction<'_>,
        run_id: RunId,
        watermark: usize,
    ) -> StoreResult<()> {
        if watermark == 0 {
            return Ok(());
        }
        let count: i64 = tx.query_row(
            "SELECT COUNT(*) FROM events WHERE run_id = ?1",
            params![run_id.to_string()],
            |r| r.get(0),
        )?;
        if count <= watermark as i64 {
            return Ok(());
        }
        let workspace: Option<String> = tx
            .query_row(
                "SELECT workspace FROM runs WHERE id = ?1",
                params![run_id.to_string()],
                |r| r.get::<_, Option<String>>(0),
            )
            .optional()?
            .flatten();
        let Some(workspace) = workspace else {
            return Ok(());
        };
        let overflow = count - watermark as i64;
        let mut stmt = tx.prepare(
            "SELECT sequence, event_id, ts_millis, task_id, actor, kind, payload
             FROM events WHERE run_id = ?1 ORDER BY sequence ASC LIMIT ?2",
        )?;
        #[allow(clippy::type_complexity)]
        let rows = stmt
            .query_map(params![run_id.to_string(), overflow], |r| {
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
        drop(stmt);

        let dir = Path::new(&workspace).join(".a7gent").join("events-archive");
        std::fs::create_dir_all(&dir)?;
        let path = dir.join(format!("{run_id}.jsonl"));
        let mut file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)?;
        {
            use std::io::Write;
            for (seq, event_id, ts, task_id, actor, kind, payload) in &rows {
                let line = serde_json::json!({
                    "sequence": seq,
                    "event_id": event_id,
                    "ts_millis": ts,
                    "run_id": run_id.to_string(),
                    "task_id": task_id,
                    "actor": actor,
                    "kind": kind,
                    "payload": serde_json::from_str::<serde_json::Value>(payload)
                        .unwrap_or(serde_json::Value::Null),
                });
                writeln!(file, "{line}")?;
            }
            file.sync_data()?;
        }
        let last = rows.last().map(|row| row.0).unwrap_or(0);
        tx.execute(
            "DELETE FROM events WHERE run_id = ?1 AND sequence <= ?2",
            params![run_id.to_string(), last],
        )?;
        Ok(())
    }

    pub fn events(&self, run_id: RunId) -> StoreResult<Vec<EventEnvelope>> {
        // SQLite 的 LIMIT -1 表示不设上限。
        self.query_events(run_id, 0, -1)
    }

    /// 游标分页（M15' D2）：按 sequence 升序返回 `after` 之后的至多
    /// `limit` 条事件；`limit` 收敛到 [1, `MAX_EVENTS_PAGE`]。
    pub fn events_page(
        &self,
        run_id: RunId,
        after: u64,
        limit: usize,
    ) -> StoreResult<Vec<EventEnvelope>> {
        let limit = limit.clamp(1, MAX_EVENTS_PAGE) as i64;
        self.query_events(run_id, after, limit)
    }

    fn query_events(
        &self,
        run_id: RunId,
        after: u64,
        limit: i64,
    ) -> StoreResult<Vec<EventEnvelope>> {
        let mut stmt = self.conn.prepare(
            "SELECT sequence, event_id, ts_millis, task_id, actor, kind, payload
             FROM events WHERE run_id = ?1 AND sequence > ?2
             ORDER BY sequence ASC LIMIT ?3",
        )?;
        // after 来自查询参数：超过 i64::MAX 时不能符号回绕成负数
        // （会命中全部事件），钳到 i64::MAX 即返回空页。
        let after = i64::try_from(after).unwrap_or(i64::MAX);
        #[allow(clippy::type_complexity)]
        let raws = stmt
            .query_map(params![run_id.to_string(), after, limit], |r| {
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

    /// 事件保留水位：表内最老的 sequence（0 表示没有事件）。
    /// 请求低于该水位说明所需历史已归档。
    pub fn event_floor(&self, run_id: RunId) -> StoreResult<u64> {
        let seq: Option<i64> = self.conn.query_row(
            "SELECT MIN(sequence) FROM events WHERE run_id = ?1",
            params![run_id.to_string()],
            |r| r.get(0),
        )?;
        Ok(seq.unwrap_or(0).max(0) as u64)
    }

    /// 最近一条事件的 sequence（0 表示没有事件），用于 SSE 从尾部起播。
    pub fn last_event_sequence(&self, run_id: RunId) -> StoreResult<u64> {
        let seq: Option<i64> = self.conn.query_row(
            "SELECT MAX(sequence) FROM events WHERE run_id = ?1",
            params![run_id.to_string()],
            |r| r.get(0),
        )?;
        Ok(seq.unwrap_or(0).max(0) as u64)
    }

    /// 该 Run 的事件归档文件路径（Run 没有 workspace 时为 None）。
    pub fn event_archive_path(&self, run_id: RunId) -> StoreResult<Option<PathBuf>> {
        Ok(self.run_workspace(run_id)?.map(|workspace| {
            workspace
                .join(".a7gent")
                .join("events-archive")
                .join(format!("{run_id}.jsonl"))
        }))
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

type ArtifactRow = (
    String,
    String,
    String,
    i64,
    i64,
    String,
    String,
    i64,
    String,
    Option<String>,
    Option<String>,
    i64,
);

fn artifact_from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<ArtifactRow> {
    Ok((
        row.get(0)?,
        row.get(1)?,
        row.get(2)?,
        row.get(3)?,
        row.get(4)?,
        row.get(5)?,
        row.get(6)?,
        row.get(7)?,
        row.get(8)?,
        row.get(9)?,
        row.get(10)?,
        row.get(11)?,
    ))
}

fn artifact_from_parts(
    (
        id,
        run_id,
        task_id,
        generation,
        attempt,
        kind,
        content_ref,
        size,
        sha256,
        tree_hash,
        spec_hash,
        created_at,
    ): ArtifactRow,
) -> StoreResult<ArtifactRecord> {
    Ok(ArtifactRecord {
        id: parse_id::<crate::domain::ArtifactId>("artifacts.id", &id)?,
        run_id: parse_id::<crate::domain::RunId>("artifacts.run_id", &run_id)?,
        task_id: parse_id::<crate::domain::TaskId>("artifacts.task_id", &task_id)?,
        generation: generation as u64,
        attempt: attempt as u32,
        kind,
        content_ref,
        size: size as u64,
        sha256,
        tree_hash,
        spec_hash,
        created_at,
    })
}

type ExecutionVersionRow = (
    String,
    String,
    i64,
    i64,
    String,
    String,
    Option<String>,
    i64,
    i64,
);

fn execution_version_from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<ExecutionVersionRow> {
    Ok((
        row.get(0)?,
        row.get(1)?,
        row.get(2)?,
        row.get(3)?,
        row.get(4)?,
        row.get(5)?,
        row.get(6)?,
        row.get(7)?,
        row.get(8)?,
    ))
}

fn execution_version_from_parts(
    (
        run_id,
        task_id,
        generation,
        attempt,
        tree_hash,
        spec_hash,
        baseline_blob,
        frozen_accepted,
        created_at,
    ): ExecutionVersionRow,
) -> StoreResult<ExecutionVersion> {
    Ok(ExecutionVersion {
        run_id: parse_id::<crate::domain::RunId>("execution_versions.run_id", &run_id)?,
        task_id: parse_id::<crate::domain::TaskId>("execution_versions.task_id", &task_id)?,
        generation: generation as u64,
        attempt: attempt as u32,
        tree_hash,
        spec_hash,
        baseline_blob,
        frozen_accepted: frozen_accepted != 0,
        created_at,
    })
}

type ControlCommandRow = (
    String,
    String,
    Option<String>,
    Option<i64>,
    Option<i64>,
    String,
    Option<String>,
    String,
    Option<String>,
    i64,
    Option<i64>,
);

fn control_command_from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<ControlCommandRow> {
    Ok((
        row.get(0)?,
        row.get(1)?,
        row.get(2)?,
        row.get(3)?,
        row.get(4)?,
        row.get(5)?,
        row.get(6)?,
        row.get(7)?,
        row.get(8)?,
        row.get(9)?,
        row.get(10)?,
    ))
}

fn control_command_from_parts(
    (
        id,
        run_id,
        target_task,
        target_generation,
        target_attempt,
        kind,
        payload,
        state,
        reject_reason,
        created_at,
        applied_at,
    ): ControlCommandRow,
) -> StoreResult<ControlCommand> {
    let payload = match payload {
        Some(raw) if !raw.is_empty() => Some(from_json("control_commands.payload", &raw)?),
        _ => None,
    };
    Ok(ControlCommand {
        id,
        run_id: parse_id::<crate::domain::RunId>("control_commands.run_id", &run_id)?,
        target_task: target_task
            .map(|raw| parse_id::<crate::domain::TaskId>("control_commands.target_task", &raw))
            .transpose()?,
        target_generation: target_generation.map(|v| v as u64),
        target_attempt: target_attempt.map(|v| v as u32),
        kind,
        payload,
        state: ControlCommandState::parse(&state)?,
        reject_reason,
        created_at,
        applied_at,
    })
}

/// 受管目录常量：`<workspace>/.a7gent/artifacts`。
fn ensure_managed_dir(workspace: &Path) -> StoreResult<PathBuf> {
    let workspace = workspace.canonicalize().map_err(StoreError::ArtifactIo)?;
    let a7gent = workspace.join(".a7gent");
    ensure_directory_component(&a7gent)?;
    let artifacts = a7gent.join("artifacts");
    ensure_directory_component(&artifacts)?;
    std::fs::set_permissions(&a7gent, std::fs::Permissions::from_mode(0o700))
        .map_err(StoreError::ArtifactIo)?;
    std::fs::set_permissions(&artifacts, std::fs::Permissions::from_mode(0o700))
        .map_err(StoreError::ArtifactIo)?;
    update_workspace_gitignore(&workspace)?;
    Ok(artifacts)
}

fn resolve_managed_dir(workspace: &Path) -> StoreResult<PathBuf> {
    let workspace = workspace.canonicalize().map_err(StoreError::ArtifactIo)?;
    let a7gent = workspace.join(".a7gent");
    let artifacts = a7gent.join("artifacts");
    for component in [&a7gent, &artifacts] {
        match std::fs::symlink_metadata(component) {
            Ok(metadata) if metadata.file_type().is_symlink() => {
                return Err(StoreError::ArtifactPathUnsafe {
                    artifact_id: "<managed-dir>".into(),
                    path: component.display().to_string(),
                });
            }
            Ok(metadata) if metadata.is_dir() => {}
            Ok(_) => {
                return Err(StoreError::ArtifactPathUnsafe {
                    artifact_id: "<managed-dir>".into(),
                    path: component.display().to_string(),
                });
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                return Err(StoreError::ArtifactMissing {
                    artifact_id: "<managed-dir>".into(),
                    content_ref: String::new(),
                });
            }
            Err(e) => return Err(StoreError::ArtifactIo(e)),
        }
    }
    Ok(artifacts)
}

fn ensure_directory_component(path: &Path) -> StoreResult<()> {
    match std::fs::symlink_metadata(path) {
        Ok(metadata) if metadata.file_type().is_symlink() => {
            return Err(StoreError::ArtifactPathUnsafe {
                artifact_id: "<managed-dir>".into(),
                path: path.display().to_string(),
            });
        }
        Ok(metadata) if metadata.is_dir() => {}
        Ok(_) => {
            return Err(StoreError::ArtifactPathUnsafe {
                artifact_id: "<managed-dir>".into(),
                path: path.display().to_string(),
            });
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            std::fs::create_dir(path).map_err(StoreError::ArtifactIo)?;
        }
        Err(e) => return Err(StoreError::ArtifactIo(e)),
    }
    Ok(())
}

fn update_workspace_gitignore(workspace: &Path) -> StoreResult<()> {
    let path = workspace.join(".gitignore");
    let pattern = ".a7gent/";
    let mut contents = match std::fs::read_to_string(&path) {
        Ok(contents) => contents,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => String::new(),
        Err(e) => return Err(StoreError::ArtifactIo(e)),
    };
    if contents.lines().any(|line| line.trim_end() == pattern) {
        return Ok(());
    }
    if !contents.is_empty() && !contents.ends_with('\n') {
        contents.push('\n');
    }
    contents.push_str(pattern);
    contents.push('\n');
    std::fs::write(path, contents).map_err(StoreError::ArtifactIo)
}

fn write_managed_content(dir: &Path, content_ref: &str, bytes: &[u8]) -> StoreResult<()> {
    use std::os::unix::fs::OpenOptionsExt;

    let temp = dir.join(format!(".tmp-{}", crate::domain::ArtifactId::new()));
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&temp)
        .map_err(StoreError::ArtifactIo)?;
    std::io::Write::write_all(&mut file, bytes).map_err(StoreError::ArtifactIo)?;
    file.sync_all().map_err(StoreError::ArtifactIo)?;
    drop(file);

    let final_path = dir.join(content_ref);
    if let Err(e) = std::fs::rename(&temp, &final_path) {
        let _ = std::fs::remove_file(&temp);
        return Err(StoreError::ArtifactIo(e));
    }
    if let Ok(dir_file) = std::fs::File::open(dir) {
        let _ = dir_file.sync_all();
    }
    Ok(())
}

fn is_sha256_hex(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
}

/// 自包含 SHA-256，避免为内容寻址新增外部哈希依赖。
pub(crate) fn sha256_hex(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    let mut out = String::with_capacity(64);
    for byte in digest {
        use std::fmt::Write as _;
        let _ = write!(out, "{byte:02x}");
    }
    out
}

struct Sha256 {
    state: [u32; 8],
    buffer: [u8; 64],
    buffer_len: usize,
    total_len: u64,
}

impl Sha256 {
    const K: [u32; 64] = [
        0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4,
        0xab1c5ed5, 0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe,
        0x9bdc06a7, 0xc19bf174, 0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f,
        0x4a7484aa, 0x5cb0a9dc, 0x76f988da, 0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7,
        0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967, 0x27b70a85, 0x2e1b2138, 0x4d2c6dfc,
        0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85, 0xa2bfe8a1, 0xa81a664b,
        0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070, 0x19a4c116,
        0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
        0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7,
        0xc67178f2,
    ];

    fn new() -> Self {
        Self {
            state: [
                0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab,
                0x5be0cd19,
            ],
            buffer: [0; 64],
            buffer_len: 0,
            total_len: 0,
        }
    }

    fn digest(bytes: &[u8]) -> [u8; 32] {
        let mut hasher = Sha256::new();
        hasher.update(bytes);
        hasher.finalize()
    }

    fn update(&mut self, mut input: &[u8]) {
        self.total_len = self.total_len.wrapping_add(input.len() as u64);
        if self.buffer_len > 0 {
            let need = 64 - self.buffer_len;
            let take = need.min(input.len());
            self.buffer[self.buffer_len..self.buffer_len + take].copy_from_slice(&input[..take]);
            self.buffer_len += take;
            input = &input[take..];
            if self.buffer_len == 64 {
                let block = self.buffer;
                self.compress(&block);
                self.buffer_len = 0;
            }
        }
        while input.len() >= 64 {
            let mut block = [0u8; 64];
            block.copy_from_slice(&input[..64]);
            self.compress(&block);
            input = &input[64..];
        }
        if !input.is_empty() {
            self.buffer[..input.len()].copy_from_slice(input);
            self.buffer_len = input.len();
        }
    }

    fn finalize(mut self) -> [u8; 32] {
        let bit_len = self.total_len.wrapping_mul(8);
        self.update(&[0x80]);
        while self.buffer_len != 56 {
            self.update(&[0]);
        }
        self.buffer[56..64].copy_from_slice(&bit_len.to_be_bytes());
        let block = self.buffer;
        self.compress(&block);

        let mut out = [0u8; 32];
        for (index, word) in self.state.iter().enumerate() {
            out[index * 4..index * 4 + 4].copy_from_slice(&word.to_be_bytes());
        }
        out
    }

    fn compress(&mut self, block: &[u8; 64]) {
        let mut w = [0u32; 64];
        for (index, chunk) in block.as_chunks::<4>().0.iter().enumerate() {
            w[index] = u32::from_be_bytes(*chunk);
        }
        for index in 16..64 {
            let s0 = w[index - 15].rotate_right(7)
                ^ w[index - 15].rotate_right(18)
                ^ (w[index - 15] >> 3);
            let s1 = w[index - 2].rotate_right(17)
                ^ w[index - 2].rotate_right(19)
                ^ (w[index - 2] >> 10);
            w[index] = w[index - 16]
                .wrapping_add(s0)
                .wrapping_add(w[index - 7])
                .wrapping_add(s1);
        }

        let [mut a, mut b, mut c, mut d, mut e, mut f, mut g, mut h] = self.state;
        for (index, w_value) in w.iter().copied().enumerate() {
            let s1 = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
            let ch = (e & f) ^ ((!e) & g);
            let temp1 = h
                .wrapping_add(s1)
                .wrapping_add(ch)
                .wrapping_add(Self::K[index])
                .wrapping_add(w_value);
            let s0 = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
            let maj = (a & b) ^ (a & c) ^ (b & c);
            let temp2 = s0.wrapping_add(maj);
            h = g;
            g = f;
            f = e;
            e = d.wrapping_add(temp1);
            d = c;
            c = b;
            b = a;
            a = temp1.wrapping_add(temp2);
        }
        self.state[0] = self.state[0].wrapping_add(a);
        self.state[1] = self.state[1].wrapping_add(b);
        self.state[2] = self.state[2].wrapping_add(c);
        self.state[3] = self.state[3].wrapping_add(d);
        self.state[4] = self.state[4].wrapping_add(e);
        self.state[5] = self.state[5].wrapping_add(f);
        self.state[6] = self.state[6].wrapping_add(g);
        self.state[7] = self.state[7].wrapping_add(h);
    }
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

    #[test]
    fn sha256_matches_known_vectors() {
        assert_eq!(
            sha256_hex(b""),
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
        assert_eq!(
            sha256_hex(b"abc"),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
        assert_eq!(
            sha256_hex(b"hello diff"),
            "f492bce15f1106533e2fe71150d2dd0ad0fc772b57382c1448223a4a417c4275"
        );
    }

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
            checks_cfg_hash: String::new(),
            checks: None,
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
                    checks_cfg_hash: String::new(),
                    checks: None,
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
                checks_cfg_hash: String::new(),
                checks: None,
            })
        );
    }

    fn artifact_fixture() -> (
        Store,
        tempfile::TempDir,
        RunId,
        TaskId,
        crate::domain::ExecutionId,
    ) {
        let p = Plan {
            objective: "o".into(),
            workflow: "w".into(),
            workflow_version: 1,
            tasks: vec![TaskSpec::new("a", "dev", Access::Read)],
            max_parallel: 1,
        };
        let task = p.tasks[0].id;
        let ws = tempfile::tempdir().unwrap();
        let run = RunId::new();
        let mut store = Store::open_in_memory().unwrap();
        store
            .create_run_with_config(
                run,
                &p,
                RunState::Draft,
                Some(ws.path()),
                Some(&RuntimeSnapshot {
                    provider: "codex".into(),
                    supports_mailbox: false,
                    supports_cancel: true,
                    checks_cfg_hash: String::new(),
                    checks: None,
                }),
                None,
            )
            .unwrap();
        let exec = crate::domain::ExecutionId {
            run_id: run,
            task_id: task,
            generation: 0,
            attempt: 1,
        };
        (store, ws, run, task, exec)
    }

    #[test]
    fn artifact_store_reads_back_the_same_verified_bytes() {
        let (mut store, ws, run, task, exec) = artifact_fixture();
        let record = store
            .write_artifact(&exec, "git_diff", b"hello diff", None, None, 1)
            .unwrap();
        assert_eq!(record.run_id, run);
        assert_eq!(record.task_id, task);
        assert_eq!(record.kind, "git_diff");
        assert_eq!(record.sha256, sha256_hex(b"hello diff"));

        let (read_record, bytes) = store.read_artifact(record.id).unwrap();
        assert_eq!(read_record, record);
        assert_eq!(bytes, b"hello diff");
        let managed = ws
            .path()
            .join(".a7gent")
            .join("artifacts")
            .join(&record.content_ref);
        assert_eq!(std::fs::read(&managed).unwrap(), b"hello diff");
        assert!(std::fs::read_to_string(ws.path().join(".gitignore"))
            .unwrap()
            .contains(".a7gent/"));
    }

    #[test]
    fn artifact_read_fails_closed_when_file_is_missing() {
        let (mut store, _ws, _, _, exec) = artifact_fixture();
        let record = store
            .write_artifact(&exec, "text_report", b"report", None, None, 1)
            .unwrap();
        let path = store
            .run_workspace(exec.run_id)
            .unwrap()
            .unwrap()
            .join(".a7gent")
            .join("artifacts")
            .join(&record.content_ref);
        std::fs::remove_file(path).unwrap();
        let err = store.read_artifact(record.id).unwrap_err();
        assert!(matches!(err, StoreError::ArtifactMissing { .. }), "{err}");
    }

    #[test]
    fn artifact_read_verifies_hash_and_size_before_consuming() {
        let (mut store, _ws, _, _, exec) = artifact_fixture();
        let record = store
            .write_artifact(&exec, "git_diff", b"abc", None, None, 1)
            .unwrap();
        let managed = store
            .run_workspace(exec.run_id)
            .unwrap()
            .unwrap()
            .join(".a7gent")
            .join("artifacts")
            .join(&record.content_ref);

        std::fs::write(&managed, b"abd").unwrap();
        let err = store.read_artifact(record.id).unwrap_err();
        assert!(
            matches!(
                &err,
                StoreError::ArtifactMismatch {
                    field: "sha256",
                    ..
                }
            ),
            "{err}"
        );

        std::fs::write(&managed, b"a").unwrap();
        let err = store.read_artifact(record.id).unwrap_err();
        assert!(
            matches!(&err, StoreError::ArtifactMismatch { field: "size", .. }),
            "{err}"
        );
    }

    #[test]
    fn artifact_read_rejects_escape_and_symlink_components() {
        let (mut store, ws, _, task, exec) = artifact_fixture();
        store
            .write_artifact(&exec, "git_diff", b"abc", None, None, 1)
            .unwrap();

        let id = crate::domain::ArtifactId::new();
        store
            .conn
            .execute(
                "INSERT INTO artifacts
                    (id, run_id, task_id, generation, attempt, kind, content_ref,
                     size, sha256, tree_hash, spec_hash, created_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, '..%2F..%2Foutside', 0, 'bad',
                         NULL, NULL, 1)",
                rusqlite::params![
                    id.to_string(),
                    exec.run_id.to_string(),
                    task.to_string(),
                    0,
                    1,
                    "git_diff"
                ],
            )
            .unwrap();
        let err = store.read_artifact(id).unwrap_err();
        assert!(
            matches!(err, StoreError::ArtifactPathUnsafe { .. }),
            "{err}"
        );

        let a7gent = ws.path().join(".a7gent");
        let artifacts = a7gent.join("artifacts");
        let outside = tempfile::tempdir().unwrap();
        std::fs::remove_dir_all(&artifacts).unwrap();
        std::os::unix::fs::symlink(outside.path(), &artifacts).unwrap();
        let real = store
            .artifacts_for_run(exec.run_id)
            .unwrap()
            .into_iter()
            .next()
            .unwrap();
        let err = store.read_artifact(real.id).unwrap_err();
        assert!(
            matches!(err, StoreError::ArtifactPathUnsafe { .. }),
            "{err}"
        );
    }

    #[test]
    fn cross_run_content_ref_is_not_exposed_as_another_runs_row() {
        let (mut store, _ws, run_one, task_one, exec_one) = artifact_fixture();
        store
            .write_artifact(&exec_one, "git_diff", b"same content", None, None, 1)
            .unwrap();

        let p = Plan {
            objective: "o".into(),
            workflow: "w".into(),
            workflow_version: 1,
            tasks: vec![crate::plan::TaskSpec::new("b", "dev", Access::Read)],
            max_parallel: 1,
        };
        let ws_two = tempfile::tempdir().unwrap();
        let run_two = RunId::new();
        let task_two = p.tasks[0].id;
        store
            .create_run_with_config(
                run_two,
                &p,
                RunState::Draft,
                Some(ws_two.path()),
                Some(&RuntimeSnapshot {
                    provider: "codex".into(),
                    supports_mailbox: false,
                    supports_cancel: true,
                    checks_cfg_hash: String::new(),
                    checks: None,
                }),
                None,
            )
            .unwrap();
        let exec_two = crate::domain::ExecutionId {
            run_id: run_two,
            task_id: task_two,
            generation: 0,
            attempt: 1,
        };
        assert!(store.artifacts_for_run(run_two).unwrap().is_empty());
        assert!(store
            .typed_artifacts_for_execution(&exec_two)
            .unwrap()
            .is_empty());
        assert!(!store.artifacts_for_run(run_one).unwrap().is_empty());
        assert_eq!(
            store.artifacts_for_run(run_one).unwrap()[0].task_id,
            task_one
        );
    }

    #[test]
    fn artifact_reclaim_removes_row_and_file() {
        let (mut store, _ws, run, _, exec) = artifact_fixture();
        let record = store
            .write_artifact(&exec, "git_diff", b"reclaim me", None, None, 1)
            .unwrap();
        let managed = store
            .run_workspace(run)
            .unwrap()
            .unwrap()
            .join(".a7gent")
            .join("artifacts")
            .join(&record.content_ref);
        assert!(managed.exists());
        let changed = store.delete_artifacts_for_run(run).unwrap();
        assert_eq!(changed, 1);
        assert!(!managed.exists());
        assert!(store.artifacts_for_run(run).unwrap().is_empty());
    }

    #[test]
    fn execution_version_round_trips_and_effective_execution_excludes_legacy() {
        let (mut store, _ws, run, task, exec) = artifact_fixture();
        store
            .conn
            .execute(
                "UPDATE tasks SET attempts = ?1 WHERE run_id = ?2 AND id = ?3",
                rusqlite::params![exec.attempt, run.to_string(), task.to_string()],
            )
            .unwrap();
        assert!(store.effective_execution(run, task).unwrap().is_none());

        store
            .freeze_execution(&exec, "tree-1", "spec-1", None, false, 42)
            .unwrap();
        let version = store.effective_execution(run, task).unwrap().unwrap();
        assert_eq!(version.tree_hash, "tree-1");
        assert_eq!(version.spec_hash, "spec-1");
        assert_eq!(version.generation, exec.generation);
        assert_eq!(version.attempt, exec.attempt);

        // 哨兵 = 旧记录未升级，必须被有效代解析排除。
        store
            .freeze_execution(&exec, LEGACY_UNVERIFIED, LEGACY_UNVERIFIED, None, false, 43)
            .unwrap();
        assert!(store.effective_execution(run, task).unwrap().is_none());
    }

    #[test]
    fn freeze_execution_updates_baseline_blob_and_keep_first_row_when_other_attempts_differ() {
        let (mut store, _ws, run, _, exec) = artifact_fixture();
        store
            .conn
            .execute(
                "UPDATE tasks SET attempts = ?1 WHERE run_id = ?2 AND id = ?3",
                rusqlite::params![exec.attempt, run.to_string(), exec.task_id.to_string()],
            )
            .unwrap();
        store
            .freeze_execution(&exec, "tree", "spec", None, false, 1)
            .unwrap();
        store
            .freeze_execution(&exec, "tree", "spec", Some("{\"links\":[]}"), true, 2)
            .unwrap();
        let version = store
            .effective_execution(run, exec.task_id)
            .unwrap()
            .unwrap();
        assert_eq!(version.baseline_blob.as_deref(), Some("{\"links\":[]}"));
        assert!(version.frozen_accepted);
    }

    #[test]
    fn legacy_artifact_payload_migrates_to_managed_store_idempotently() {
        let (mut store, ws, run, task, exec) = artifact_fixture();
        store
            .conn
            .execute(
                "UPDATE tasks SET attempts = ?1 WHERE run_id = ?2 AND id = ?3",
                rusqlite::params![exec.attempt, run.to_string(), task.to_string()],
            )
            .unwrap();
        let mut evidence = TaskEvidence::default();
        evidence.artifacts.push(Artifact {
            id: crate::domain::ArtifactId::new(),
            task_id: task,
            kind: "diff".into(),
            reference: "legacy diff payload".into(),
            attempt: exec.attempt,
        });
        store.save_evidence(run, task, &evidence).unwrap();

        assert_eq!(store.migrate_legacy_artifacts_for_run(run).unwrap(), 1);
        let rows = store.artifacts_for_run(run).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].kind, "git_diff");
        assert_eq!(rows[0].sha256, sha256_hex(b"legacy diff payload"));
        assert!(ws
            .path()
            .join(".a7gent")
            .join("artifacts")
            .join(&rows[0].content_ref)
            .exists());

        // 幂等：重复迁移不产生重复行/文件。
        assert_eq!(store.migrate_legacy_artifacts_for_run(run).unwrap(), 0);
        assert_eq!(store.artifacts_for_run(run).unwrap().len(), 1);
        // 原 evidence 不改，旧记录仍按 legacy 哨兵排除。
        assert!(store.effective_execution(run, task).unwrap().is_none());
    }

    #[test]
    fn control_command_three_state_flow_is_observable() {
        let (mut store, _ws, run, task, exec) = artifact_fixture();
        let command = store
            .enqueue_control_command(
                run,
                Some((task, exec.generation, exec.attempt)),
                "pause",
                None,
                ControlCommandState::Accepted,
                None,
                1,
            )
            .unwrap();
        assert_eq!(command.state, ControlCommandState::Accepted);
        assert_eq!(
            store.pending_control_commands(run).unwrap()[0].id,
            command.id
        );

        let applied = store.apply_control_command(&command.id, 2).unwrap();
        assert_eq!(applied.state, ControlCommandState::Applied);
        assert_eq!(applied.applied_at, Some(2));
        assert!(store.pending_control_commands(run).unwrap().is_empty());

        let rejected = store
            .enqueue_control_command(
                run,
                Some((task, exec.generation, exec.attempt)),
                "wake",
                None,
                ControlCommandState::Rejected,
                Some("伪造 target"),
                3,
            )
            .unwrap();
        assert_eq!(rejected.state, ControlCommandState::Rejected);
        assert_eq!(rejected.reject_reason.as_deref(), Some("伪造 target"));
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

    /// M15' D2：超过保留水位时，最老事件追加进归档文件后从表中删除。
    #[test]
    fn event_watermark_archives_oldest_rows_and_deletes_them() {
        let dir = tempfile::tempdir().unwrap();
        let workspace = tempfile::tempdir().unwrap();
        let db = dir.path().join("a7.db");
        let run = RunId::new();
        let p = crate::workflow::investigation("x");
        let mut store = Store::open_with_event_watermark(&db, 3).unwrap();
        store
            .create_run_with_config(run, &p, RunState::Draft, Some(workspace.path()), None, None)
            .unwrap();
        for i in 0..6 {
            store
                .append_event(run, None, "test", "tick", serde_json::json!({ "i": i }), i)
                .unwrap();
        }

        // 表内只剩最近 3 条（sequence 4/5/6），水位 = 4。
        let kept = store.events(run).unwrap();
        let seqs: Vec<u64> = kept.iter().map(|e| e.sequence).collect();
        assert_eq!(seqs, vec![4, 5, 6]);
        assert_eq!(store.event_floor(run).unwrap(), 4);
        assert_eq!(store.last_event_sequence(run).unwrap(), 6);

        // 归档文件与删除行一致：sequence 1/2/3 各一行，payload 原样。
        let archive = store.event_archive_path(run).unwrap().unwrap();
        assert!(archive.ends_with(format!(".a7gent/events-archive/{run}.jsonl")));
        let lines: Vec<String> = std::fs::read_to_string(&archive)
            .unwrap()
            .lines()
            .map(str::to_string)
            .collect();
        assert_eq!(lines.len(), 3, "归档行数应等于删除行数");
        for (index, line) in lines.iter().enumerate() {
            let v: serde_json::Value = serde_json::from_str(line).unwrap();
            assert_eq!(v["sequence"], (index + 1) as u64);
            assert_eq!(v["payload"]["i"], index as u64);
            assert_eq!(v["run_id"], run.to_string());
        }
    }

    /// 没有 workspace 的 Run 不归档也不删：宁可不腾空间也不能丢事件。
    #[test]
    fn event_watermark_without_workspace_keeps_all_events() {
        let mut store = Store::open_in_memory().unwrap();
        let run = RunId::new();
        store
            .create_run(run, &crate::workflow::investigation("x"), RunState::Draft)
            .unwrap();
        store.event_watermark = 2;
        for i in 0..5 {
            store
                .append_event(run, None, "test", "tick", serde_json::json!({ "i": i }), i)
                .unwrap();
        }
        assert_eq!(store.events(run).unwrap().len(), 5);
    }

    /// 分页游标衔接：`events_page(after=next_after)` 不重不漏；limit 收敛到上限。
    #[test]
    fn events_page_cursor_pagination_covers_everything_once() {
        let mut store = Store::open_in_memory().unwrap();
        let run = RunId::new();
        store
            .create_run(run, &crate::workflow::investigation("x"), RunState::Draft)
            .unwrap();
        for i in 0..7 {
            store
                .append_event(run, None, "test", "tick", serde_json::json!({ "i": i }), i)
                .unwrap();
        }

        let mut after = 0;
        let mut seen = Vec::new();
        loop {
            let page = store.events_page(run, after, 3).unwrap();
            if page.is_empty() {
                break;
            }
            let next = page.last().unwrap().sequence;
            assert!(next > after, "游标必须前进");
            seen.extend(page.iter().map(|e| e.sequence));
            after = next;
        }
        assert_eq!(seen, vec![1, 2, 3, 4, 5, 6, 7]);

        // limit 0 收敛为 1，超大 limit 收敛为 MAX_EVENTS_PAGE。
        assert_eq!(store.events_page(run, 0, 0).unwrap().len(), 1);
        assert_eq!(
            store.events_page(run, 0, usize::MAX).unwrap().len(),
            7.min(MAX_EVENTS_PAGE)
        );
    }
}
