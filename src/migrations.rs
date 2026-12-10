//! Schema 迁移。
//!
//! 设计要点：
//! - 每个版本一个幂等函数，按序执行，执行过的记进 `schema_meta.version`。
//! - 迁移在**单事务**内完成；失败整体回滚，不留半升级状态。
//! - 新库也走同一条路径（从 0 开始跑全部迁移），避免"新库 DDL"与"迁移"两套逻辑漂移。

use rusqlite::{Connection, OptionalExtension};

use crate::store::{StoreError, StoreResult};

/// 当前代码期望的 schema 版本。
pub const SCHEMA_VERSION: i64 = 10;

pub(crate) fn ensure_schema(conn: &mut Connection) -> StoreResult<i64> {
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS schema_meta (
             id INTEGER PRIMARY KEY CHECK (id = 1),
             version INTEGER NOT NULL
         );",
    )
    .map_err(StoreError::Db)?;

    let found: Option<i64> = conn
        .query_row("SELECT version FROM schema_meta WHERE id = 1", [], |r| {
            r.get(0)
        })
        .optional()
        .map_err(StoreError::Db)?;

    let current = found.unwrap_or(0);
    if current > SCHEMA_VERSION {
        return Err(StoreError::SchemaTooNew {
            found: current,
            supported: SCHEMA_VERSION,
        });
    }
    if current == SCHEMA_VERSION {
        return Ok(current);
    }

    // 逐个版本升级，每个版本一个事务。
    for target in (current + 1)..=SCHEMA_VERSION {
        let tx = conn.transaction().map_err(StoreError::Db)?;
        migrate_to(&tx, target)?;
        tx.execute(
            "INSERT INTO schema_meta (id, version) VALUES (1, ?1)
             ON CONFLICT(id) DO UPDATE SET version = excluded.version",
            rusqlite::params![target],
        )
        .map_err(StoreError::Db)?;
        tx.commit().map_err(StoreError::Db)?;
    }
    Ok(SCHEMA_VERSION)
}

/// 每个版本的迁移体。必须幂等：用 `IF NOT EXISTS` 或先查再加。
fn migrate_to(conn: &rusqlite::Transaction<'_>, version: i64) -> StoreResult<()> {
    match version {
        1 => v1_initial(conn),
        2 => v2_execution_identity(conn),
        3 => v3_lease(conn),
        4 => v4_rework(conn),
        5 => v5_fleet(conn),
        6 => v6_mailbox(conn),
        7 => v7_execution_config(conn),
        8 => v8_artifacts(conn),
        9 => v9_execution_versions(conn),
        10 => v10_control_commands(conn),
        other => Err(StoreError::Corrupt {
            field: "schema_meta.version",
            raw: format!("未知的迁移版本 {other}"),
        }),
    }
}

/// v1：初始表结构。
fn v1_initial(conn: &rusqlite::Transaction<'_>) -> StoreResult<()> {
    conn.execute_batch(
        r#"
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
    )
    .map_err(StoreError::Db)
}

/// v2：执行身份（M1 的栅栏依赖这两列）。
///
/// - `runs.generation`：Run 的代际。接管 / 重做时递增。
/// - `tasks.generation`：任务所属代际，与 Run 的对应值同步。
fn v2_execution_identity(conn: &rusqlite::Transaction<'_>) -> StoreResult<()> {
    // SQLite 的 ADD COLUMN 不支持 IF NOT EXISTS，先查表结构。
    let has_run_gen = column_exists(conn, "runs", "generation")?;
    if !has_run_gen {
        conn.execute(
            "ALTER TABLE runs ADD COLUMN generation INTEGER NOT NULL DEFAULT 0",
            [],
        )
        .map_err(StoreError::Db)?;
    }
    let has_task_gen = column_exists(conn, "tasks", "generation")?;
    if !has_task_gen {
        conn.execute(
            "ALTER TABLE tasks ADD COLUMN generation INTEGER NOT NULL DEFAULT 0",
            [],
        )
        .map_err(StoreError::Db)?;
    }
    Ok(())
}

/// v3：执行租约（M5）。
///
/// 用于多实例互斥：
/// - `lease_owner`：持有者实例 id；NULL 表示无人持有。
/// - `lease_expires_at`：租约到期时间（毫秒）。过期的租约可被接管。
fn v3_lease(conn: &rusqlite::Transaction<'_>) -> StoreResult<()> {
    for (col, ddl) in [
        (
            "lease_owner",
            "ALTER TABLE runs ADD COLUMN lease_owner TEXT",
        ),
        (
            "lease_expires_at",
            "ALTER TABLE runs ADD COLUMN lease_expires_at INTEGER NOT NULL DEFAULT 0",
        ),
    ] {
        if !column_exists(conn, "runs", col)? {
            conn.execute(ddl, []).map_err(StoreError::Db)?;
        }
    }
    Ok(())
}

/// v4：返工计数（M6）。限制同一个上游被打回的次数。
fn v4_rework(conn: &rusqlite::Transaction<'_>) -> StoreResult<()> {
    if !column_exists(conn, "tasks", "rework_count")? {
        conn.execute(
            "ALTER TABLE tasks ADD COLUMN rework_count INTEGER NOT NULL DEFAULT 0",
            [],
        )
        .map_err(StoreError::Db)?;
    }
    Ok(())
}

/// v5：设备资源与 Run 的唯一设备绑定（M11）。
fn v5_fleet(conn: &rusqlite::Transaction<'_>) -> StoreResult<()> {
    conn.execute_batch(
        r#"
        CREATE TABLE IF NOT EXISTS devices (
            id TEXT PRIMARY KEY,
            name TEXT NOT NULL UNIQUE,
            created_at INTEGER NOT NULL,
            last_seen_at INTEGER NOT NULL,
            capabilities_json TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS device_runs (
            device_id TEXT NOT NULL,
            run_id TEXT NOT NULL PRIMARY KEY,
            FOREIGN KEY (device_id) REFERENCES devices(id),
            FOREIGN KEY (run_id) REFERENCES runs(id)
        );
        "#,
    )
    .map_err(StoreError::Db)
}

/// v6：运行中追加指令的持久化信箱（M10）。
fn v6_mailbox(conn: &rusqlite::Transaction<'_>) -> StoreResult<()> {
    conn.execute_batch(
        r#"
        CREATE TABLE IF NOT EXISTS mailbox (
            run_id TEXT NOT NULL,
            task_id TEXT NOT NULL,
            seq INTEGER NOT NULL,
            text TEXT NOT NULL,
            delivered_at INTEGER,
            PRIMARY KEY (run_id, task_id, seq),
            FOREIGN KEY (run_id, task_id) REFERENCES tasks(run_id, id)
        );
        "#,
    )
    .map_err(StoreError::Db)
}

/// v7：持久化执行配置（M13'）。
///
/// 记录「在哪跑、怎么跑、跑到何时」：`workspace` 是规范化绝对路径，
/// `runtime_snapshot` 是 provider + 能力快照，`deadline_millis` 是总截止
/// 墙钟毫秒。旧 Run 三列为 `NULL`，由上层标为「需要补配置」。
fn v7_execution_config(conn: &rusqlite::Transaction<'_>) -> StoreResult<()> {
    for (col, ddl) in [
        ("workspace", "ALTER TABLE runs ADD COLUMN workspace TEXT"),
        (
            "runtime_snapshot",
            "ALTER TABLE runs ADD COLUMN runtime_snapshot TEXT",
        ),
        (
            "deadline_millis",
            "ALTER TABLE runs ADD COLUMN deadline_millis INTEGER",
        ),
    ] {
        if !column_exists(conn, "runs", col)? {
            conn.execute(ddl, []).map_err(StoreError::Db)?;
        }
    }
    Ok(())
}

/// v8：可信交付的受管产物（M14' D1）。
///
/// `content_ref` 是 sha256 十六进制文件名；受管目录固定在
/// `<workspace>/.a7gent/artifacts/`。旧 `tasks.evidence` JSON 中的 artifact
/// payload 迁移与 legacy-unverified 判定放在切片 2（schema 8→9）。
fn v8_artifacts(conn: &rusqlite::Transaction<'_>) -> StoreResult<()> {
    conn.execute_batch(
        r#"
        CREATE TABLE IF NOT EXISTS artifacts (
            id TEXT PRIMARY KEY,
            run_id TEXT NOT NULL,
            task_id TEXT NOT NULL,
            generation INTEGER NOT NULL,
            attempt INTEGER NOT NULL,
            kind TEXT NOT NULL CHECK (kind IN ('text_report', 'git_diff')),
            content_ref TEXT NOT NULL,
            size INTEGER NOT NULL,
            sha256 TEXT NOT NULL,
            tree_hash TEXT,
            spec_hash TEXT,
            created_at INTEGER NOT NULL,
            FOREIGN KEY (run_id, task_id) REFERENCES tasks(run_id, id)
        );

        CREATE INDEX IF NOT EXISTS idx_artifacts_run_task
            ON artifacts(run_id, task_id, generation, attempt);
        "#,
    )
    .map_err(StoreError::Db)
}

/// v9：有效代/基线冻结（M14' D2/D3/D4）。
///
/// 一行代表一次执行的有效代快照。迁移只追加表，不主动升级旧
/// `tasks.evidence`；旧记录以「缺行」为结构性哨兵，由当前有效执行解析
/// 排除为 `legacy-unverified`。
fn v9_execution_versions(conn: &rusqlite::Transaction<'_>) -> StoreResult<()> {
    conn.execute_batch(
        r#"
        CREATE TABLE IF NOT EXISTS execution_versions (
            run_id TEXT NOT NULL,
            task_id TEXT NOT NULL,
            generation INTEGER NOT NULL,
            attempt INTEGER NOT NULL,
            tree_hash TEXT NOT NULL,
            spec_hash TEXT NOT NULL,
            baseline_blob TEXT,
            frozen_accepted INTEGER NOT NULL DEFAULT 0,
            created_at INTEGER NOT NULL,
            PRIMARY KEY (run_id, task_id, generation, attempt),
            FOREIGN KEY (run_id, task_id) REFERENCES tasks(run_id, id)
        );

        CREATE INDEX IF NOT EXISTS idx_execution_versions_run_task
            ON execution_versions(run_id, task_id, generation, attempt);
        "#,
    )
    .map_err(StoreError::Db)
}

/// v10：控制命令三态（M14' D5）。
///
/// pause/wake 入队为 `accepted`，applier=owner 驱动循环应用；cancel 保持即时
/// 并写一条 `applied` 审计行。
fn v10_control_commands(conn: &rusqlite::Transaction<'_>) -> StoreResult<()> {
    conn.execute_batch(
        r#"
        CREATE TABLE IF NOT EXISTS control_commands (
            id TEXT PRIMARY KEY,
            run_id TEXT NOT NULL,
            target_task TEXT,
            target_generation INTEGER,
            target_attempt INTEGER,
            kind TEXT NOT NULL CHECK (kind IN ('pause', 'wake', 'cancel', 'approve', 'accept')),
            payload TEXT,
            state TEXT NOT NULL CHECK (state IN ('accepted', 'applied', 'rejected')),
            reject_reason TEXT,
            created_at INTEGER NOT NULL,
            applied_at INTEGER,
            FOREIGN KEY (run_id) REFERENCES runs(id)
        );

        CREATE INDEX IF NOT EXISTS idx_control_commands_run_state
            ON control_commands(run_id, state, created_at);
        "#,
    )
    .map_err(StoreError::Db)
}

fn column_exists(conn: &rusqlite::Transaction<'_>, table: &str, column: &str) -> StoreResult<bool> {
    let mut stmt = conn
        .prepare(&format!("PRAGMA table_info({table})"))
        .map_err(StoreError::Db)?;
    let names = stmt
        .query_map([], |r| r.get::<_, String>(1))
        .map_err(StoreError::Db)?
        .collect::<rusqlite::Result<Vec<String>>>()
        .map_err(StoreError::Db)?;
    Ok(names.iter().any(|n| n == column))
}

#[cfg(test)]
mod tests {
    use super::*;
    use rusqlite::Connection;

    fn fresh() -> Connection {
        Connection::open_in_memory().unwrap()
    }

    /// 新库从 0 升级到当前版本，所有表与列都在。
    #[test]
    fn fresh_database_reaches_current_version() {
        let mut conn = fresh();
        let v = ensure_schema(&mut conn).unwrap();
        assert_eq!(v, SCHEMA_VERSION);
        for t in [
            "runs",
            "tasks",
            "events",
            "schema_meta",
            "devices",
            "device_runs",
            "mailbox",
            "artifacts",
            "execution_versions",
            "control_commands",
        ] {
            let n: i64 = conn
                .query_row(
                    "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name=?1",
                    [t],
                    |r| r.get(0),
                )
                .unwrap();
            assert_eq!(n, 1, "缺少表 {t}");
        }
        assert!(has_col(&conn, "runs", "generation"));
        assert!(has_col(&conn, "tasks", "generation"));
        assert!(has_col(&conn, "runs", "workspace"));
        assert!(has_col(&conn, "runs", "runtime_snapshot"));
        assert!(has_col(&conn, "runs", "deadline_millis"));
    }

    /// 幂等：重复调用不报错、不改版本。
    #[test]
    fn ensure_schema_is_idempotent() {
        let mut conn = fresh();
        ensure_schema(&mut conn).unwrap();
        ensure_schema(&mut conn).unwrap();
        let v = current_version(&conn);
        assert_eq!(v, SCHEMA_VERSION);
    }

    #[test]
    fn v6_mailbox_migration_is_idempotent() {
        let mut conn = fresh();
        ensure_schema(&mut conn).unwrap();
        let tx = conn.transaction().unwrap();
        v6_mailbox(&tx).unwrap();
        v6_mailbox(&tx).unwrap();
        tx.commit().unwrap();
        let count: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='mailbox'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(count, 1);
    }

    /// v7 幂等：重复执行不报错。
    #[test]
    fn v7_execution_config_migration_is_idempotent() {
        let mut conn = fresh();
        ensure_schema(&mut conn).unwrap();
        let tx = conn.transaction().unwrap();
        v7_execution_config(&tx).unwrap();
        v7_execution_config(&tx).unwrap();
        tx.commit().unwrap();
        assert!(has_col(&conn, "runs", "workspace"));
        assert!(has_col(&conn, "runs", "runtime_snapshot"));
        assert!(has_col(&conn, "runs", "deadline_millis"));
    }

    #[test]
    fn v8_artifacts_migration_is_idempotent() {
        let mut conn = fresh();
        ensure_schema(&mut conn).unwrap();
        let tx = conn.transaction().unwrap();
        v8_artifacts(&tx).unwrap();
        v8_artifacts(&tx).unwrap();
        tx.commit().unwrap();
        assert!(has_col(&conn, "artifacts", "tree_hash"));
        assert!(has_col(&conn, "artifacts", "spec_hash"));
    }

    #[test]
    fn v9_execution_versions_migration_is_idempotent() {
        let mut conn = fresh();
        ensure_schema(&mut conn).unwrap();
        let tx = conn.transaction().unwrap();
        v9_execution_versions(&tx).unwrap();
        v9_execution_versions(&tx).unwrap();
        tx.commit().unwrap();
        assert!(has_col(&conn, "execution_versions", "baseline_blob"));
        assert!(has_col(&conn, "execution_versions", "frozen_accepted"));
    }

    #[test]
    fn v10_control_commands_migration_is_idempotent() {
        let mut conn = fresh();
        ensure_schema(&mut conn).unwrap();
        let tx = conn.transaction().unwrap();
        v10_control_commands(&tx).unwrap();
        v10_control_commands(&tx).unwrap();
        tx.commit().unwrap();
        assert!(has_col(&conn, "control_commands", "reject_reason"));
        assert!(has_col(&conn, "control_commands", "applied_at"));
    }

    /// 从 v1 升级到 v2：老数据完好，新列已补且默认 0。
    #[test]
    fn upgrade_from_v1_preserves_data() {
        let mut conn = fresh();
        // 手动造一个 v1 库
        conn.execute_batch(
            "CREATE TABLE schema_meta (id INTEGER PRIMARY KEY CHECK (id = 1), version INTEGER NOT NULL);",
        )
        .unwrap();
        let tx = conn.transaction().unwrap();
        v1_initial(&tx).unwrap();
        tx.execute("INSERT INTO schema_meta (id, version) VALUES (1, 1)", [])
            .unwrap();
        tx.execute(
            "INSERT INTO runs (id, objective, workflow, workflow_version, max_parallel, state)
             VALUES ('run-x', 'obj', 'wf', 1, 2, '\"draft\"')",
            [],
        )
        .unwrap();
        tx.execute(
            "INSERT INTO tasks (run_id, id, spec, state, attempts, evidence)
             VALUES ('run-x', 'task-y', '{}', '\"pending\"', 0, '{}')",
            [],
        )
        .unwrap();
        tx.commit().unwrap();

        let v = ensure_schema(&mut conn).unwrap();
        assert_eq!(v, SCHEMA_VERSION);

        // 老数据还在
        let obj: String = conn
            .query_row("SELECT objective FROM runs WHERE id='run-x'", [], |r| {
                r.get(0)
            })
            .unwrap();
        assert_eq!(obj, "obj");
        let cnt: i64 = conn
            .query_row("SELECT COUNT(*) FROM tasks WHERE run_id='run-x'", [], |r| {
                r.get(0)
            })
            .unwrap();
        assert_eq!(cnt, 1);

        // 新列默认 0
        let gen: i64 = conn
            .query_row("SELECT generation FROM runs WHERE id='run-x'", [], |r| {
                r.get(0)
            })
            .unwrap();
        assert_eq!(gen, 0);
        let tgen: i64 = conn
            .query_row(
                "SELECT generation FROM tasks WHERE run_id='run-x'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(tgen, 0);
    }

    /// 未来版本被拒绝。
    #[test]
    fn future_version_is_rejected() {
        let mut conn = fresh();
        ensure_schema(&mut conn).unwrap();
        conn.execute(
            "UPDATE schema_meta SET version = ?1",
            rusqlite::params![SCHEMA_VERSION + 3],
        )
        .unwrap();
        let err = ensure_schema(&mut conn).expect_err("应拒绝");
        assert!(matches!(err, StoreError::SchemaTooNew { .. }), "{err}");
    }

    fn has_col(conn: &Connection, table: &str, column: &str) -> bool {
        let mut stmt = conn
            .prepare(&format!("PRAGMA table_info({table})"))
            .unwrap();
        let names: Vec<String> = stmt
            .query_map([], |r| r.get::<_, String>(1))
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap();
        names.iter().any(|n| n == column)
    }

    fn current_version(conn: &Connection) -> i64 {
        conn.query_row("SELECT version FROM schema_meta WHERE id = 1", [], |r| {
            r.get(0)
        })
        .unwrap()
    }
}
