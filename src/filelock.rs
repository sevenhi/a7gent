//! 同目录单写者文件锁（M13' D6）。
//!
//! 只覆盖「会动到工作区的 Run」：计划含 `Access::Write` 任务，或
//! `TaskKind::Script` 任务，或任意非空 `CheckSpec.command`。锁以加锁时刻
//! `canonicalize` 得到的工作区路径为身份，放在用户私有目录，进程退出自动释放。
//!
//! 已知限制（v0.6 才关闭）：symlink 指向与嵌套目录可以绕过这一级 advisory 锁；
//! 本模块只保证两个跑进同一规范化路径的写 Run 互斥。

use crate::domain::Access;
use crate::plan::{Plan, TaskKind};
use std::fs::{File, OpenOptions};
use std::io;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};

#[derive(Debug)]
pub enum WorkspaceLockError {
    Io(io::Error),
    Held(PathBuf),
}

impl std::fmt::Display for WorkspaceLockError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            WorkspaceLockError::Io(e) => write!(f, "{e}"),
            WorkspaceLockError::Held(ws) => {
                write!(f, "同目录已有写 Run 在跑（workspace={}）", ws.display())
            }
        }
    }
}

impl std::error::Error for WorkspaceLockError {}

impl From<io::Error> for WorkspaceLockError {
    fn from(e: io::Error) -> Self {
        WorkspaceLockError::Io(e)
    }
}

pub fn requires_lock(plan: &Plan) -> bool {
    plan.tasks.iter().any(|task| {
        task.access == Access::Write
            || matches!(task.kind, TaskKind::Script { .. })
            || task
                .checks
                .iter()
                .any(|check| !check.command.trim().is_empty())
    })
}

/// 已成功持有的写锁。字段存着 `File` 保持 OS 级锁；进程退出或 `Drop` 自动释放。
#[derive(Debug)]
pub struct WorkspaceLock {
    _file: File,
    workspace: PathBuf,
}

impl WorkspaceLock {
    pub fn workspace(&self) -> &Path {
        &self.workspace
    }

    pub fn acquire(plan: &Plan, workspace: &Path) -> Result<Option<Self>, WorkspaceLockError> {
        Self::acquire_in(plan, workspace, &lock_dir()?)
    }

    pub fn acquire_in(
        plan: &Plan,
        workspace: &Path,
        lock_dir: &Path,
    ) -> Result<Option<Self>, WorkspaceLockError> {
        if !requires_lock(plan) {
            return Ok(None);
        }
        Self::acquire_locked(plan, workspace, lock_dir)
    }

    fn acquire_locked(
        plan: &Plan,
        workspace: &Path,
        lock_dir: &Path,
    ) -> Result<Option<Self>, WorkspaceLockError> {
        let _ = plan;
        let workspace = workspace.canonicalize()?;
        std::fs::create_dir_all(lock_dir)?;
        std::fs::set_permissions(lock_dir, std::fs::Permissions::from_mode(0o700))?;
        let lock_path = lock_dir.join(format!("{:016x}.lock", stable_hash(&workspace)));
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&lock_path)?;
        match file.try_lock() {
            Ok(()) => {}
            Err(std::fs::TryLockError::WouldBlock) => {
                return Err(WorkspaceLockError::Held(workspace));
            }
            Err(std::fs::TryLockError::Error(e)) => return Err(e.into()),
        }
        Ok(Some(Self {
            _file: file,
            workspace,
        }))
    }
}

fn lock_dir() -> io::Result<PathBuf> {
    if let Some(dir) = std::env::var_os("XDG_RUNTIME_DIR") {
        return Ok(PathBuf::from(dir).join("a7gent").join("locks"));
    }
    let home = std::env::var_os("HOME")
        .ok_or_else(|| io::Error::other("无法确定 HOME 或 XDG_RUNTIME_DIR"))?;
    Ok(PathBuf::from(home).join(".local/share/a7gent/locks"))
}

fn stable_hash(path: &Path) -> u64 {
    let mut hash = 0xcbf2_9ce4_8422_2325_u64;
    for byte in path.as_os_str().as_encoded_bytes() {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::plan::{Plan, TaskSpec};

    fn read_plan() -> Plan {
        Plan {
            objective: "o".into(),
            workflow: "w".into(),
            workflow_version: 1,
            tasks: vec![TaskSpec::new("read", "dev", Access::Read)],
            max_parallel: 1,
        }
    }

    fn write_plan() -> Plan {
        Plan {
            objective: "o".into(),
            workflow: "w".into(),
            workflow_version: 1,
            tasks: vec![TaskSpec::new("write", "dev", Access::Write)],
            max_parallel: 1,
        }
    }

    #[test]
    fn read_only_plan_is_not_locked() {
        let dir = tempfile::tempdir().unwrap();
        let lock_dir = tempfile::tempdir().unwrap();
        let lock = WorkspaceLock::acquire_in(&read_plan(), dir.path(), lock_dir.path()).unwrap();
        assert!(lock.is_none());
    }

    #[test]
    fn second_write_run_to_same_directory_is_rejected() {
        let ws = tempfile::tempdir().unwrap();
        let lock_dir = tempfile::tempdir().unwrap();
        let first = WorkspaceLock::acquire_locked(&write_plan(), ws.path(), lock_dir.path())
            .unwrap()
            .expect("first write run should lock");
        let err =
            WorkspaceLock::acquire_locked(&write_plan(), ws.path(), lock_dir.path()).unwrap_err();
        assert!(
            matches!(err, WorkspaceLockError::Held(ref path) if path == first.workspace()),
            "{err}"
        );
    }

    #[test]
    fn different_relative_paths_to_same_directory_are_normalized() {
        let ws = tempfile::tempdir().unwrap();
        let nested = ws.path().join("nested");
        std::fs::create_dir_all(&nested).unwrap();
        let lock_dir = tempfile::tempdir().unwrap();
        let first = WorkspaceLock::acquire_locked(&write_plan(), ws.path(), lock_dir.path())
            .unwrap()
            .expect("first write run should lock");
        let alias = nested.join("..");
        let err =
            WorkspaceLock::acquire_locked(&write_plan(), &alias, lock_dir.path()).unwrap_err();
        assert!(matches!(err, WorkspaceLockError::Held(path) if path == first.workspace()));
    }

    #[test]
    fn script_and_check_nodes_are_mutually_exclusive_locks() {
        let ws = tempfile::tempdir().unwrap();
        let lock_dir = tempfile::tempdir().unwrap();
        let mut script_plan = read_plan();
        script_plan.tasks[0].kind = TaskKind::Script {
            body: "true".into(),
            timeout_secs: 10,
            outputs: Vec::new(),
        };
        let mut check_plan = read_plan();
        check_plan.tasks[0].checks.push(crate::plan::CheckSpec {
            check_id: "c".into(),
            command: "true".into(),
            timeout_secs: 10,
            env_whitelist: None,
        });

        let first = WorkspaceLock::acquire_in(&script_plan, ws.path(), lock_dir.path())
            .unwrap()
            .expect("script plan must lock workspace");
        let err = WorkspaceLock::acquire_in(&check_plan, ws.path(), lock_dir.path()).unwrap_err();
        assert!(
            matches!(err, WorkspaceLockError::Held(ref path) if path == first.workspace()),
            "{err}"
        );
    }
}
