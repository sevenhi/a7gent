//! RunSupervisor：续跑恢复与租约生命周期的唯一入口。
//!
//! 固定顺序（D4）：`Engine::new → acquire_lease → recover_for_resume → 驱动
//! → Drop 释放`。自持 `Store` 与 `owner + generation`，避免构造自引用结构；
//! 驱动时才以 `&mut self.store` 构造短生命周期 `Engine`。

use crate::domain::RunId;
use crate::engine::{Engine, EngineError};
use crate::lease::{Lease, LeaseError, DEFAULT_TTL_MILLIS};
use crate::plan::Plan;
use crate::store::{RuntimeSnapshot, Store, StoreError};
use std::path::PathBuf;

#[derive(Debug)]
pub struct ResumeConfig {
    pub workspace: PathBuf,
    pub runtime_snapshot: RuntimeSnapshot,
    pub deadline_millis: Option<i64>,
}

#[derive(Debug)]
pub enum SupervisorError {
    Store(StoreError),
    Lease(LeaseError),
    Engine(EngineError),
    NeedsConfig(&'static str),
    Checks(String),
}

impl std::fmt::Display for SupervisorError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            SupervisorError::Store(e) => write!(f, "{e}"),
            SupervisorError::Lease(e) => write!(f, "{e}"),
            SupervisorError::Engine(e) => write!(f, "{e}"),
            SupervisorError::Checks(e) => write!(f, "检查配置: {e}"),
            SupervisorError::NeedsConfig(field) => {
                write!(f, "Run 缺少执行配置字段 {field}，禁止续跑")
            }
        }
    }
}

impl std::error::Error for SupervisorError {}

impl From<StoreError> for SupervisorError {
    fn from(e: StoreError) -> Self {
        SupervisorError::Store(e)
    }
}

impl From<LeaseError> for SupervisorError {
    fn from(e: LeaseError) -> Self {
        SupervisorError::Lease(e)
    }
}

impl From<EngineError> for SupervisorError {
    fn from(e: EngineError) -> Self {
        SupervisorError::Engine(e)
    }
}

pub struct RunSupervisor {
    store: Store,
    run_id: RunId,
    owner: String,
    lease: Option<Lease>,
}

impl RunSupervisor {
    pub fn new(store: Store, run_id: RunId, owner: impl Into<String>) -> Self {
        Self {
            store,
            run_id,
            owner: owner.into(),
            lease: None,
        }
    }

    pub fn run_id(&self) -> RunId {
        self.run_id
    }

    pub fn store(&self) -> &Store {
        &self.store
    }

    /// 常驻 owner 的驱动循环需要把 Store 借给 `control::apply_pending`。
    pub fn store_mut(&mut self) -> &mut Store {
        &mut self.store
    }

    pub fn lease_info(&self) -> Option<&Lease> {
        self.lease.as_ref()
    }

    /// 读回执行配置；旧 Run 缺 workspace/runtime 一律拒绝，不猜 cwd。
    pub fn load_config(&mut self) -> Result<ResumeConfig, SupervisorError> {
        // 旧库升级时把遗留 artifact payload 迁入受管存储（D11）；幂等。
        self.store
            .migrate_legacy_artifacts_for_run(self.run_id)
            .map_err(SupervisorError::Store)?;
        let workspace = self
            .store
            .run_workspace(self.run_id)?
            .ok_or(SupervisorError::NeedsConfig("workspace"))?;
        let runtime_snapshot = self
            .store
            .run_runtime_snapshot(self.run_id)?
            .ok_or(SupervisorError::NeedsConfig("runtime_snapshot"))?;
        // D9：下次 run/resume/worker 启动时，若 checks.cfg 与批准时 hash 不一致，
        // 强制重新确认；执行期不再从工作区重读。
        if !runtime_snapshot.checks_cfg_hash.is_empty() {
            let current = crate::checks::load(&workspace).map_err(SupervisorError::Checks)?;
            match current {
                Some(config) if config.hash() == runtime_snapshot.checks_cfg_hash => {}
                _ => {
                    return Err(SupervisorError::Checks(
                        "checks.cfg 与批准时不一致，需重新确认后批准".to_string(),
                    ))
                }
            }
        }
        let deadline_millis = self.store.run_deadline(self.run_id)?;
        Ok(ResumeConfig {
            workspace,
            runtime_snapshot,
            deadline_millis,
        })
    }

    /// 读回本 Run 的任务图（续跑需要重建同一 executor、打印状态）。
    pub fn load_plan(&self) -> Result<Plan, SupervisorError> {
        self.store
            .load_plan(self.run_id)?
            .ok_or(SupervisorError::NeedsConfig("plan"))
    }

    pub fn acquire(&mut self, ttl_millis: i64) -> Result<Lease, SupervisorError> {
        self.acquire_at(crate::engine::now_millis(), ttl_millis)
    }

    fn acquire_at(&mut self, now: i64, ttl_millis: i64) -> Result<Lease, SupervisorError> {
        let lease =
            crate::lease::acquire(&mut self.store, self.run_id, &self.owner, now, ttl_millis)?;
        self.lease = Some(lease.clone());
        Ok(lease)
    }

    /// 内联续租（D10）：驱动循环每波首尾调用；失败即 fail-closed。
    ///
    /// 用 `renew_owned`：返工重置会原地把 Run 的 generation +1 做结果栅栏，
    /// 自己触发的返工不能把自己 fence 出局；他人接管仍按 Held 拒绝。
    pub fn renew(&mut self, ttl_millis: i64) -> Result<(), SupervisorError> {
        self.renew_at(crate::engine::now_millis(), ttl_millis)
    }

    fn renew_at(&mut self, now: i64, ttl_millis: i64) -> Result<(), SupervisorError> {
        let Some(lease) = self.lease.clone() else {
            return Ok(());
        };
        let renewed =
            crate::lease::renew_owned(&mut self.store, self.run_id, &lease, now, ttl_millis)?;
        self.lease = Some(renewed);
        Ok(())
    }

    /// 把引擎驱动期间刷新过的租约同步回本缓存。
    ///
    /// 引擎在 drive 循环里续租、返工刷新时只更新它自己的缓存副本；不同步
    /// 回来的话，本缓存的 generation 与到期时间都是旧的：drive 时长超过
    /// 一个 TTL 后再发生返工，下一次 [`Self::renew`] 的采纳条件（缓存未
    /// 过期）不成立，会被自己 fence 出局。
    pub fn sync_lease(&mut self, lease: Lease) {
        if lease.owner == self.owner {
            self.lease = Some(lease);
        }
    }

    /// 先取租约再恢复：恢复过程中 Engine 接住已持有的 lease，不 reset 为 None。
    pub fn recover_for_resume(&mut self, now: i64) -> Result<(), SupervisorError> {
        let mut engine = self.engine()?;
        engine.recover_for_resume(now)?;
        Ok(())
    }

    pub fn engine(&mut self) -> Result<Engine<'_>, SupervisorError> {
        let mut engine = Engine::new(&mut self.store, self.run_id)?;
        if let Some(lease) = self.lease.clone() {
            engine.attach_lease(lease);
        }
        Ok(engine)
    }

    pub fn release_lease(&mut self) {
        if let Some(lease) = self.lease.take() {
            let _ =
                crate::lease::release(&mut self.store, self.run_id, &lease.owner, lease.generation);
        }
    }
}

impl Drop for RunSupervisor {
    fn drop(&mut self) {
        self.release_lease();
    }
}

/// D10：租约 TTL = `max(默认TTL, 每任务 timeout 上限) + 续租余量`。
///
/// 串行后端在执行长任务时无法内联续租，余量保证任务恰在 timeout/TTL 边界完成
/// 时不会被 D9 提交侧误拒。
pub fn lease_ttl_for_plan(plan: &Plan) -> i64 {
    let max_task_timeout_ms = plan
        .tasks
        .iter()
        .map(|task| task.timeout_secs.saturating_mul(1_000) as i64)
        .max()
        .unwrap_or(0);
    DEFAULT_TTL_MILLIS
        .max(max_task_timeout_ms)
        .saturating_add(DEFAULT_TTL_MILLIS)
}

/// provider 不匹配时按 AD-12 拒绝续跑，而不是用另一 runtime 继续。
pub fn ensure_provider_matches(
    config: &ResumeConfig,
    requested_provider: &str,
) -> Result<(), SupervisorError> {
    if config.runtime_snapshot.provider != requested_provider {
        return Err(SupervisorError::NeedsConfig("runtime_snapshot.provider"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::{Access, RunState, TaskState};
    use crate::plan::TaskSpec;
    use crate::store::Store;

    fn plan(max_timeout: u64) -> Plan {
        let mut task = TaskSpec::new("a", "dev", Access::Read);
        task.timeout_secs = max_timeout;
        Plan {
            objective: "o".into(),
            workflow: "w".into(),
            workflow_version: 1,
            tasks: vec![task],
            max_parallel: 1,
        }
    }

    #[test]
    fn lease_ttl_exceeds_max_task_timeout_by_margin() {
        let very_long = plan(10 * 60);
        assert!(lease_ttl_for_plan(&very_long) > 10 * 60 * 1_000);
        let short = plan(1);
        assert!(lease_ttl_for_plan(&short) >= DEFAULT_TTL_MILLIS * 2);
    }

    /// 引擎 drive 期间续租过的租约必须同步回 supervisor（`sync_lease`）：
    /// drive 时长超过一个 TTL 后再发生返工，同步过的缓存仍能采纳当前代，
    /// 陈旧缓存会被自己 fence 出局（E5 复审发现的残余缺陷）。
    #[test]
    fn synced_engine_lease_survives_rework_beyond_original_ttl() {
        let mut store = Store::open_in_memory().unwrap();
        let p = plan(30);
        let run = RunId::new();
        store.create_run(run, &p, RunState::Draft).unwrap();
        let task = p.tasks[0].id;
        let mut supervisor = RunSupervisor::new(store, run, "cli-1".to_string());
        // 1_000 获取，TTL 5_000：supervisor 缓存到期时间 6_000。
        supervisor.acquire_at(1_000, 5_000).unwrap();
        // 模拟 drive：引擎用自己的时钟续租，到期时间推进到真实 now + 60s。
        let engine_lease = {
            let mut engine = supervisor.engine().unwrap();
            assert!(engine.renew_lease(60_000).unwrap());
            engine.lease_info().cloned().unwrap()
        };
        supervisor.sync_lease(engine_lease);
        // 返工原地把 generation +1（结果栅栏）。
        {
            let s = supervisor.store_mut();
            s.transition_task_atomic_stub(run, task, TaskState::Running)
                .unwrap();
            s.rework_cascade(run, task, &[task], &[], "复验失败", 2_000)
                .unwrap();
        }
        // now=10_000：原始 TTL 窗口（6_000）已过，但同步过的缓存未过期
        // （真实 now + 60s），应采纳当前代续租，而不是被自己 fence 出局。
        supervisor.renew_at(10_000, 5_000).unwrap();
        assert_eq!(
            supervisor.lease_info().unwrap().generation,
            supervisor.store().generation(run).unwrap()
        );
    }

    #[test]
    fn recover_keeps_lease_and_does_not_fail_whole_run() {
        let mut store = Store::open_in_memory().unwrap();
        let p = plan(30);
        let run = RunId::new();
        store
            .create_run_with_config(
                run,
                &p,
                RunState::Draft,
                Some(std::path::Path::new("/tmp/ws")),
                Some(&RuntimeSnapshot {
                    provider: "demo".into(),
                    supports_mailbox: false,
                    supports_cancel: false,
                    checks_cfg_hash: String::new(),
                    checks: None,
                }),
                None,
            )
            .unwrap();
        let task = p.tasks[0].id;
        store
            .transition_task_atomic_stub(run, task, TaskState::Running)
            .unwrap();

        let mut supervisor =
            RunSupervisor::new(Store::open_in_memory().unwrap(), run, "worker".to_string());
        // Use the seeded store, not the fresh in-memory one above.
        supervisor.store = store;
        supervisor.acquire(lease_ttl_for_plan(&p)).unwrap();
        let lease = supervisor.lease_info().cloned().unwrap();
        supervisor.recover_for_resume(1_000).unwrap();

        assert_eq!(supervisor.lease_info().cloned(), Some(lease.clone()));
        assert_eq!(
            supervisor.store().task_state(run, task).unwrap(),
            Some(TaskState::Failed)
        );
        assert_ne!(
            supervisor.store().run_state(run).unwrap(),
            Some(RunState::Failed)
        );
        supervisor.release_lease();
        assert!(supervisor.lease_info().is_none());
    }

    #[test]
    fn acquire_rejects_lease_held_by_someone_else() {
        let mut store = Store::open_in_memory().unwrap();
        let p = plan(30);
        let run = RunId::new();
        store
            .create_run_with_config(
                run,
                &p,
                RunState::Draft,
                Some(std::path::Path::new("/tmp/ws")),
                Some(&RuntimeSnapshot {
                    provider: "demo".into(),
                    supports_mailbox: false,
                    supports_cancel: false,
                    checks_cfg_hash: String::new(),
                    checks: None,
                }),
                None,
            )
            .unwrap();
        crate::lease::acquire(
            &mut store,
            run,
            "other-worker",
            crate::engine::now_millis(),
            30_000,
        )
        .unwrap();
        let mut supervisor = RunSupervisor::new(store, run, "worker".to_string());
        let err = supervisor.acquire(lease_ttl_for_plan(&p)).unwrap_err();
        assert!(matches!(
            err,
            SupervisorError::Lease(crate::lease::LeaseError::Held { .. })
        ));
    }

    #[test]
    fn provider_mismatch_is_needs_config() {
        let config = ResumeConfig {
            workspace: PathBuf::from("/tmp/ws"),
            runtime_snapshot: RuntimeSnapshot {
                provider: "codex".into(),
                supports_mailbox: false,
                supports_cancel: true,
                checks_cfg_hash: String::new(),
                checks: None,
            },
            deadline_millis: None,
        };
        let err = ensure_provider_matches(&config, "claude").unwrap_err();
        assert!(matches!(
            err,
            SupervisorError::NeedsConfig("runtime_snapshot.provider")
        ));
    }

    /// 批准后修改 checks.cfg 导致 hash 不一致 → load_config 返回 Checks 错误（D9）。
    #[test]
    fn modified_checks_config_rejects_resume_or_worker_start() {
        let mut store = Store::open_in_memory().unwrap();
        let run = RunId::new();
        let ws = tempfile::tempdir().unwrap();
        // 写入 checks.cfg 并计算 hash
        std::fs::write(ws.path().join("checks.cfg"), r#"{"test":"npm test"}"#).unwrap();
        let original_hash = crate::checks::load(ws.path()).unwrap().unwrap().hash();
        store
            .create_run_with_config(
                run,
                &plan(30),
                RunState::Draft,
                Some(ws.path()),
                Some(&RuntimeSnapshot {
                    provider: "demo".into(),
                    supports_mailbox: false,
                    supports_cancel: false,
                    checks_cfg_hash: original_hash.clone(),
                    checks: crate::checks::load(ws.path()).unwrap(),
                }),
                None,
            )
            .unwrap();
        // 修改 checks.cfg 使 hash 不匹配
        std::fs::write(ws.path().join("checks.cfg"), r#"{"test":"yarn test"}"#).unwrap();
        let mut supervisor = RunSupervisor::new(store, run, "worker".to_string());
        let err = supervisor.load_config().unwrap_err();
        assert!(
            matches!(&err, SupervisorError::Checks(m) if m.contains("不一致")),
            "应返回 Checks 错误，实际是 {err}"
        );
    }
}
