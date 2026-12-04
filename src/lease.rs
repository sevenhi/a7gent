//! 执行租约（M5）。
//!
//! 目的：多个实例（CLI、多个 UI、未来的多设备）不能同时推进同一个 Run。
//!
//! 规则：
//! 1. **获取**用条件 UPDATE 做 CAS：只有 `owner 为空` 或 `已过期` 才能拿到；
//! 2. 拿到时 `generation += 1`，使旧持有者的迟到结果被 M1 的栅栏丢弃；
//! 3. **续租**由独立心跳负责，不是每轮 step 续（长任务会跑过租约期）；
//! 4. **恢复**必须在持有租约之后进行，否则会误杀他人正在跑的任务（G9）。
//!
//! 时钟：用墙钟毫秒。回拨风险由调用方传入的 `now` 单调化处理（见 [`LeaseGuard`]）。

use crate::domain::RunId;
use crate::store::{Store, StoreError, StoreResult};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Lease {
    pub owner: String,
    pub generation: u64,
    pub expires_at_millis: i64,
}

#[derive(Debug)]
pub enum LeaseError {
    Store(StoreError),
    /// 租约被他人持有且未过期。
    Held {
        owner: String,
        expires_at_millis: i64,
    },
    /// Run 不存在。
    NotFound(RunId),
}

impl std::fmt::Display for LeaseError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            LeaseError::Store(e) => write!(f, "{e}"),
            LeaseError::Held {
                owner,
                expires_at_millis,
            } => write!(
                f,
                "运行被其他实例持有（owner={owner}，到期 {}），请稍后重试",
                expires_at_millis
            ),
            LeaseError::NotFound(id) => write!(f, "run {id} 不存在"),
        }
    }
}

impl From<StoreError> for LeaseError {
    fn from(e: StoreError) -> Self {
        LeaseError::Store(e)
    }
}

pub type LeaseResult<T> = Result<T, LeaseError>;

/// 默认租约时长：30 秒。心跳按 1/3 间隔续。
pub const DEFAULT_TTL_MILLIS: i64 = 30_000;

/// 尝试获取租约。
///
/// CAS 语义：只有"无人持有"或"已过期"才能成功；成功后 `generation += 1`。
pub fn acquire(
    store: &mut Store,
    run_id: RunId,
    owner: &str,
    now: i64,
    ttl_millis: i64,
) -> LeaseResult<Lease> {
    let ttl = ttl_millis.max(1_000);
    let expires = now.saturating_add(ttl);

    // 条件 UPDATE：一条语句完成"检查 + 抢占 + 代际递增"，避免读写间隙。
    let changed = store.acquire_lease_cas(run_id, owner, now, expires)?;
    match changed {
        Some(generation) => Ok(Lease {
            owner: owner.to_string(),
            generation,
            expires_at_millis: expires,
        }),
        None => {
            // 没抢到：区分"不存在"与"被持有"。
            match store.lease(run_id)? {
                Some(existing) => Err(LeaseError::Held {
                    owner: existing.owner,
                    expires_at_millis: existing.expires_at_millis,
                }),
                None => Err(LeaseError::NotFound(run_id)),
            }
        }
    }
}

/// 续租：只有当前持有者能续。
pub fn renew(
    store: &mut Store,
    run_id: RunId,
    owner: &str,
    now: i64,
    ttl_millis: i64,
) -> LeaseResult<Lease> {
    let ttl = ttl_millis.max(1_000);
    let expires = now.saturating_add(ttl);
    if store.renew_lease(run_id, owner, expires)? {
        Ok(Lease {
            owner: owner.to_string(),
            generation: store.generation(run_id)?,
            expires_at_millis: expires,
        })
    } else {
        match store.lease(run_id)? {
            Some(existing) => Err(LeaseError::Held {
                owner: existing.owner,
                expires_at_millis: existing.expires_at_millis,
            }),
            None => Err(LeaseError::NotFound(run_id)),
        }
    }
}

/// 释放：条件 UPDATE，只释放自己的。
pub fn release(store: &mut Store, run_id: RunId, owner: &str) -> StoreResult<bool> {
    store.release_lease(run_id, owner)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::{Access, RunState};
    use crate::plan::{Plan, TaskSpec};

    fn setup() -> (Store, RunId) {
        let mut store = Store::open_in_memory().unwrap();
        let plan = Plan {
            objective: "o".into(),
            workflow: "w".into(),
            workflow_version: 1,
            tasks: vec![TaskSpec::new("t", "dev", Access::Read)],
            max_parallel: 1,
        };
        let run = RunId::new();
        store.create_run(run, &plan, RunState::Draft).unwrap();
        (store, run)
    }

    /// 两个实例争抢：只有一个成功。
    #[test]
    fn only_one_owner_wins() {
        let (mut store, run) = setup();
        let a = acquire(&mut store, run, "a", 1_000, 30_000).unwrap();
        assert_eq!(a.owner, "a");
        let err = acquire(&mut store, run, "b", 1_000, 30_000).unwrap_err();
        assert!(matches!(err, LeaseError::Held { .. }), "{err}");
    }

    /// 过期后可被接管，且代际递增。
    #[test]
    fn expired_lease_can_be_taken_over_with_new_generation() {
        let (mut store, run) = setup();
        let a = acquire(&mut store, run, "a", 1_000, 5_000).unwrap();
        // 未过期时抢不到
        assert!(matches!(
            acquire(&mut store, run, "b", 2_000, 5_000),
            Err(LeaseError::Held { .. })
        ));
        // 过期后可以
        let b = acquire(&mut store, run, "b", 10_000, 5_000).unwrap();
        assert_eq!(b.owner, "b");
        assert!(
            b.generation > a.generation,
            "接管必须递增代际，旧结果才会被栅栏拒绝"
        );
    }

    /// 续租：持有者可续，非持有者不能。
    #[test]
    fn only_owner_can_renew() {
        let (mut store, run) = setup();
        acquire(&mut store, run, "a", 1_000, 5_000).unwrap();
        let renewed = renew(&mut store, run, "a", 2_000, 5_000).unwrap();
        assert!(renewed.expires_at_millis > 1_000 + 5_000);
        let err = renew(&mut store, run, "b", 2_000, 5_000).unwrap_err();
        assert!(matches!(err, LeaseError::Held { .. }), "{err}");
    }

    /// 释放：只释放自己的。
    #[test]
    fn only_owner_can_release() {
        let (mut store, run) = setup();
        acquire(&mut store, run, "a", 1_000, 30_000).unwrap();
        assert!(!release(&mut store, run, "b").unwrap(), "他人不能释放");
        assert!(release(&mut store, run, "a").unwrap());
        assert!(store.lease(run).unwrap().is_none());
    }

    /// 心跳续租使长任务期间租约不过期。
    #[test]
    fn heartbeat_keeps_lease_alive() {
        let (mut store, run) = setup();
        let ttl = 6_000;
        acquire(&mut store, run, "a", 0, ttl).unwrap();
        // 模拟心跳：每 ttl/3 续一次，跨过 3 个周期
        for i in 1..=3 {
            let now = i * (ttl / 3);
            renew(&mut store, run, "a", now, ttl).unwrap();
            // 其他实例始终抢不到
            assert!(matches!(
                acquire(&mut store, run, "b", now, ttl),
                Err(LeaseError::Held { .. })
            ));
        }
    }
}
