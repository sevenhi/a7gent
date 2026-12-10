//! 多设备基础（M11）：本轮只建立本地可验证的设备资源模型。
//!
//! 设备拥有进程、文件和终端；中心端拥有 Run、Task 和 Gate。本模块负责设备
//! 注册、能力声明，以及 Run 到设备的唯一绑定。执行租约的 owner 必须等于目标
//! 设备 id（`device.name` 仅用于显示，不参与 lease owner 匹配），才能在已有
//! 租约时绑定，防止不同设备同时推进同一个 Run。
//!
//! 本轮不做真实网络配对、远程执行或心跳线程；`touch_device` 仅提供供后续
//! 心跳使用的显式更新时间操作。

use crate::domain::RunId;
use crate::store::{Store, StoreResult};
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeviceCapabilities {
    pub can_run_agents: bool,
    pub max_concurrency: u32,
    pub providers: Vec<String>,
}

impl Default for DeviceCapabilities {
    fn default() -> Self {
        Self {
            can_run_agents: true,
            max_concurrency: 1,
            providers: Vec::new(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Device {
    pub id: String,
    pub name: String,
    pub created_at: i64,
    pub last_seen_at: i64,
    pub capabilities: DeviceCapabilities,
}

/// 常驻 owner 的稳定设备身份（D6）。持久化在用户私有目录，跨重启复用。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeviceIdentity {
    pub id: String,
    pub name: String,
    pub created_at: i64,
}

pub fn register_device(store: &mut Store, name: impl AsRef<str>) -> StoreResult<Device> {
    if let Some(existing) = store.device_by_name(name.as_ref())? {
        return Ok(existing);
    }
    let now = now_millis();
    let device = Device {
        id: uuid::Uuid::new_v4().to_string(),
        name: name.as_ref().to_string(),
        created_at: now,
        last_seen_at: now,
        capabilities: DeviceCapabilities::default(),
    };
    store.insert_device(&device)?;
    Ok(store
        .device_by_name(name.as_ref())?
        .expect("registered device must be readable"))
}

/// 常驻 owner 注册：以稳定 device id 为键，name 仅显示。幂等。
pub fn register_device_by_id(store: &mut Store, identity: &DeviceIdentity) -> StoreResult<Device> {
    if let Some(existing) = store.device(&identity.id)? {
        let _ = store.touch_device(&identity.id, now_millis());
        return Ok(existing);
    }
    let device = Device {
        id: identity.id.clone(),
        name: identity.name.clone(),
        created_at: identity.created_at,
        last_seen_at: now_millis(),
        capabilities: DeviceCapabilities::default(),
    };
    store.upsert_device(&device)?;
    Ok(store
        .device(&identity.id)?
        .expect("registered device must be readable"))
}

/// 设备身份文件目录：`$XDG_DATA_HOME/a7gent`，否则 `~/.local/share/a7gent`。
pub fn device_data_dir() -> std::io::Result<PathBuf> {
    if let Some(dir) = std::env::var_os("XDG_DATA_HOME") {
        return Ok(PathBuf::from(dir).join("a7gent"));
    }
    let home = std::env::var_os("HOME")
        .ok_or_else(|| std::io::Error::other("无法确定 HOME 或 XDG_DATA_HOME"))?;
    Ok(PathBuf::from(home).join(".local/share/a7gent"))
}

/// 读回或首次生成稳定 device id + 创建时间；`name` 只在首次创建时生效。
pub fn load_or_create_device_identity(name: &str) -> std::io::Result<DeviceIdentity> {
    load_or_create_identity_in(&device_data_dir()?, name)
}

fn load_or_create_identity_in(dir: &Path, name: &str) -> std::io::Result<DeviceIdentity> {
    std::fs::create_dir_all(dir)?;
    let path = dir.join("device.json");
    if let Ok(text) = std::fs::read_to_string(&path) {
        if let Ok(existing) = serde_json::from_str::<DeviceIdentity>(&text) {
            return Ok(existing);
        }
    }
    let identity = DeviceIdentity {
        id: uuid::Uuid::new_v4().to_string(),
        name: name.to_string(),
        created_at: now_millis(),
    };
    std::fs::write(
        &path,
        serde_json::to_string_pretty(&identity).map_err(std::io::Error::other)?,
    )?;
    Ok(identity)
}

pub fn list_devices(store: &Store) -> StoreResult<Vec<Device>> {
    store.devices()
}

pub fn touch_device(store: &Store, id: &str, now: i64) -> StoreResult<Device> {
    if !store.touch_device(id, now)? {
        return Err(crate::store::StoreError::NotFound {
            entity: "device",
            id: id.to_string(),
        });
    }
    Ok(store.device(id)?.expect("updated device must be readable"))
}

pub fn bind_run_to_device(
    store: &mut Store,
    run_id: RunId,
    device_id: &str,
) -> StoreResult<Device> {
    store.bind_device_run(run_id, device_id)
}

pub fn device_of_run(store: &Store, run_id: RunId) -> StoreResult<Option<Device>> {
    store.device_of_run(run_id)
}

fn now_millis() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::RunState;
    use crate::store::StoreError;
    use crate::workflow;

    fn run(store: &mut Store) -> RunId {
        let run = RunId::new();
        store
            .create_run(run, &workflow::investigation("fleet"), RunState::Draft)
            .unwrap();
        run
    }

    #[test]
    fn same_name_registration_is_idempotent() {
        let mut store = Store::open_in_memory().unwrap();
        let first = register_device(&mut store, "worker-a").unwrap();
        let second = register_device(&mut store, "worker-a").unwrap();
        assert_eq!(first, second);
        assert_eq!(list_devices(&store).unwrap().len(), 1);
    }

    #[test]
    fn capabilities_json_roundtrip_preserves_all_fields() {
        let mut store = Store::open_in_memory().unwrap();
        let device = register_device(&mut store, "worker-a").unwrap();
        let capabilities = DeviceCapabilities {
            can_run_agents: false,
            max_concurrency: 7,
            providers: vec!["codex".into(), "claude".into()],
        };
        assert!(store
            .set_device_capabilities(&device.id, &capabilities)
            .unwrap());
        assert_eq!(
            store.device(&device.id).unwrap().unwrap().capabilities,
            capabilities
        );
        let encoded = serde_json::to_string(&capabilities).unwrap();
        assert_eq!(
            serde_json::from_str::<DeviceCapabilities>(&encoded).unwrap(),
            capabilities
        );
    }

    #[test]
    fn run_cannot_bind_to_two_devices() {
        let mut store = Store::open_in_memory().unwrap();
        let first = register_device(&mut store, "worker-a").unwrap();
        let second = register_device(&mut store, "worker-b").unwrap();
        let run = run(&mut store);
        bind_run_to_device(&mut store, run, &first.id).unwrap();
        let error = bind_run_to_device(&mut store, run, &second.id).unwrap_err();
        assert!(matches!(error, StoreError::DeviceBindingConflict { .. }));
        assert_eq!(device_of_run(&store, run).unwrap().unwrap().id, first.id);
    }

    #[test]
    fn binding_missing_device_fails() {
        let mut store = Store::open_in_memory().unwrap();
        let run = run(&mut store);
        let error = bind_run_to_device(&mut store, run, "missing").unwrap_err();
        assert!(matches!(
            error,
            StoreError::NotFound {
                entity: "device",
                ..
            }
        ));
        assert!(device_of_run(&store, run).unwrap().is_none());
    }

    #[test]
    fn lease_owned_by_another_device_rejects_binding() {
        let mut store = Store::open_in_memory().unwrap();
        let first = register_device(&mut store, "worker-a").unwrap();
        let second = register_device(&mut store, "worker-b").unwrap();
        let run = run(&mut store);
        store.acquire_lease_cas(run, &first.id, 1, 1_000).unwrap();
        let error = bind_run_to_device(&mut store, run, &second.id).unwrap_err();
        assert!(matches!(error, StoreError::DeviceLeaseConflict { .. }));
        bind_run_to_device(&mut store, run, &first.id).unwrap();
    }

    #[test]
    fn lease_owned_by_device_name_rejects_binding() {
        let mut store = Store::open_in_memory().unwrap();
        let device = register_device(&mut store, "worker-a").unwrap();
        let run = run(&mut store);
        store
            .acquire_lease_cas(run, &device.name, 1, 1_000)
            .unwrap();
        // D6：name 降为显示名，不再参与 lease owner 匹配。
        let error = bind_run_to_device(&mut store, run, &device.id).unwrap_err();
        assert!(
            matches!(error, StoreError::DeviceLeaseConflict { .. }),
            "{error}"
        );
    }

    #[test]
    fn device_identity_is_stable_across_restarts() {
        let dir = tempfile::tempdir().unwrap();
        let first = load_or_create_identity_in(dir.path(), "worker").unwrap();
        let second = load_or_create_identity_in(dir.path(), "renamed").unwrap();
        assert_eq!(first, second, "同一 device.json 必须复用同一 device id");
        assert!(!first.id.is_empty());
    }

    #[test]
    fn register_device_by_id_is_idempotent() {
        let mut store = Store::open_in_memory().unwrap();
        let identity = DeviceIdentity {
            id: "stable-device".into(),
            name: "worker".into(),
            created_at: 1,
        };
        let first = register_device_by_id(&mut store, &identity).unwrap();
        let second = register_device_by_id(&mut store, &identity).unwrap();
        assert_eq!(first.id, second.id);
        assert_eq!(list_devices(&store).unwrap().len(), 1);
    }
}
