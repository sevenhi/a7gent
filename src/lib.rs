//! a7gent —— 流程驱动的多 Agent 工作台核心。
//!
//! v0.1 只实现不依赖真实 Agent 的部分：领域模型、计划校验、调度、
//! 门禁求值与持久化。执行器是可替换边界，后续里程碑接入 ACP/CLI。

pub mod checks;
pub mod context;
pub mod control;
pub mod domain;
pub mod engine;
pub mod executor;
pub mod filelock;
pub mod fleet;
pub mod gate;
pub mod lease;
pub mod migrations;
pub mod plan;
pub mod provision;
pub mod risk;
pub mod runner;
pub mod runtime;
pub mod scheduler;
pub mod server;
pub mod store;
pub mod supervisor;
pub mod workflow;
