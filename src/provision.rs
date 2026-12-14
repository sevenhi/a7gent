//! Run 创建：CLI 与 Web 共用同一条路径。
//!
//! 模板 → 计划（含 `checks.cfg`）→ 校验 → 落库并冻结执行配置与总 deadline。
//! `a7gent run ...` 与页面「新建运行」都从这里走，避免两份实现各写一套规则。

use crate::checks::ChecksConfig;
use crate::domain::{RunId, RunState};
use crate::plan::Plan;
use crate::store::{RuntimeSnapshot, Store, StoreResult};
use std::path::Path;

/// 模板构造出的计划，以及随计划一起冻结的项目检查配置。
pub struct BuiltPlan {
    pub plan: Plan,
    pub checks: Option<ChecksConfig>,
}

/// 按模板名构造计划并做统一校验。
///
/// `feature` 必须能从 workspace 读到 `checks.cfg`，否则明确拒绝——
/// 这里不猜任何默认命令（例如 Cargo）。错误文案与 CLI 保持一致。
pub fn build_plan(template: &str, objective: &str, workspace: &Path) -> Result<BuiltPlan, String> {
    let (plan, checks) = if template == "feature" {
        let loaded =
            crate::checks::load(workspace).map_err(|e| format!("加载项目检查配置失败: {e}"))?;
        let Some(config) = loaded else {
            return Err(
                "run feature 需要项目检查配置：请在 workspace 放一个 checks.cfg，\
                 或改用 --plan 自定义计划"
                    .to_string(),
            );
        };
        if let Some((phase, command, hit)) = config.scan_dangerous() {
            return Err(format!("检查配置 {phase} 命令 {command} {hit}"));
        }
        let plan = crate::workflow::feature_with_checks(objective, Some(&config))?;
        (plan, Some(config))
    } else if template == "bug-fix" || template == "bugfix" {
        // 有 checks.cfg 时项目测试命令作为引擎自跑的复现基线；没有时保持
        // 模板原样（基线由真实 Agent 的命令历史提供）。
        let loaded =
            crate::checks::load(workspace).map_err(|e| format!("加载项目检查配置失败: {e}"))?;
        if let Some((phase, command, hit)) = loaded.as_ref().and_then(|c| c.scan_dangerous()) {
            return Err(format!("检查配置 {phase} 命令 {command} {hit}"));
        }
        (
            crate::workflow::bug_fix_with_checks(objective, loaded.as_ref()),
            loaded,
        )
    } else {
        let Some(plan) = crate::workflow::by_name(template, objective) else {
            return Err(format!("未知模板: {template}"));
        };
        (plan, None)
    };
    plan.validate()
        .map_err(|e| format!("模板生成的计划不合法: {e}"))?;
    Ok(BuiltPlan { plan, checks })
}

/// 把计划写成 `Draft` Run，并把执行配置（workspace / provider / 冻结的
/// checks.cfg）与总 deadline 一起落库。
///
/// 计划批准（`Engine::approve_plan`）仍由调用方完成：CLI 在拿到执行租约后做，
/// Web 在创建响应返回前做（页面上的「创建并开始」等价于 `run --yes`）。
pub fn create_run(
    store: &mut Store,
    plan: &Plan,
    workspace: &Path,
    provider: &str,
    checks: Option<ChecksConfig>,
) -> StoreResult<RunId> {
    let run = RunId::new();
    let runtime_snapshot = RuntimeSnapshot {
        provider: provider.to_string(),
        supports_mailbox: false,
        supports_cancel: provider != "demo",
        checks_cfg_hash: checks.as_ref().map(|c| c.hash()).unwrap_or_default(),
        checks,
    };
    store.create_run_with_config(
        run,
        plan,
        RunState::Draft,
        Some(workspace),
        Some(&runtime_snapshot),
        Some(deadline_millis_for(plan)),
    )?;
    Ok(run)
}

/// 总 deadline：所有任务 timeout 之和（与 CLI 同口径）。
fn deadline_millis_for(plan: &Plan) -> i64 {
    crate::engine::now_millis().saturating_add(plan.tasks.iter().fold(0_i64, |acc, task| {
        acc.saturating_add(task.timeout_secs.saturating_mul(1_000) as i64)
    }))
}
