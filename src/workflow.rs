//! 内置 Workflow 模板。
//!
//! 模板只描述阶段、角色需求与门禁；具体文件路径、验证命令由 Planner 在运行期填充。

use crate::checks::ChecksConfig;
use crate::domain::Access;
use crate::plan::{CheckSpec, CheckTrust, Gate, Plan, TaskKind, TaskSpec};

/// 只读排查：澄清 → 调查 → 汇总。
pub fn investigation(objective: impl Into<String>) -> Plan {
    let investigate =
        TaskSpec::new("调查现状", "investigator", Access::Read).gate(Gate::ArtifactRequired {
            kind: "investigation_report".into(),
        });
    let investigate_id = investigate.id;

    let summarize = TaskSpec::new("汇总结论", "writer", Access::Read)
        .depends_on(investigate_id)
        .gate(Gate::ArtifactRequired {
            kind: "conclusion".into(),
        })
        .gate(Gate::HumanApproval);

    Plan {
        objective: objective.into(),
        workflow: "investigation".into(),
        workflow_version: 1,
        tasks: vec![investigate, summarize],
        max_parallel: 1,
    }
}

/// 缺陷修复：复现 → 根因 → 修复 → 复验 → 审查 → 验收。
///
/// 关键门禁：复现保存修复前失败基线，复验显式引用它；审查由用户放行。
pub fn bug_fix(objective: impl Into<String>) -> Plan {
    let reproduce =
        TaskSpec::new("复现问题", "investigator", Access::Read).reproduction_baseline("repro");
    let reproduce_id = reproduce.id;

    let diagnose = TaskSpec::new("定位根因", "investigator", Access::Read)
        .depends_on(reproduce_id)
        .gate(Gate::ArtifactRequired {
            kind: "root_cause".into(),
        });
    let diagnose_id = diagnose.id;

    let mut fix = TaskSpec::new("实施修复", "developer", Access::Write)
        .depends_on(diagnose_id)
        .depends_on(reproduce_id)
        .reproduction_source(reproduce_id)
        .gate(Gate::ArtifactRequired {
            kind: "diff".into(),
        });
    fix.max_attempts = 2;
    let fix_id = fix.id;

    // 复验失败的正确反应不是"复验任务自己重试"，而是打回修复重做（M6）。
    // 复验是确定性步骤：引擎直接跑，不经过 Agent（M7）。
    let mut verify = TaskSpec::new("同场景复验", "verifier", Access::Read)
        .depends_on(fix_id)
        .depends_on(reproduce_id)
        .reproduction_source(reproduce_id)
        .script("true", &[])
        .gate(Gate::ReproductionChanged {
            check_id: "repro".into(),
        });
    verify.reject_to = Some(fix_id);
    verify.max_reworks = 2;
    let verify_id = verify.id;

    let review = TaskSpec::new("独立审查", "reviewer", Access::Read)
        .depends_on(verify_id)
        .review_of(fix_id)
        .gate(Gate::HumanApproval);
    let review_id = review.id;

    let accept = TaskSpec::new("用户验收", "user", Access::Read)
        .depends_on(review_id)
        .gate(Gate::HumanApproval);

    Plan {
        objective: objective.into(),
        workflow: "bug-fix".into(),
        workflow_version: 1,
        tasks: vec![reproduce, diagnose, fix, verify, review, accept],
        max_parallel: 2,
    }
}

/// 新功能：影响面 → 方案 → 实现 → 验证 → 审查 → 验收。
pub fn feature(objective: impl Into<String>) -> Plan {
    let analyze =
        TaskSpec::new("影响面分析", "analyzer", Access::Read).gate(Gate::ArtifactRequired {
            kind: "impact_analysis".into(),
        });
    let analyze_id = analyze.id;

    let design = TaskSpec::new("技术方案", "designer", Access::Read)
        .depends_on(analyze_id)
        .gate(Gate::ArtifactRequired {
            kind: "design".into(),
        });
    let design_id = design.id;

    let mut implement = TaskSpec::new("实现", "developer", Access::Write)
        .depends_on(design_id)
        .gate(Gate::ArtifactRequired {
            kind: "diff".into(),
        })
        .check("tests", "cargo test");
    implement.max_attempts = 2;
    let implement_id = implement.id;

    let verify = TaskSpec::new("验证", "verifier", Access::Read)
        .depends_on(implement_id)
        .script("cargo test --quiet", &[]);
    let verify_id = verify.id;

    let review = TaskSpec::new("审查", "reviewer", Access::Read)
        .depends_on(verify_id)
        .review_of(implement_id)
        .gate(Gate::HumanApproval);
    let review_id = review.id;

    let accept = TaskSpec::new("用户验收", "user", Access::Read)
        .depends_on(review_id)
        .gate(Gate::HumanApproval);

    Plan {
        objective: objective.into(),
        workflow: "feature".into(),
        workflow_version: 1,
        tasks: vec![analyze, design, implement, verify, review, accept],
        max_parallel: 2,
    }
}

/// `feature` 的项目检查配置版本（M14' D9/F-3）：
/// - `Some(config)`：用 `checks.cfg` 的 `test`/`lint`/`build` 生成「实现」的
///   引擎检查（check_id 分别为 `tests`/`lint`/`build`，非空才生成），并把
///   「验证」脚本换成 `config.test`；命令带 env 白名单。
/// - `None`：返回明确错误，绝不默认 Cargo。
pub fn feature_with_checks(
    objective: impl Into<String>,
    checks: Option<&ChecksConfig>,
) -> Result<Plan, String> {
    let Some(config) = checks else {
        return Err(
            "未配置项目检查：请在 workspace 放一个 checks.cfg，或改用 --plan 自定义计划"
                .to_string(),
        );
    };
    let mut plan = feature(objective);
    apply_feature_config(&mut plan, config);
    Ok(plan)
}

/// 把冻结的项目检查配置写进 feature 计划的「实现」检查与「验证」脚本。
///
/// 批准时（approve_plan）会用批准时读到的 config 再次调用本函数，覆盖计划生成
/// 之后、批准之前可能被改动的 commands，保证执行的是批准时的那份配置。
pub fn apply_feature_config(plan: &mut Plan, config: &ChecksConfig) {
    for task in &mut plan.tasks {
        if task.title == "实现" {
            task.checks
                .retain(|c| !matches!(c.check_id.as_str(), "tests" | "lint" | "build"));
            task.gates.retain(|g| {
                !matches!(
                    g,
                    Gate::CommandCheck { check_id, .. }
                        if matches!(check_id.as_str(), "tests" | "lint" | "build")
                )
            });
            for (check_id, command) in config.commands() {
                task.checks.push(CheckSpec {
                    check_id: check_id.to_string(),
                    command: command.to_string(),
                    timeout_secs: crate::plan::default_check_timeout(),
                    env_whitelist: Some(config.env.clone()),
                });
                task.gates.push(Gate::CommandCheck {
                    check_id: check_id.to_string(),
                    trust: CheckTrust::EngineOnly,
                });
            }
        }
        if task.title == "验证" {
            let body = config
                .test
                .clone()
                .filter(|command| !command.trim().is_empty())
                .unwrap_or_else(|| "true".to_string());
            match &mut task.kind {
                TaskKind::Script { body: script, .. } => *script = body,
                TaskKind::Agent => {
                    task.kind = TaskKind::Script {
                        body,
                        timeout_secs: crate::plan::default_script_timeout(),
                        outputs: Vec::new(),
                    };
                }
            }
            if !task
                .gates
                .iter()
                .any(|g| matches!(g, Gate::CommandCheck { check_id, .. } if check_id == "script"))
            {
                task.gates.push(Gate::CommandCheck {
                    check_id: "script".into(),
                    trust: CheckTrust::EngineOnly,
                });
            }
        }
    }
}

/// `bug-fix` 的项目检查配置版本：有 `checks.cfg` 时，把 `test` 命令注入
/// 「复现问题」的基线检查（`check_id = repro`），由引擎在派发前后自己执行，
/// 不再依赖 Agent 报告的命令退出码（Agent 用 `; echo $?` 就能把失败抹成 0）。
/// 「同场景复验」本来就用引擎重跑该基线命令验证修复效果。
///
/// 没有配置时退回模板原样：基线由执行器提供的 Before 证据决定。
pub fn bug_fix_with_checks(objective: impl Into<String>, checks: Option<&ChecksConfig>) -> Plan {
    let mut plan = bug_fix(objective);
    let Some(command) = checks
        .and_then(|config| config.test.clone())
        .filter(|command| !command.trim().is_empty())
    else {
        return plan;
    };
    for task in &mut plan.tasks {
        if task.title == "复现问题" {
            task.checks.retain(|spec| spec.check_id != "repro");
            task.checks.push(CheckSpec {
                check_id: "repro".into(),
                command: command.clone(),
                timeout_secs: crate::plan::default_check_timeout(),
                // 与复验侧按链接重跑保持同一环境口径（checks.cfg 的 env
                // 白名单只作用于实现任务的引擎检查）。
                env_whitelist: None,
            });
        }
    }
    plan
}

pub fn by_name(name: &str, objective: &str) -> Option<Plan> {
    match name {
        "investigation" => Some(investigation(objective)),
        "bug-fix" | "bugfix" => Some(bug_fix(objective)),
        "feature" => Some(feature(objective)),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn all_templates_are_valid() {
        for name in ["investigation", "bug-fix", "feature"] {
            let plan = by_name(name, "x").unwrap_or_else(|| panic!("missing {name}"));
            plan.validate()
                .unwrap_or_else(|e| panic!("{name} invalid: {e}"));
        }
    }

    #[test]
    fn bug_fix_links_verification_to_reproduction() {
        let plan = bug_fix("x");
        let reproduce = &plan.tasks[0];
        assert_eq!(reproduce.reproduction_baseline.as_deref(), Some("repro"));
        assert!(reproduce.gates.iter().any(|g| matches!(
            g,
            Gate::ReproductionBaseline { check_id } if check_id == "repro"
        )));
        assert!(plan.tasks[3]
            .gates
            .iter()
            .any(|g| matches!(g, Gate::ReproductionChanged { .. })));
    }

    #[test]
    fn bug_fix_ends_with_human_approval() {
        let plan = bug_fix("x");
        let last = plan.tasks.last().unwrap();
        assert!(last.gates.contains(&Gate::HumanApproval));
    }

    #[test]
    fn bug_fix_fix_and_verify_share_reproduction_source() {
        let plan = bug_fix("x");
        let source = plan.tasks[0].id;
        assert_eq!(plan.tasks[2].reproduction_source, Some(source));
        assert_eq!(plan.tasks[3].reproduction_source, Some(source));
        assert!(!plan.tasks[2].gates.iter().any(|gate| matches!(
            gate,
            Gate::CommandCheck { check_id, .. } if check_id == "repro"
        )));
    }

    #[test]
    fn unknown_template_returns_none() {
        assert!(by_name("nope", "x").is_none());
    }

    #[test]
    fn bug_fix_with_checks_injects_engine_baseline() {
        let config = ChecksConfig {
            test: Some("python3 -m unittest -q".into()),
            ..ChecksConfig::default()
        };
        let plan = bug_fix_with_checks("x", Some(&config));
        plan.validate().unwrap();
        let reproduce = plan
            .tasks
            .iter()
            .find(|task| task.title == "复现问题")
            .unwrap();
        assert_eq!(reproduce.reproduction_baseline.as_deref(), Some("repro"));
        let spec = reproduce
            .checks
            .iter()
            .find(|spec| spec.check_id == "repro")
            .expect("应注入 repro 引擎检查");
        assert_eq!(spec.command, "python3 -m unittest -q");
    }

    #[test]
    fn bug_fix_without_checks_keeps_agent_baseline() {
        for checks in [None, Some(&ChecksConfig::default())] {
            let plan = bug_fix_with_checks("x", checks);
            let reproduce = plan
                .tasks
                .iter()
                .find(|task| task.title == "复现问题")
                .unwrap();
            assert!(
                reproduce.checks.is_empty(),
                "没有 test 命令时不应注入基线检查"
            );
        }
    }
}
