//! 内置 Workflow 模板。
//!
//! 模板只描述阶段、角色需求与门禁；具体文件路径、验证命令由 Planner 在运行期填充。

use crate::domain::Access;
use crate::plan::{Gate, Plan, TaskSpec};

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
}
