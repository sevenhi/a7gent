//! 执行器上下文渲染：把上游产物按预算注入任务 prompt（M14' S-14）。
//!
//! 从 executor 拆分出的独立模块，只负责「目标锚点 + 必需产物 + 依赖产物 +
//! 省略索引」的渲染与预算约束。

use crate::plan::TaskSpec;

#[derive(Debug, Clone, Default, PartialEq)]
pub struct UpstreamInput {
    /// 上游任务标题。
    pub task_title: String,
    /// 上游任务的角色。
    pub role: String,
    /// 上游产物：种类 → 内容引用。
    pub artifacts: Vec<(String, String)>,
    /// 该上游曾发生过返工：它当前的产物来自返工后的重新执行，旧结论已作废。
    pub reworked: bool,
}

/// 带独立内容引用的上游产物。必需产物按切片中的声明顺序处理。
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct UpstreamArtifact {
    pub kind: String,
    pub content: String,
    pub reference: Option<String>,
}

impl UpstreamArtifact {
    pub fn new(kind: impl Into<String>, content: impl Into<String>) -> Self {
        Self {
            kind: kind.into(),
            content: content.into(),
            reference: None,
        }
    }

    pub fn with_reference(mut self, reference: impl Into<String>) -> Self {
        self.reference = Some(reference.into());
        self
    }
}

/// 上游产物注入下游 prompt 时的预算。超出必须显式标注，不允许静默丢弃。
#[derive(Debug, Clone, Copy)]
pub struct ContextBudget {
    /// 单次执行注入上游内容的总字符上限。
    pub total_chars: usize,
    /// 单个产物的字符上限。
    pub per_artifact_chars: usize,
}

impl Default for ContextBudget {
    fn default() -> Self {
        Self {
            total_chars: 12_000,
            per_artifact_chars: 4_000,
        }
    }
}

const GOAL_ANCHOR_BYTES: usize = 2 * 1024;
const OMISSION_INDEX_BYTES: usize = 2 * 1024;

/// 渲染发给 Agent 的完整请求：目标、任务、权限、交付要求是无条件必需段，
/// 上游产物只是附加段。两个真实适配器共用这一处，避免目标注入只修一边。
pub fn render_request(
    task: &TaskSpec,
    upstream: &[UpstreamInput],
    budget: ContextBudget,
) -> String {
    let mut out = String::new();
    out.push_str("## 目标\n");
    out.push_str(task.objective.trim());
    out.push_str("\n\n");
    if !upstream.is_empty() {
        out.push_str("你在一支多 Agent 团队里，下面是上游同事已完成的产出，必须基于它继续工作：\n");
        let required_kinds = task
            .gates
            .iter()
            .filter_map(|gate| match gate {
                crate::plan::Gate::ArtifactRequired { kind } => Some(kind.as_str()),
                _ => None,
            })
            .collect::<Vec<_>>();
        let (required, dependencies) = select_required_artifacts(upstream, &required_kinds);
        let (rendered, truncated) = render_prioritized_upstream(
            &task.objective,
            &task.title,
            &required,
            &dependencies,
            budget,
        );
        out.push_str(&rendered);
        if upstream.iter().any(|item| item.reworked) {
            out.push_str("\n注意：上游曾返工，旧结论已作废；请只以这里给出的最新产物为准。\n");
        }
        if truncated {
            out.push_str(
                "\n（注：上游内容为控制上下文长度已部分截断，需要细节时请自行读取相关文件。）\n",
            );
        }
        out.push_str("\n---\n\n");
    }
    out.push_str(&format!("任务：{}\n", task.title));
    out.push_str(&format!("角色：{}\n", task.role));
    out.push_str(&format!(
        "权限：{}\n",
        match task.access {
            crate::domain::Access::Read => "只读。只允许读取与检查，禁止修改任何文件。",
            crate::domain::Access::Write => "可写。允许修改项目文件。",
        }
    ));
    if !task.gates.is_empty() {
        out.push_str("交付要求：\n");
        for gate in &task.gates {
            match gate {
                crate::plan::Gate::ArtifactRequired { kind } => {
                    out.push_str(&format!("- 产出一份 {kind}\n"))
                }
                crate::plan::Gate::CommandCheck { check_id, .. } => {
                    out.push_str(&format!("- 运行并确保检查 {check_id} 通过\n"))
                }
                crate::plan::Gate::ReproductionBaseline { check_id } => {
                    out.push_str(&format!("- 复现缺陷，留下 {check_id} 的失败基线\n"))
                }
                crate::plan::Gate::ReproductionChanged { check_id } => {
                    out.push_str(&format!("- 先证明 {check_id} 失败，修复后再证明通过\n"))
                }
                crate::plan::Gate::AgentReview { reviewer_role } => {
                    out.push_str(&format!("- 以 {reviewer_role} 身份给出结论\n"))
                }
                crate::plan::Gate::HumanApproval => {}
            }
        }
    }
    out.push_str("\n完成后用一段话说明你做了什么。");
    out
}

/// 兼容入口：没有目标锚点和必需产物声明时，所有输入都按依赖产物处理。
pub fn render_upstream(upstream: &[UpstreamInput], budget: ContextBudget) -> (String, bool) {
    render_prioritized_upstream("", "", &[], upstream, budget)
}

/// 按必需产物的声明顺序选择上游产物，未声明的产物留给普通依赖阶段。
pub fn select_required_artifacts(
    upstream: &[UpstreamInput],
    required_kinds: &[&str],
) -> (Vec<UpstreamArtifact>, Vec<UpstreamInput>) {
    let required = required_kinds
        .iter()
        .filter_map(|kind| {
            upstream
                .iter()
                .flat_map(|item| &item.artifacts)
                .find(|(artifact_kind, _)| artifact_kind == kind)
                .map(|(_, content)| UpstreamArtifact::new(*kind, content))
        })
        .collect();
    let dependencies = upstream
        .iter()
        .filter_map(|item| {
            let artifacts = item
                .artifacts
                .iter()
                .filter(|(kind, _)| !required_kinds.contains(&kind.as_str()))
                .cloned()
                .collect::<Vec<_>>();
            if artifacts.is_empty() {
                None
            } else {
                Some(UpstreamInput {
                    task_title: item.task_title.clone(),
                    role: item.role.clone(),
                    artifacts,
                    reworked: item.reworked,
                })
            }
        })
        .collect();
    (required, dependencies)
}

/// 按目标、必需产物、依赖产物、省略索引的优先级渲染上下文。
///
/// `total_chars` 约束目标锚点、依赖产物和省略索引；必需产物是保护区域，
/// 即使其他内容耗尽预算也会完整保留。目标锚点自身最多 2 KB。
pub fn render_prioritized_upstream(
    objective: &str,
    task_goal: &str,
    required: &[UpstreamArtifact],
    dependencies: &[UpstreamInput],
    budget: ContextBudget,
) -> (String, bool) {
    let (anchor, anchor_truncated) = render_goal_anchor(objective, task_goal);
    let required = render_required(required);
    let available = budget.total_chars.saturating_sub(anchor.chars().count());

    let (mut rendered, mut omitted) =
        render_dependencies(dependencies, available, budget.per_artifact_chars);
    if !omitted.is_empty() {
        let index = render_omission_index(&omitted);
        if rendered.chars().count() + index.chars().count() > available {
            let dependency_chars = available.saturating_sub(index.chars().count());
            let dependency_chars =
                dependency_chars.min(available.saturating_sub(omission_index_reserve(&omitted)));
            (rendered, omitted) =
                render_dependencies(dependencies, dependency_chars, budget.per_artifact_chars);
        }
    }

    let mut out = anchor;
    out.push_str(&required);
    out.push_str(&rendered);
    if !omitted.is_empty() {
        let index_chars = available.saturating_sub(rendered.chars().count());
        out.push_str(&fit_omission_index(&omitted, index_chars));
    }
    if out.chars().count() > budget.total_chars
        || (!omitted.is_empty() && !out.contains("省略索引"))
    {
        out.push_str("\n[预算超限：目标锚点与必需产物完整保留；依赖产物未注入。]\n");
        for item in &omitted {
            out.push_str(&format!(
                "- 种类：{}；原始长度：{} 字符；引用：{}\n",
                single_line(&item.kind),
                item.original_len,
                single_line(&item.reference)
            ));
        }
    }
    let truncated = anchor_truncated || !omitted.is_empty();
    (out, truncated)
}

fn render_goal_anchor(objective: &str, task_goal: &str) -> (String, bool) {
    if objective.is_empty() && task_goal.is_empty() {
        return (String::new(), false);
    }
    let heading = "\n## 目标锚点\n";
    let mut goal = String::new();
    if !task_goal.is_empty() {
        goal.push_str(&format!("本次任务：{task_goal}\n"));
    }
    if !objective.is_empty() {
        goal.push_str(&format!("原始目标：{objective}\n"));
    }
    let marker = "…[目标锚点超过 2 KB，已截断]\n";
    let body_limit = GOAL_ANCHOR_BYTES.saturating_sub(heading.len());
    let (goal, truncated) = truncate_utf8(&goal, body_limit, marker);
    (format!("{heading}{goal}"), truncated)
}

fn render_required(required: &[UpstreamArtifact]) -> String {
    if required.is_empty() {
        return String::new();
    }
    let mut out = String::from("\n## 必需产物（完整）\n");
    for artifact in required {
        out.push_str(&format!("\n### {}\n", single_line(&artifact.kind)));
        out.push_str(&artifact.content);
        out.push('\n');
    }
    out
}

#[derive(Debug, PartialEq, Eq)]
struct OmittedArtifact {
    kind: String,
    original_len: usize,
    reference: String,
}

fn render_dependencies(
    upstream: &[UpstreamInput],
    total_chars: usize,
    per_artifact_chars: usize,
) -> (String, Vec<OmittedArtifact>) {
    let mut out = String::new();
    let mut omitted = Vec::new();
    let mut remaining = total_chars;

    for item in upstream {
        let heading = format!(
            "\n## 来自「{}」（{}）\n",
            single_line(&item.task_title),
            single_line(&item.role)
        );
        if remaining == 0 {
            for (kind, content) in &item.artifacts {
                omitted.push(omission(kind, content, None));
            }
            continue;
        }
        if !push_bounded(&mut out, &mut remaining, &heading) {
            for (kind, content) in &item.artifacts {
                omitted.push(omission(kind, content, None));
            }
            continue;
        }
        for (kind, content) in &item.artifacts {
            let original_len = content.chars().count();
            let heading = format!("\n### {}\n", single_line(kind));
            if remaining == 0 {
                omitted.push(omission(kind, content, None));
                continue;
            }
            if !push_bounded(&mut out, &mut remaining, &heading) {
                omitted.push(omission(kind, content, None));
                continue;
            }
            if original_len <= per_artifact_chars && original_len < remaining {
                out.push_str(content);
                out.push('\n');
                remaining -= original_len + 1;
                continue;
            }

            let mut take = per_artifact_chars.min(original_len);
            let body = loop {
                if take == 0 {
                    break None;
                }
                let body = render_truncated(content, original_len, take, keep_tail(kind));
                let body_chars = body.chars().count();
                if body_chars <= remaining {
                    break Some(body);
                }
                take = take.saturating_sub(body_chars - remaining);
            };
            if let Some(body) = body {
                remaining -= body.chars().count();
                out.push_str(&body);
                omitted.push(omission(kind, content, None));
            } else {
                omitted.push(omission(kind, content, None));
            }
        }
    }
    (out, omitted)
}

fn push_bounded(out: &mut String, remaining: &mut usize, text: &str) -> bool {
    let chars = text.chars().count();
    if chars > *remaining {
        return false;
    }
    out.push_str(text);
    *remaining -= chars;
    true
}

fn keep_tail(kind: &str) -> bool {
    let kind = kind.to_ascii_lowercase();
    [
        "report",
        "response",
        "reply",
        "summary",
        "conclusion",
        "回复",
        "结论",
    ]
    .iter()
    .any(|candidate| kind.contains(candidate))
}

fn render_truncated(content: &str, original_len: usize, take: usize, tail: bool) -> String {
    let body: String = if tail {
        content
            .chars()
            .skip(original_len.saturating_sub(take))
            .collect()
    } else {
        content.chars().take(take).collect()
    };
    format!("{body}\n…[已截断：原文 {original_len} 字符，此处显示 {take} 字符]\n")
}

fn omission(kind: &str, content: &str, reference: Option<&str>) -> OmittedArtifact {
    OmittedArtifact {
        kind: kind.to_string(),
        original_len: content.chars().count(),
        reference: reference.unwrap_or(content).to_string(),
    }
}

fn render_omission_index(omitted: &[OmittedArtifact]) -> String {
    let heading = "\n## 省略索引\n";
    let mut out = String::from(heading);
    let mut hidden = 0;
    for item in omitted {
        let reference = single_line(&item.reference);
        let (reference, _) = truncate_utf8(&reference, 160, "…");
        let line = format!(
            "- 种类：{}；原始长度：{} 字符；引用：{}\n",
            truncate_utf8(&single_line(&item.kind), 160, "…").0,
            item.original_len,
            reference
        );
        if out.len() + line.len() > OMISSION_INDEX_BYTES {
            hidden += 1;
            continue;
        }
        out.push_str(&line);
    }
    if hidden > 0 {
        let line = format!("- …[省略索引已达 2 KB，另有 {hidden} 项未逐项列出]\n");
        let available = OMISSION_INDEX_BYTES.saturating_sub(out.len());
        let (line, _) = truncate_utf8(&line, available, "");
        out.push_str(&line);
    }
    out
}

fn single_line(text: &str) -> String {
    text.replace(['\r', '\n'], " ")
}

fn omission_index_reserve(omitted: &[OmittedArtifact]) -> usize {
    let mut reserve = render_omission_index(&omitted[..omitted.len().saturating_sub(1)]);
    reserve.push_str("- …[省略索引已达 2 KB，另有 00000000000000000000 项未逐项列出]\n");
    reserve.len().min(OMISSION_INDEX_BYTES)
}

fn fit_omission_index(omitted: &[OmittedArtifact], max_chars: usize) -> String {
    let index = render_omission_index(omitted);
    if index.chars().count() <= max_chars {
        return index;
    }
    let summary = format!(
        "\n## 省略索引\n[索引受预算限制，共省略 {} 项产物]\n",
        omitted.len()
    );
    if summary.chars().count() <= max_chars {
        summary
    } else {
        String::new()
    }
}

fn truncate_utf8(text: &str, max_bytes: usize, marker: &str) -> (String, bool) {
    if text.len() <= max_bytes {
        return (text.to_string(), false);
    }
    let content_limit = max_bytes.saturating_sub(marker.len());
    let mut end = content_limit.min(text.len());
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    let mut truncated = String::with_capacity(end + marker.len());
    truncated.push_str(&text[..end]);
    truncated.push_str(marker);
    (truncated, true)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn up(title: &str, kind: &str, content: &str) -> UpstreamInput {
        UpstreamInput {
            task_title: title.into(),
            role: "dev".into(),
            artifacts: vec![(kind.into(), content.into())],
            reworked: false,
        }
    }

    /// D3-1：超长产物被截断，且带明确标记与原始长度。
    #[test]
    fn long_artifact_is_truncated_with_marker() {
        let long = "x".repeat(10_000);
        let (text, truncated) = render_upstream(
            &[up("a", "report", &long)],
            ContextBudget {
                total_chars: 5_000,
                per_artifact_chars: 1_000,
            },
        );
        assert!(truncated);
        assert!(text.contains("已截断"), "应有截断标记: {text}");
        assert!(text.contains("10000"), "应写出原始长度: {text}");
        assert!(
            text.chars().count() < 2_000,
            "实际长度 {}",
            text.chars().count()
        );
    }

    /// D3-2：多个上游任务时总注入量不超过 total_chars（加少量标记开销）。
    #[test]
    fn total_budget_is_respected_across_artifacts() {
        let chunk = "y".repeat(9_000);
        let upstream = vec![
            up("a", "report", &chunk),
            up("b", "report", &chunk),
            up("c", "report", &chunk),
        ];
        let budget = ContextBudget {
            total_chars: 3_000,
            per_artifact_chars: 2_000,
        };
        let (text, truncated) = render_upstream(&upstream, budget);
        assert!(truncated);
        let body_chars = text.chars().filter(|c| *c == 'y').count();
        assert!(
            body_chars <= budget.total_chars,
            "注入正文 {body_chars} 超过预算 {}",
            budget.total_chars
        );
        // 被挤掉的产物必须明确写出，而不是静默消失
        assert!(text.contains("预算耗尽") || text.contains("已截断"));
    }

    /// D3-3：短产物不截断、不加标记。
    #[test]
    fn short_artifact_is_untouched() {
        let (text, truncated) =
            render_upstream(&[up("a", "report", "short body")], ContextBudget::default());
        assert!(!truncated);
        assert!(text.contains("short body"));
        assert!(!text.contains("已截断"));
    }

    /// D3-4：无上游时不产生任何内容。
    #[test]
    fn empty_upstream_renders_nothing() {
        let (text, truncated) = render_upstream(&[], ContextBudget::default());
        assert!(text.is_empty());
        assert!(!truncated);
    }

    #[test]
    fn required_artifacts_survive_in_declaration_order() {
        let required = vec![
            UpstreamArtifact::new("design", "完整设计内容"),
            UpstreamArtifact::new("contract", "完整接口约定"),
        ];
        let dependencies = vec![up("a", "report", &"d".repeat(20_000))];
        let (text, truncated) = render_prioritized_upstream(
            "原始目标",
            "本次任务",
            &required,
            &dependencies,
            ContextBudget {
                total_chars: 1,
                per_artifact_chars: 100,
            },
        );

        assert!(truncated);
        assert!(text.contains("完整设计内容"));
        assert!(text.contains("完整接口约定"));
        assert!(text.find("完整设计内容").unwrap() < text.find("完整接口约定").unwrap());
        assert!(text.contains("依赖产物未注入"));
        assert!(text.contains("原始长度：20000 字符"));
    }

    #[test]
    fn dependency_truncation_keeps_prefix_or_conclusion_by_kind() {
        let upstream = vec![
            up(
                "需求",
                "requirements",
                "需求开头。中间内容应省略。需求结尾。",
            ),
            up("调查", "report", "回复开头。中间内容应省略。最终结论。"),
        ];
        let budget = ContextBudget {
            total_chars: 400,
            per_artifact_chars: 8,
        };
        let (text, truncated) = render_prioritized_upstream("", "", &[], &upstream, budget);

        assert!(truncated);
        assert!(text.contains("需求开头。"), "{text}");
        let requirements_body = text
            .split("### requirements\n")
            .nth(1)
            .unwrap()
            .split("## 来自")
            .next()
            .unwrap();
        assert!(!requirements_body.contains("需求结尾。"), "{text}");
        assert!(text.contains("最终结论。"), "{text}");
        let report_body = text
            .split("### report\n")
            .nth(1)
            .unwrap()
            .split("## 省略索引")
            .next()
            .unwrap();
        assert!(!report_body.contains("回复开头。"), "{text}");
    }

    #[test]
    fn omitted_artifacts_have_an_index_with_reference() {
        let upstream = vec![up("a", "requirements", "ignored")];
        let (text, truncated) = render_prioritized_upstream(
            "",
            "",
            &[],
            &upstream,
            ContextBudget {
                total_chars: 30,
                per_artifact_chars: 100,
            },
        );

        assert!(truncated);
        assert!(text.contains("省略索引"));
        assert!(text.contains("共省略 1 项产物"));
        assert!(
            text.chars().count() <= 30,
            "实际字符数 {}",
            text.chars().count()
        );
    }

    #[test]
    fn omission_index_has_length_and_inline_reference_when_space_allows() {
        let upstream = vec![up("a", "requirements", "ignored")];
        let (text, truncated) = render_prioritized_upstream(
            "",
            "",
            &[],
            &upstream,
            ContextBudget {
                total_chars: 200,
                per_artifact_chars: 1,
            },
        );

        assert!(truncated);
        assert!(text.contains("种类：requirements"), "{text}");
        assert!(text.contains("原始长度：7 字符"), "{text}");
        assert!(text.contains("引用：ignored"), "{text}");
    }

    #[test]
    fn total_budget_bounds_all_unprotected_sections() {
        let upstream = vec![up("a", "requirements", &"x".repeat(20_000))];
        for total_chars in [0, 1, 20, 100, 500, 3_000] {
            let (text, truncated) = render_prioritized_upstream(
                "",
                "",
                &[],
                &upstream,
                ContextBudget {
                    total_chars,
                    per_artifact_chars: 1_000,
                },
            );
            assert!(truncated);
            if total_chars >= 30 {
                assert!(
                    text.chars().count() <= total_chars,
                    "预算 {total_chars}，实际 {} 字符：{text}",
                    text.chars().count()
                );
            } else {
                assert!(text.contains("依赖产物未注入"));
            }
        }
    }

    #[test]
    fn goal_anchor_is_capped_and_marked() {
        let (text, truncated) = render_prioritized_upstream(
            &"目".repeat(3_000),
            "完成任务",
            &[],
            &[],
            ContextBudget::default(),
        );
        assert!(truncated);
        assert!(text.len() <= GOAL_ANCHOR_BYTES);
        assert!(text.contains("目标锚点超过 2 KB"));
    }

    #[test]
    fn goal_anchor_cannot_be_displaced() {
        let upstream = vec![up("a", "requirements", &"x".repeat(20_000))];
        let (text, truncated) = render_prioritized_upstream(
            "原始目标",
            "本次任务",
            &[],
            &upstream,
            ContextBudget {
                total_chars: 1,
                per_artifact_chars: 100,
            },
        );
        assert!(truncated);
        assert!(text.contains("原始目标"));
        assert!(text.contains("本次任务"));
        assert!(text.contains("预算超限"));
        assert!(text.contains("原始长度：20000 字符"));
    }

    #[test]
    fn required_selection_is_ordered_and_not_duplicated_in_dependencies() {
        let upstream = vec![UpstreamInput {
            task_title: "a".into(),
            role: "dev".into(),
            artifacts: vec![
                ("notes".into(), "notes".into()),
                ("contract".into(), "contract".into()),
                ("design".into(), "design".into()),
            ],
            reworked: false,
        }];
        let (required, dependencies) =
            select_required_artifacts(&upstream, &["design", "contract", "missing"]);
        assert_eq!(required[0].kind, "design");
        assert_eq!(required[1].kind, "contract");
        assert_eq!(dependencies[0].artifacts.len(), 1);
        assert_eq!(dependencies[0].artifacts[0].0, "notes");
    }
}
