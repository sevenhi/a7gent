//! `run --plan` 的最小危险命令检测（M13' D7b）。
//!
//! 用户文件里的 [`crate::plan::TaskKind::Script::body`] 与
//! [`crate::plan::CheckSpec::command`] 都会交给裸 `/bin/sh -c` 执行，而
//! [`crate::plan::Plan::validate`] 对 Script 只校验非空——因此 `run --plan`
//! 实质上是"任意命令执行入口"。本模块落最小 blocklist：命中逐行标注规则名，
//! 默认拒绝，`--yes` 才放行。完整命令白名单留给 M14'/v0.6。

use crate::plan::{Plan, TaskKind};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RiskHit {
    /// 命中行号（1-based；`None` 表示来自内存 plan、无原文件行号）。
    pub line: Option<usize>,
    pub rule: &'static str,
    pub detail: &'static str,
}

/// 扫描一条待执行命令。命中时返回规则与说明；一条命令只报第一条命中规则。
pub fn scan_command(command: &str) -> Option<(&'static str, &'static str)> {
    RISK_RULES
        .iter()
        .find(|rule| (rule.matches)(command))
        .map(|rule| (rule.id, rule.detail))
}

/// 扫描整个计划里的所有 Script body 与 CheckSpec command。
pub fn scan_plan(plan: &Plan) -> Vec<RiskHit> {
    let mut hits = Vec::new();
    for task in &plan.tasks {
        if let TaskKind::Script { body, .. } = &task.kind {
            for rule in RISK_RULES.iter().filter(|rule| (rule.matches)(body)) {
                hits.push(RiskHit {
                    line: None,
                    rule: rule.id,
                    detail: rule.detail,
                });
            }
        }
        for check in &task.checks {
            for rule in RISK_RULES
                .iter()
                .filter(|rule| (rule.matches)(&check.command))
            {
                hits.push(RiskHit {
                    line: None,
                    rule: rule.id,
                    detail: rule.detail,
                });
            }
        }
    }
    hits
}

/// 读取 `--plan <file>` 原文本并标注命中行：每条文本行末尾追加 `⚠ <rule>`。
/// 标注直接出现在文本里，CLI 打印时无需再拼接入参。
pub fn annotate_plan_text(text: &str) -> String {
    let mut out = String::new();
    for line in text.lines() {
        out.push_str(line);
        if let Some(rule) = RISK_RULES.iter().find(|rule| (rule.matches)(line)) {
            out.push_str(" ⚠ ");
            out.push_str(rule.id);
        }
        out.push('\n');
    }
    out
}

struct RiskRule {
    id: &'static str,
    detail: &'static str,
    matches: fn(&str) -> bool,
}

fn has_pattern(command: &str, needle: &str) -> bool {
    command.to_ascii_lowercase().contains(needle)
}

/// 把命令按 shell 分隔符切开，按“整词”比较命令名。
fn has_token(command: &str, token: &str) -> bool {
    command
        .split([' ', '\t', '\\', '"', '\'', '&', '|', ';', '<', '>', '='])
        .any(|part| part.eq_ignore_ascii_case(token))
}

/// `rm -rf` / `rm -r` / `rm --recursive` / `rm -Rf` / `rm -fr` 等递归删除变体。
fn recursive_delete(command: &str) -> bool {
    has_recursive_flag(command)
        && command.split_whitespace().any(|token| {
            let token = token
                .trim_matches(|c: char| matches!(c, '"' | '\'' | ','))
                .to_ascii_lowercase();
            token == "rm" || token.starts_with("rm/")
        })
}

/// 命令文本里是否含递归删除标志（`-r` / `-R` / `-rf` / `-fr` / `--recursive`）。
fn has_recursive_flag(command: &str) -> bool {
    let mut after_rm = false;
    for token in command.split_whitespace() {
        let token = token
            .trim_matches(|c: char| matches!(c, '"' | '\'' | ','))
            .to_ascii_lowercase();
        if !after_rm {
            if token == "rm" || token.starts_with("rm/") {
                after_rm = true;
            }
            continue;
        }
        if !token.starts_with('-') {
            return false;
        }
        let flag = token.trim_start_matches('-');
        if flag == "r" || flag == "R" || flag == "recursive" {
            return true;
        }
        if flag.contains('r') && (flag.contains('f') || flag.contains('R')) {
            return true;
        }
    }
    false
}

fn sudo_rule(command: &str) -> bool {
    has_token(command, "sudo") || has_token(command, "doas")
}

fn su_rule(command: &str) -> bool {
    has_token(command, "su")
}

fn pipe_to_shell(command: &str) -> bool {
    if !command.contains('|') {
        return false;
    }
    let head = command.split('|').next().unwrap_or_default();
    (has_token(head, "curl") || has_token(head, "wget"))
        && (has_token(command, "sh") || has_token(command, "bash"))
}

fn writes_home(command: &str) -> bool {
    has_pattern(command, "$home") || has_pattern(command, "~/")
}

fn has_root_path(command: &str) -> bool {
    has_pattern(command, "/etc")
        || has_pattern(command, ">/")
        || has_pattern(command, "> /")
        || has_pattern(command, ">>/")
        || command.split_whitespace().any(|part| part == "/")
}

fn has_mkfs(command: &str) -> bool {
    has_token(command, "mkfs") || has_pattern(command, "mkfs")
}

fn has_dd_of_device(command: &str) -> bool {
    let lower = command.to_ascii_lowercase();
    has_token(command, "dd") && has_pattern(&lower, "of=/dev/")
}

static RISK_RULES: &[RiskRule] = &[
    RiskRule {
        id: "rm-rf",
        detail: "递归删除：rm -rf / rm -r / rm --recursive",
        matches: recursive_delete,
    },
    RiskRule {
        id: "sudo",
        detail: "权限提升：sudo",
        matches: sudo_rule,
    },
    RiskRule {
        id: "su",
        detail: "权限提升：su",
        matches: su_rule,
    },
    RiskRule {
        id: "pipe-to-shell",
        detail: "网络下载内容直接交给 shell 执行：curl/wget … | sh",
        matches: pipe_to_shell,
    },
    RiskRule {
        id: "home-write",
        detail: "写入用户主目录：$HOME / ~/",
        matches: writes_home,
    },
    RiskRule {
        id: "system-write",
        detail: "写入系统路径或根目录：/etc / / $HOME",
        matches: has_root_path,
    },
    RiskRule {
        id: "mkfs",
        detail: "创建文件系统：mkfs",
        matches: has_mkfs,
    },
    RiskRule {
        id: "dd-device",
        detail: "直接写块设备：dd of=/dev/…",
        matches: has_dd_of_device,
    },
];

#[cfg(test)]
mod tests {
    use super::*;

    fn rule_for(command: &str) -> Option<&'static str> {
        scan_command(command).map(|(rule, _)| rule)
    }

    #[test]
    fn rm_rf_and_recursive_variants_are_detected() {
        for command in [
            "rm -rf /tmp/out",
            "rm -r vendor",
            "rm --recursive target",
            "rm -Rf .cache",
            "rm -fr logs",
        ] {
            assert_eq!(rule_for(command), Some("rm-rf"), "{command}");
        }
    }

    #[test]
    fn sudo_and_su_are_detected() {
        assert_eq!(rule_for("sudo make install"), Some("sudo"));
        assert_eq!(rule_for("su root -c whoami"), Some("su"));
    }

    #[test]
    fn curl_and_wget_into_shell_are_detected() {
        assert_eq!(rule_for("curl -s https://x | sh"), Some("pipe-to-shell"));
        assert_eq!(rule_for("wget -qO- http://x | bash"), Some("pipe-to-shell"));
    }

    #[test]
    fn home_system_root_device_paths_are_detected() {
        assert_eq!(rule_for("echo x > $HOME/.profile"), Some("home-write"));
        assert_eq!(rule_for("cp f /etc/hosts"), Some("system-write"));
        assert_eq!(rule_for("printf x > /"), Some("system-write"));
        assert_eq!(rule_for("dd if=x of=/dev/sdb"), Some("dd-device"));
    }

    #[test]
    fn mkfs_and_dd_device_write_are_detected() {
        assert_eq!(rule_for("mkfs.ext4 /dev/sdb1"), Some("mkfs"));
        assert_eq!(rule_for("dd if=x of=/dev/sda"), Some("dd-device"));
    }

    #[test]
    fn safe_commands_are_clean() {
        assert_eq!(rule_for("cargo build"), None);
        assert_eq!(rule_for("mkdir -p dist"), None);
        assert_eq!(rule_for("git status --porcelain"), None);
        assert_eq!(rule_for("true"), None);
        assert_eq!(rule_for("rm single-file.tmp"), None);
    }

    #[test]
    fn plan_scanner_covers_script_and_checks() {
        use crate::domain::Access;
        use crate::plan::TaskSpec;

        let mut script = TaskSpec::new("s", "dev", Access::Read);
        script.kind = TaskKind::Script {
            body: "rm -rf x".into(),
            timeout_secs: 10,
            outputs: Vec::new(),
        };
        let mut check = TaskSpec::new("c", "dev", Access::Read);
        check.checks.push(crate::plan::CheckSpec {
            check_id: "c".into(),
            command: "sudo true".into(),
            timeout_secs: 10,
            env_whitelist: None,
        });
        let plan = Plan {
            objective: "o".into(),
            workflow: "w".into(),
            workflow_version: 1,
            tasks: vec![script, check],
            max_parallel: 1,
        };
        let hits = scan_plan(&plan);
        let rules: Vec<_> = hits.iter().map(|hit| hit.rule).collect();
        assert!(rules.contains(&"rm-rf"), "{rules:?}");
        assert!(rules.contains(&"sudo"), "{rules:?}");
    }

    #[test]
    fn annotation_appends_rule_name_on_hit_lines() {
        let text = "{\n  \"command\": \"rm -rf /tmp/x\",\n  \"command\": \"true\"\n}\n";
        let annotated = annotate_plan_text(text);
        assert!(
            annotated.contains("rm -rf /tmp/x\", ⚠ rm-rf"),
            "{annotated}"
        );
        assert!(annotated.contains("\"true\"\n"), "{annotated}");
    }
}
