//! 项目检查配置（M14' D9）：批准时读取并冻结，执行期不重新读工作区。
//!
//! `checks.cfg` 是 JSON：`test`/`lint`/`build` 命令 + `env` 白名单 +
//! `dangerous` 危险命令标注。命令与 `--plan` 走同一道风险关卡；加载不到时不
//! 默认 Cargo（由上层先询问用户），而是返回 `None` 留待显式补齐。

use crate::store::sha256_hex;
use std::path::Path;

#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ChecksConfig {
    pub test: Option<String>,
    pub lint: Option<String>,
    pub build: Option<String>,
    #[serde(default)]
    pub env: Vec<String>,
    #[serde(default)]
    pub dangerous: Vec<String>,
}

impl ChecksConfig {
    /// 非空命令的 (阶段, 命令) 列表，供风险关卡与执行使用。
    pub fn commands(&self) -> Vec<(&'static str, &str)> {
        let mut out = Vec::new();
        if let Some(command) = self.test.as_deref().filter(|c| !c.trim().is_empty()) {
            out.push(("test", command));
        }
        if let Some(command) = self.lint.as_deref().filter(|c| !c.trim().is_empty()) {
            out.push(("lint", command));
        }
        if let Some(command) = self.build.as_deref().filter(|c| !c.trim().is_empty()) {
            out.push(("build", command));
        }
        out
    }

    /// 稳定 hash：冻结后下次启动用它判定配置是否被改动。
    pub fn hash(&self) -> String {
        sha256_hex(serde_json::to_vec(self).unwrap_or_default().as_slice())
    }

    /// 风险关卡：任一非空命令命中内置规则或用户 `dangerous` 子串时返回
    /// `(阶段, 命令, 命中说明)`。命中说明直接进错误信息，供模型/用户确认。
    pub fn scan_dangerous(&self) -> Option<(&'static str, &str, String)> {
        for (phase, command) in self.commands() {
            if let Some((rule, detail)) = crate::risk::scan_command(command) {
                return Some((phase, command, format!("命中内置规则 {rule}（{detail}）")));
            }
            for banned in &self.dangerous {
                if !banned.trim().is_empty() && command.contains(banned) {
                    return Some((phase, command, format!("命中 dangerous 列表「{banned}」")));
                }
            }
        }
        None
    }
}

/// 读取并解析 `workspace/checks.cfg`。文件不存在返回 `Ok(None)`（不默认 Cargo），
/// 存在但 JSON 不合法返回错误（带原文，便于用户确认）。
pub fn load(workspace: &Path) -> Result<Option<ChecksConfig>, String> {
    let path = workspace.join("checks.cfg");
    let text = match std::fs::read_to_string(&path) {
        Ok(text) => text,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(format!("无法读取 {}: {error}", path.display())),
    };
    let config: ChecksConfig = serde_json::from_str(&text)
        .map_err(|error| format!("checks.cfg JSON 不合法（{}）: {error}", path.display()))?;
    Ok(Some(config))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn loads_and_hashes_checks_config() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("checks.cfg"),
            r#"{"test":"npm test","lint":"npm run lint","env":["PATH=/bin"]}"#,
        )
        .unwrap();
        let config = load(dir.path()).unwrap().unwrap();
        assert_eq!(config.test.as_deref(), Some("npm test"));
        assert_eq!(config.lint.as_deref(), Some("npm run lint"));
        assert_eq!(config.build, None);
        assert_eq!(config.env, vec!["PATH=/bin".to_string()]);
        assert!(!config.hash().is_empty());
    }

    #[test]
    fn missing_config_is_none_instead_of_cargo_default() {
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(load(dir.path()).unwrap(), None);
    }

    #[test]
    fn invalid_json_is_an_error_with_path() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("checks.cfg"), "{not json").unwrap();
        let error = load(dir.path()).unwrap_err();
        assert!(error.contains("checks.cfg"), "{error}");
    }

    #[test]
    fn scan_dangerous_hits_builtin_rule() {
        let config = ChecksConfig {
            test: Some("cargo test".into()),
            lint: Some("rm -rf /tmp/out".into()),
            build: None,
            env: Vec::new(),
            dangerous: Vec::new(),
        };
        let (phase, command, hit) = config.scan_dangerous().unwrap();
        assert_eq!(phase, "lint");
        assert_eq!(command, "rm -rf /tmp/out");
        assert!(hit.contains("rm-rf"), "{hit}");
    }

    #[test]
    fn scan_dangerous_hits_user_banned_substring() {
        let config = ChecksConfig {
            test: Some("npm run evil-magic".into()),
            lint: None,
            build: None,
            env: Vec::new(),
            dangerous: vec!["evil-magic".into()],
        };
        let (phase, command, hit) = config.scan_dangerous().unwrap();
        assert_eq!(phase, "test");
        assert_eq!(command, "npm run evil-magic");
        assert!(hit.contains("evil-magic"), "{hit}");
    }
}
