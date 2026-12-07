//! Claude Code `-p --output-format stream-json` 适配器。
//!
//! 事件形状来自真实录制的 fixture（`tests/fixtures/claude-stream-json.jsonl`，已脱敏）。
//! 与 Codex 的差异全部收敛在本文件：`ProcessEvent` / `Activity` 不变，
//! 这正是验证抽象是否通用的方式。

use super::{Activity, CommandFact, ExecFacts, ProcessEvent};
use serde_json::Value;

#[derive(Debug)]
pub struct ClaudeStreamParser {
    seq: u64,
    facts: ExecFacts,
    /// 工具调用 id → 工具名，用于把 `tool_result` 关联回原调用。
    tool_names: std::collections::BTreeMap<String, String>,
    commands: std::collections::BTreeMap<String, String>,
    /// 上次汇报时的 token 桶（每 500 一个桶）。`-1` 表示尚未汇报过，
    /// 保证第一条计数一定会显示出来。
    last_reported_bucket: i64,
}

impl Default for ClaudeStreamParser {
    fn default() -> Self {
        Self {
            seq: 0,
            facts: ExecFacts::default(),
            tool_names: Default::default(),
            commands: Default::default(),
            last_reported_bucket: -1,
        }
    }
}

impl ClaudeStreamParser {
    pub fn new() -> Self {
        Self::default()
    }

    /// 解析一行；返回 `None` 表示该行不产生任何可见事件
    /// （空行、非 JSON、或被聚合掉的噪声）。
    pub fn push_line(&mut self, line: &str) -> Option<ProcessEvent> {
        let line = line.trim();
        if line.is_empty() {
            return None;
        }
        let value: Value = serde_json::from_str(line).ok()?;
        let event = self.push_event(value);
        if event.summary.is_empty() {
            return None;
        }
        Some(event)
    }

    pub fn push_event(&mut self, value: Value) -> ProcessEvent {
        self.seq += 1;
        let seq = self.seq;
        let kind = value.get("type").and_then(Value::as_str).unwrap_or("");
        let subtype = value.get("subtype").and_then(Value::as_str).unwrap_or("");

        match (kind, subtype) {
            ("system", "init") => ProcessEvent::new(seq, Activity::SessionStarted, "会话已建立")
                .with_detail(serde_json::json!({
                    "cwd": value.get("cwd"),
                    "model": value.get("model"),
                })),
            // 思维 token 计数是噪声：每 500 token 才输出一行，
            // 否则一次运行会被上百条"思考中"淹没，真正动作反而看不见。
            ("system", "thinking_tokens") => {
                let tokens = value
                    .get("estimated_tokens")
                    .and_then(Value::as_i64)
                    .unwrap_or(0);
                let bucket = tokens / 500;
                if bucket == self.last_reported_bucket {
                    // 同一桶内：吞掉，不产生事件（用空摘要由 push_line 过滤）。
                    return ProcessEvent::new(seq, Activity::Other, String::new());
                }
                self.last_reported_bucket = bucket;
                ProcessEvent::new(
                    seq,
                    Activity::Thinking,
                    format!("思考中（约 {tokens} tokens）"),
                )
            }
            // 钩子、权限检查、任务进度等内部机制事件对用户无意义：
            // 静默处理，但仍保留在原始行日志里以便排障。
            ("system", "hook_started")
            | ("system", "hook_response")
            | ("system", "permission_check_status")
            | ("system", "task_started")
            | ("system", "task_progress")
            | ("system", "task_notification")
            | ("system", "tool_progress") => ProcessEvent::new(seq, Activity::Other, String::new()),
            ("assistant", _) => self.assistant_event(seq, value),
            ("user", _) => self.user_event(seq, value),
            // 工具进度不是动作本身，静默。
            ("tool_progress", _) => ProcessEvent::new(seq, Activity::Other, String::new()),
            ("result", _) => {
                let ok = subtype == "success";
                if let Some(text) = value.get("result").and_then(Value::as_str) {
                    self.facts.final_message = Some(text.to_string());
                }
                let cost = value.get("total_cost_usd").and_then(Value::as_f64);
                ProcessEvent::new(
                    seq,
                    Activity::TurnFinished,
                    if ok {
                        "本轮结束"
                    } else {
                        "本轮异常结束"
                    },
                )
                .with_detail(serde_json::json!({
                    "subtype": subtype,
                    "cost_usd": cost,
                    "usage": value.get("usage"),
                }))
            }
            _ => ProcessEvent::new(seq, Activity::Other, format!("原始事件: {kind}/{subtype}"))
                .with_detail(value),
        }
    }

    fn assistant_event(&mut self, seq: u64, value: Value) -> ProcessEvent {
        let blocks = value
            .pointer("/message/content")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();

        // 一条 assistant 消息可能包含 thinking + tool_use + text，
        // 取其中"信息量最大"的一段作为这条事件的展示，细节保留全文。
        let mut activity = Activity::Responding;
        let mut summary = String::new();

        for block in &blocks {
            match block.get("type").and_then(Value::as_str) {
                Some("tool_use") => {
                    let name = block.get("name").and_then(Value::as_str).unwrap_or("工具");
                    if let (Some(id), true) = (block.get("id").and_then(Value::as_str), true) {
                        self.tool_names.insert(id.to_string(), name.to_string());
                        if name == "Bash" {
                            if let Some(command) =
                                block.pointer("/input/command").and_then(Value::as_str)
                            {
                                self.commands.insert(id.to_string(), command.to_string());
                            }
                        }
                    }
                    let input = block.get("input").cloned().unwrap_or(Value::Null);
                    let (act, text) = describe_tool(name, &input);
                    activity = act;
                    summary = text;
                }
                Some("text") => {
                    let text = block.get("text").and_then(Value::as_str).unwrap_or("");
                    if !text.trim().is_empty() {
                        activity = Activity::Responding;
                        summary = format!("整理结论: {}", first_line(text, 60));
                    }
                }
                Some("thinking") if summary.is_empty() => {
                    let t = block.get("thinking").and_then(Value::as_str).unwrap_or("");
                    summary = format!("思考: {}", first_line(t, 60));
                }
                Some("thinking") => {}
                _ => {}
            }
        }

        if summary.is_empty() {
            summary = "处理中".to_string();
        }
        ProcessEvent::new(seq, activity, summary)
            .with_detail(serde_json::json!({ "content": blocks }))
    }

    fn user_event(&mut self, seq: u64, value: Value) -> ProcessEvent {
        let blocks = value
            .pointer("/message/content")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();

        for block in &blocks {
            if block.get("type").and_then(Value::as_str) != Some("tool_result") {
                continue;
            }
            let id = block
                .get("tool_use_id")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            let name = self
                .tool_names
                .get(&id)
                .cloned()
                .unwrap_or_else(|| "工具".to_string());
            let is_error = block
                .get("is_error")
                .and_then(Value::as_bool)
                .unwrap_or(false);

            // 命令类结果记进事实，供门禁使用。
            if name == "Bash" {
                let text = block_text(block);
                self.facts.commands.push(CommandFact {
                    command: self.commands.get(&id).cloned().unwrap_or(text.clone()),
                    exit_code: Some(if is_error { 1 } else { 0 }),
                });
            }

            let (act, label) = match name.as_str() {
                "Read" => (Activity::Reading, "读取完成"),
                "Bash" => (Activity::RunningCommand, "命令完成"),
                "Edit" | "Write" | "NotebookEdit" => (Activity::Editing, "修改完成"),
                _ => (Activity::CallingTool, "工具返回"),
            };
            return ProcessEvent::new(
                seq,
                act,
                format!("{label}{}", if is_error { " · 失败" } else { "" }),
            )
            .with_detail(serde_json::json!({
                "tool": name,
                "is_error": is_error,
                "content": block.get("content"),
            }));
        }

        ProcessEvent::new(seq, Activity::Other, "收到工具结果").with_detail(value)
    }

    pub fn finish(self) -> ExecFacts {
        self.facts
    }

    pub fn facts(&self) -> &ExecFacts {
        &self.facts
    }
}

/// 工具名 + 入参 → (活动分类, 人读摘要)。这是"命令看不懂"问题的核心映射。
fn describe_tool(name: &str, input: &Value) -> (Activity, String) {
    match name {
        "Read" => {
            let path = input
                .get("file_path")
                .and_then(Value::as_str)
                .unwrap_or("文件");
            (Activity::Reading, format!("阅读 {path}"))
        }
        "Bash" => {
            let cmd = input.get("command").and_then(Value::as_str).unwrap_or("");
            let shown = first_line(cmd, 70);
            (
                super::codex::classify_command_for_claude(cmd),
                format!("运行命令: {shown}"),
            )
        }
        "Edit" | "Write" | "NotebookEdit" => {
            let path = input
                .get("file_path")
                .and_then(Value::as_str)
                .unwrap_or("文件");
            (Activity::Editing, format!("修改 {path}"))
        }
        "Grep" => {
            let pat = input.get("pattern").and_then(Value::as_str).unwrap_or("");
            (Activity::Reading, format!("搜索代码: {pat}"))
        }
        "Glob" => {
            let pat = input.get("pattern").and_then(Value::as_str).unwrap_or("");
            (Activity::Reading, format!("查找文件: {pat}"))
        }
        "Task" => {
            let desc = input
                .get("description")
                .and_then(Value::as_str)
                .unwrap_or("子任务");
            (Activity::CallingTool, format!("委派子任务: {desc}"))
        }
        other => (Activity::CallingTool, format!("调用 {other}")),
    }
}

fn block_text(block: &Value) -> String {
    match block.get("content") {
        Some(Value::String(s)) => s.clone(),
        Some(Value::Array(items)) => items
            .iter()
            .filter_map(|i| i.get("text").and_then(Value::as_str))
            .collect::<Vec<_>>()
            .join("\n"),
        _ => String::new(),
    }
}

fn first_line(text: &str, max_chars: usize) -> String {
    let line = text.lines().next().unwrap_or("").trim();
    if line.chars().count() <= max_chars {
        line.to_string()
    } else {
        let cut: String = line.chars().take(max_chars).collect();
        format!("{cut}…")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const FIXTURE: &str = include_str!("../../tests/fixtures/claude-stream-json.jsonl");

    fn parse_all(input: &str) -> (Vec<ProcessEvent>, ExecFacts) {
        let mut p = ClaudeStreamParser::new();
        let mut events = Vec::new();
        for line in input.lines() {
            if let Some(e) = p.push_line(line) {
                events.push(e);
            }
        }
        let facts = p.finish();
        (events, facts)
    }

    /// E4-1：录制回放，关键事件都在，序号严格递增。
    ///
    /// 注意：`thinking_tokens` 被按 500 token 聚合，属**有意丢弃**，
    /// 因此事件数会少于原始行数；但序号仍单调递增、不重复。
    #[test]
    fn parses_recorded_claude_session() {
        let lines = FIXTURE.lines().filter(|l| !l.trim().is_empty()).count();
        let (events, _) = parse_all(FIXTURE);
        assert!(!events.is_empty());
        assert!(events.len() <= lines, "不应凭空多出事件");
        let seqs: Vec<u64> = events.iter().map(|e| e.seq).collect();
        assert!(
            seqs.windows(2).all(|w| w[0] < w[1]),
            "序号必须严格递增: {seqs:?}"
        );
        // 关键动作不能被聚合掉
        assert!(events.iter().any(|e| e.activity == Activity::Reading));
        assert!(events.iter().any(|e| e.activity == Activity::Responding));
    }

    /// E4-2：tool_use 映射到正确 Activity。
    #[test]
    fn tool_use_maps_to_activity() {
        let (events, _) = parse_all(FIXTURE);
        let reading = events
            .iter()
            .find(|e| e.activity == Activity::Reading)
            .expect("应识别出读取动作");
        assert!(reading.summary.contains("阅读"), "{}", reading.summary);
        assert!(reading.summary.contains("b.txt"), "{}", reading.summary);
    }

    /// 会话建立与结束都要有明确事件。
    ///
    /// 注意：真实录制里第一条是 hook 事件，不是 init；这里断言"存在"而不是"第一条"。
    #[test]
    fn session_start_and_finish_are_reported() {
        let (events, facts) = parse_all(FIXTURE);
        assert!(
            events
                .iter()
                .any(|e| e.activity == Activity::SessionStarted),
            "应出现会话建立事件: {:?}",
            events.iter().map(|e| e.activity).collect::<Vec<_>>()
        );
        assert_eq!(
            events.last().unwrap().activity,
            Activity::TurnFinished,
            "{:?}",
            events.last()
        );
        let msg = facts.final_message.expect("应捕获最终回复");
        assert!(msg.contains("hello from claude probe"), "{msg}");
    }

    /// tool_result 关联回原工具名，失败时标出。
    #[test]
    fn tool_result_links_back_to_tool_name() {
        let mut p = ClaudeStreamParser::new();
        p.push_line(
            r#"{"type":"assistant","message":{"content":[{"type":"tool_use","id":"t1","name":"Edit","input":{"file_path":"x.rs"}}]}}"#,
        );
        let ev = p
            .push_line(
                r#"{"type":"user","message":{"content":[{"type":"tool_result","tool_use_id":"t1","is_error":true,"content":"boom"}]}}"#,
            )
            .unwrap();
        assert_eq!(ev.activity, Activity::Editing);
        assert!(ev.summary.contains("失败"), "{}", ev.summary);
    }

    /// Bash 结果进入事实，供门禁使用。
    #[test]
    fn bash_result_produces_command_fact() {
        let mut p = ClaudeStreamParser::new();
        p.push_line(
            r#"{"type":"assistant","message":{"content":[{"type":"tool_use","id":"b1","name":"Bash","input":{"command":"cargo test"}}]}}"#,
        );
        p.push_line(
            r#"{"type":"user","message":{"content":[{"type":"tool_result","tool_use_id":"b1","is_error":false,"content":"ok"}]}}"#,
        );
        let facts = p.finish();
        assert_eq!(facts.commands.len(), 1);
        assert_eq!(facts.commands[0].exit_code, Some(0));
    }

    /// 未知事件保留原文。
    #[test]
    fn unknown_event_preserves_detail() {
        let (events, _) = parse_all(r#"{"type":"future.thing","x":1}"#);
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].activity, Activity::Other);
        assert!(events[0].detail.is_some());
    }

    /// 噪声事件不能被误判为关键动作。
    #[test]
    fn thinking_tokens_are_aggregated_not_spamming() {
        let mut p = ClaudeStreamParser::new();
        let mut visible = 0;
        // 100 条连续 token 计数，总数才 100：仍应只报一条。
        for i in 1..=100 {
            let line = format!(
                r#"{{"type":"system","subtype":"thinking_tokens","estimated_tokens":{i}}}"#
            );
            if p.push_line(&line).is_some() {
                visible += 1;
            }
        }
        assert_eq!(visible, 1, "同一桶内应只输出一条，实际 {visible}");

        // 跨桶（>500）后应再输出一条。
        let mut p2 = ClaudeStreamParser::new();
        assert!(p2
            .push_line(r#"{"type":"system","subtype":"thinking_tokens","estimated_tokens":10}"#)
            .is_some());
        assert!(p2
            .push_line(r#"{"type":"system","subtype":"thinking_tokens","estimated_tokens":600}"#)
            .is_some());
        assert!(p2
            .push_line(r#"{"type":"system","subtype":"thinking_tokens","estimated_tokens":700}"#)
            .is_none());
    }

    /// 内部机制事件（钩子/权限检查/进度）不该出现在用户视图里。
    #[test]
    fn internal_system_events_are_silent() {
        let mut p = ClaudeStreamParser::new();
        for subtype in [
            "hook_started",
            "hook_response",
            "permission_check_status",
            "task_started",
            "task_progress",
        ] {
            let line = format!(r#"{{"type":"system","subtype":"{subtype}"}}"#);
            assert!(p.push_line(&line).is_none(), "{subtype} 不应产生可见事件");
        }
        // 但真正的会话建立仍然可见。
        assert!(p
            .push_line(r#"{"type":"system","subtype":"init","cwd":"/tmp"}"#)
            .is_some());
    }

    #[test]
    fn non_json_lines_are_ignored() {
        let mut p = ClaudeStreamParser::new();
        assert!(p.push_line("garbage").is_none());
        assert!(p.push_line("").is_none());
    }
}
