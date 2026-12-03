//! Codex `exec --json` 适配器。
//!
//! 只是把 Codex 的 JSONL 事件翻译成 [`ProcessEvent`]，不做任何调度决策。
//! 事件形状来自真实运行录制（`tests/fixtures/codex-exec-read-file.jsonl`），
//! 不是从文档猜的。

use super::{Activity, CommandFact, ExecFacts, ProcessEvent};
use serde_json::Value;

/// 有状态的解析器：逐行喂入 JSONL，累积过程事件与执行事实。
#[derive(Debug, Default)]
pub struct CodexJsonParser {
    seq: u64,
    facts: ExecFacts,
    /// 同一次命令的 started/completed 用 item id 关联，避免重复计数。
    pending: std::collections::BTreeSet<String>,
}

impl CodexJsonParser {
    pub fn new() -> Self {
        Self::default()
    }

    /// 解析一行；非 JSON 行返回空（由调用方决定是否记录原始文本）。
    pub fn push_line(&mut self, line: &str) -> Option<ProcessEvent> {
        let line = line.trim();
        if line.is_empty() {
            return None;
        }
        let value: Value = serde_json::from_str(line).ok()?;
        Some(self.push_event(value))
    }

    pub fn push_event(&mut self, value: Value) -> ProcessEvent {
        self.seq += 1;
        let seq = self.seq;
        let kind = value.get("type").and_then(Value::as_str).unwrap_or("");

        match kind {
            "thread.started" => ProcessEvent::new(seq, Activity::SessionStarted, "会话已建立")
                .with_detail(value.clone()),
            "turn.started" => ProcessEvent::new(seq, Activity::TurnStarted, "开始处理任务"),
            "turn.completed" => {
                let usage = value.get("usage").cloned().unwrap_or(Value::Null);
                ProcessEvent::new(seq, Activity::TurnFinished, "本轮结束").with_detail(usage)
            }
            k if k == "item.started" || k == "item.completed" => {
                let item = value.get("item").cloned().unwrap_or(Value::Null);
                self.item_event(seq, k == "item.completed", item)
            }
            _ => ProcessEvent::new(seq, Activity::Other, format!("原始事件: {kind}"))
                .with_detail(value),
        }
    }

    fn item_event(&mut self, seq: u64, completed: bool, item: Value) -> ProcessEvent {
        let item_type = item
            .get("type")
            .and_then(Value::as_str)
            .unwrap_or("unknown");
        let id = item
            .get("id")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();

        match item_type {
            "command_execution" => {
                let command = item
                    .get("command")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_string();
                let exit_code = item
                    .get("exit_code")
                    .and_then(Value::as_i64)
                    .map(|v| v as i32);
                let activity = classify_command(&command);

                if completed {
                    self.facts.commands.push(CommandFact {
                        command: command.clone(),
                        exit_code,
                    });
                    let (summary, ok) = match exit_code {
                        Some(0) => (format!("{} · 完成", activity.label()), true),
                        Some(code) => (format!("{} · 退出码 {code}", activity.label()), false),
                        None => (format!("{} · 结果未知", activity.label()), true),
                    };
                    let _ = ok;
                    ProcessEvent::new(seq, activity, summary).with_detail(serde_json::json!({
                        "command": command,
                        "exit_code": exit_code,
                        "output": item.get("aggregated_output").cloned().unwrap_or(Value::Null),
                    }))
                } else {
                    self.pending.insert(id);
                    ProcessEvent::new(seq, activity, format!("{}…", activity.label()))
                        .with_detail(serde_json::json!({ "command": command }))
                }
            }
            "agent_message" => {
                let text = item
                    .get("text")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_string();
                if completed {
                    self.facts.final_message = Some(text.clone());
                }
                let preview = first_line(&text, 60);
                ProcessEvent::new(seq, Activity::Responding, format!("整理结论: {preview}"))
                    .with_detail(serde_json::json!({ "text": text }))
            }
            "file_change" => {
                let path = item
                    .pointer("/changes/0/path")
                    .and_then(Value::as_str)
                    .unwrap_or("文件");
                ProcessEvent::new(seq, Activity::Editing, format!("修改 {path}"))
                    .with_detail(item.clone())
            }
            "mcp_tool_call" => {
                let tool = item.get("tool").and_then(Value::as_str).unwrap_or("工具");
                ProcessEvent::new(seq, Activity::CallingTool, format!("调用 {tool}"))
                    .with_detail(item.clone())
            }
            "reasoning" => {
                let text = item.get("text").and_then(Value::as_str).unwrap_or("");
                ProcessEvent::new(
                    seq,
                    Activity::Other,
                    format!("思考: {}", first_line(text, 60)),
                )
                .with_detail(item.clone())
            }
            other => ProcessEvent::new(seq, Activity::Other, format!("其他活动: {other}"))
                .with_detail(item.clone()),
        }
    }

    /// 取走累积的执行事实（结束后调用）。
    pub fn finish(self) -> ExecFacts {
        self.facts
    }

    pub fn facts(&self) -> &ExecFacts {
        &self.facts
    }
}

/// 剥离 `bash -lc '...'` 外壳，让摘要显示真正执行的命令。
pub fn unwrap_shell(command: &str) -> &str {
    let trimmed = command.trim();
    for prefix in [
        "/usr/bin/bash -lc ",
        "/bin/bash -lc ",
        "bash -lc ",
        "/bin/sh -c ",
        "sh -c ",
    ] {
        if let Some(rest) = trimmed.strip_prefix(prefix) {
            return rest.trim_matches(|c| c == '\'' || c == '"');
        }
    }
    trimmed
}

/// 只读动词 → 归类为"阅读"，写入动词 → "修改"，其余按普通命令。
pub fn classify_command(command: &str) -> Activity {
    let inner = unwrap_shell(command);
    let first_word = inner.split_whitespace().next().unwrap_or("");
    let verb = first_word.rsplit('/').next().unwrap_or(first_word);
    match verb {
        "cat" | "head" | "tail" | "ls" | "rg" | "grep" | "find" | "wc" | "file" | "stat"
        | "tree" | "diff" => Activity::Reading,
        "rm" | "mv" | "cp" | "mkdir" | "touch" | "tee" | "chmod" | "chown" => Activity::Editing,
        "git" => match inner.split_whitespace().nth(1) {
            Some("status") | Some("diff") | Some("log") | Some("show") => Activity::Reading,
            Some("add") | Some("commit") | Some("checkout") | Some("reset") => Activity::Editing,
            _ => Activity::RunningCommand,
        },
        _ => Activity::RunningCommand,
    }
}

/// 供其他方言复用：命令 → 活动分类。
pub fn classify_command_for_claude(command: &str) -> Activity {
    classify_command(command)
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

    const FIXTURE: &str = include_str!("../../tests/fixtures/codex-exec-read-file.jsonl");

    fn parse_all(input: &str) -> (Vec<ProcessEvent>, ExecFacts) {
        let mut p = CodexJsonParser::new();
        let mut events = Vec::new();
        for line in input.lines() {
            if let Some(e) = p.push_line(line) {
                events.push(e);
            }
        }
        let facts = p.finish();
        (events, facts)
    }

    #[test]
    fn parses_recorded_real_session() {
        let (events, _facts) = parse_all(FIXTURE);

        // 六条原始事件都要有对应输出，不能丢弃。
        assert_eq!(events.len(), 6, "事件丢失: {events:#?}");

        let activities: Vec<Activity> = events.iter().map(|e| e.activity).collect();
        assert_eq!(activities[0], Activity::SessionStarted);
        assert_eq!(activities[1], Activity::TurnStarted);
        // cat a.txt 应被识别为"阅读"，而不是泛泛的"运行命令"
        assert_eq!(activities[2], Activity::Reading, "{:?}", events[2]);
        assert_eq!(activities[3], Activity::Reading);
        assert_eq!(activities[4], Activity::Responding);
        assert_eq!(activities[5], Activity::TurnFinished);
    }

    #[test]
    fn sequence_is_monotonic_and_gapless() {
        let (events, _) = parse_all(FIXTURE);
        let seqs: Vec<u64> = events.iter().map(|e| e.seq).collect();
        assert_eq!(seqs, (1..=6).collect::<Vec<_>>());
    }

    #[test]
    fn facts_capture_command_and_exit_code() {
        let (_, facts) = parse_all(FIXTURE);
        assert_eq!(
            facts.commands.len(),
            1,
            "命令应只记一次: {:?}",
            facts.commands
        );
        assert_eq!(facts.commands[0].exit_code, Some(0));
        assert!(facts.failed_commands().is_empty());
        let msg = facts.final_message.expect("应捕获最终回复");
        assert!(msg.contains("hello"), "{msg}");
    }

    #[test]
    fn failed_command_is_reported_in_summary_and_facts() {
        let line = r#"{"type":"item.completed","item":{"id":"x","type":"command_execution","command":"/usr/bin/bash -lc 'exit 3'","aggregated_output":"","exit_code":3,"status":"completed"}}"#;
        let (events, facts) = parse_all(line);
        assert_eq!(events.len(), 1);
        assert!(
            events[0].summary.contains("退出码 3"),
            "{}",
            events[0].summary
        );
        assert_eq!(facts.failed_commands().len(), 1);
    }

    #[test]
    fn unknown_event_is_preserved_not_dropped() {
        let (events, _) = parse_all(r#"{"type":"some.future.event","payload":{"a":1}}"#);
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].activity, Activity::Other);
        assert!(events[0].detail.is_some(), "未知事件必须保留原始内容");
    }

    #[test]
    fn non_json_line_is_ignored_safely() {
        let mut p = CodexJsonParser::new();
        assert!(p.push_line("not json at all").is_none());
        assert!(p.push_line("").is_none());
        assert!(p.push_line("   ").is_none());
    }

    #[test]
    fn shell_wrapper_is_stripped_from_summary_source() {
        assert_eq!(
            unwrap_shell("/usr/bin/bash -lc 'rg TODO src'"),
            "rg TODO src"
        );
        assert_eq!(unwrap_shell("git status"), "git status");
    }

    #[test]
    fn command_classification_covers_read_write_and_git() {
        assert_eq!(
            classify_command("/usr/bin/bash -lc 'cat a.txt'"),
            Activity::Reading
        );
        assert_eq!(classify_command("rm -rf build"), Activity::Editing);
        assert_eq!(classify_command("git diff"), Activity::Reading);
        assert_eq!(classify_command("git commit -m x"), Activity::Editing);
        assert_eq!(classify_command("cargo test"), Activity::RunningCommand);
    }

    #[test]
    fn started_and_completed_do_not_double_count_commands() {
        let input = r#"{"type":"item.started","item":{"id":"i0","type":"command_execution","command":"ls","exit_code":null,"status":"in_progress"}}
{"type":"item.completed","item":{"id":"i0","type":"command_execution","command":"ls","exit_code":0,"status":"completed"}}"#;
        let (events, facts) = parse_all(input);
        assert_eq!(events.len(), 2);
        assert_eq!(facts.commands.len(), 1, "同一命令不应重复计入事实");
    }

    #[test]
    fn long_message_preview_is_truncated() {
        let long = "x".repeat(200);
        let line = format!(
            r#"{{"type":"item.completed","item":{{"id":"m","type":"agent_message","text":"{long}"}}}}"#
        );
        let (events, _) = parse_all(&line);
        assert!(
            events[0].summary.chars().count() < 100,
            "{}",
            events[0].summary
        );
    }
}
