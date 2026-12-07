//! 执行过程事件：把 Agent 的原始协议翻译成用户看得懂的"正在做什么"。
//!
//! 设计要点（对应"看不懂的命令"问题）：
//! - 每条事件同时带**机器字段**（原始命令、退出码）和**人读摘要**（`summary`）。
//! - 摘要由确定性规则生成，不调用模型；不同 Agent 的方言差异收敛在各自的 parser 里。
//! - 原始行必须能落盘重放，UI 断线后按 `seq` 补齐。

use serde::{Deserialize, Serialize};

pub mod claude;
pub mod claude_exec;
pub mod codex;
pub mod codex_exec;

pub use codex_exec::{CollectingSink, NoopSink, ProcessSink};

#[cfg(test)]
pub(crate) mod test_process {
    use std::os::unix::fs::PermissionsExt;
    use std::path::{Path, PathBuf};
    use std::time::{Duration, Instant};

    /// 写一个忽略参数、可驻留的 shell helper。生产参数会被 `$@` 之前的脚本直接忽略。
    pub(crate) fn script(dir: &Path, name: &str, body: &str) -> PathBuf {
        let path = dir.join(name);
        std::fs::write(&path, format!("#!/bin/sh\n{body}\n")).unwrap();
        let mut permissions = std::fs::metadata(&path).unwrap().permissions();
        permissions.set_mode(0o755);
        std::fs::set_permissions(&path, permissions).unwrap();
        path
    }

    pub(crate) fn read_pid(path: &Path) -> Option<u32> {
        std::fs::read_to_string(path)
            .ok()
            .and_then(|text| text.trim().parse().ok())
    }

    pub(crate) fn wait_pid(path: &Path, timeout: Duration) -> Option<u32> {
        let started = Instant::now();
        while started.elapsed() < timeout {
            if let Some(pid) = read_pid(path) {
                return Some(pid);
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        None
    }

    pub(crate) fn alive(pid: u32) -> bool {
        extern "C" {
            fn kill(pid: i32, sig: i32) -> i32;
        }
        let result = unsafe { kill(pid as i32, 0) };
        if result == 0 {
            return true;
        }
        std::io::Error::last_os_error().raw_os_error() == Some(1) // EPERM：仍存在
    }

    pub(crate) fn wait_dead(pid: u32, timeout: Duration) -> bool {
        let started = Instant::now();
        while started.elapsed() < timeout {
            if !alive(pid) {
                return true;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        !alive(pid)
    }

    pub(crate) fn kill_pid(pid: u32) {
        extern "C" {
            fn kill(pid: i32, sig: i32) -> i32;
        }
        unsafe {
            kill(pid as i32, 15);
            kill(pid as i32, 9);
        }
    }

    pub(crate) fn kill_group(pid: u32) {
        extern "C" {
            fn kill(pid: i32, sig: i32) -> i32;
        }
        unsafe {
            kill(-(pid as i32), 15);
            kill(-(pid as i32), 9);
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Activity {
    /// 会话/线程已建立。
    SessionStarted,
    /// 一轮开始。
    TurnStarted,
    /// 读取文件或检查状态。
    Reading,
    /// 运行命令。
    RunningCommand,
    /// 修改文件。
    Editing,
    /// 调用外部工具。
    CallingTool,
    /// Agent 在推理（低频汇报，不逐 token 刷屏）。
    Thinking,
    /// Agent 在输出面向用户的文字。
    Responding,
    /// 一轮结束。
    TurnFinished,
    /// 无法归类的原始事件（保留原文，不丢弃）。
    Other,
}

impl Activity {
    /// 面向用户的一句话说明，不含参数细节。
    pub fn label(self) -> &'static str {
        match self {
            Activity::SessionStarted => "会话已建立",
            Activity::TurnStarted => "开始处理任务",
            Activity::Reading => "阅读代码",
            Activity::RunningCommand => "运行命令",
            Activity::Editing => "修改文件",
            Activity::CallingTool => "调用工具",
            Activity::Thinking => "思考中",
            Activity::Responding => "整理结论",
            Activity::TurnFinished => "本轮结束",
            Activity::Other => "执行中",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ProcessEvent {
    /// 在本次执行内单调递增，用于 UI 断线补齐与排序。
    pub seq: u64,
    pub activity: Activity,
    /// 给人看的一句话。
    pub summary: String,
    /// 给机器看的结构化细节；UI 默认折叠，点开才显示。
    pub detail: Option<serde_json::Value>,
}

impl ProcessEvent {
    pub fn new(seq: u64, activity: Activity, summary: impl Into<String>) -> Self {
        Self {
            seq,
            activity,
            summary: summary.into(),
            detail: None,
        }
    }

    pub fn with_detail(mut self, detail: serde_json::Value) -> Self {
        self.detail = Some(detail);
        self
    }
}

/// 一次执行结束后能用于门禁的事实，全部来自真实过程事件，而不是模型自述。
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct ExecFacts {
    /// Agent 最终回复文本。
    pub final_message: Option<String>,
    /// 执行过的命令：命令串、退出码、是否失败。
    pub commands: Vec<CommandFact>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CommandFact {
    pub command: String,
    pub exit_code: Option<i32>,
}

impl ExecFacts {
    pub fn failed_commands(&self) -> Vec<&CommandFact> {
        self.commands
            .iter()
            .filter(|c| c.exit_code.is_some_and(|code| code != 0))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_activity_has_a_generic_label() {
        for a in [
            Activity::SessionStarted,
            Activity::TurnStarted,
            Activity::Reading,
            Activity::RunningCommand,
            Activity::Editing,
            Activity::CallingTool,
            Activity::Responding,
            Activity::TurnFinished,
            Activity::Other,
        ] {
            assert!(!a.label().is_empty(), "{a:?} 缺少人读标签");
        }
    }

    #[test]
    fn failed_commands_are_selectable() {
        let facts = ExecFacts {
            final_message: None,
            commands: vec![
                CommandFact {
                    command: "ls".into(),
                    exit_code: Some(0),
                },
                CommandFact {
                    command: "false".into(),
                    exit_code: Some(1),
                },
            ],
        };
        assert_eq!(facts.failed_commands().len(), 1);
    }
}
