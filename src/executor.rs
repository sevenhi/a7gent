//! 执行器抽象 + 确定性假执行器。
//!
//! 真实 Runtime（ACP / CLI）在后续里程碑实现；本阶段用假执行器证明
//! "调度 → 执行 → 证据 → 门禁 → 状态迁移" 这条链路是可运行的。

use crate::domain::{
    AgentEvidence, Artifact, ArtifactId, CheckPhase, CheckResult, Review, TaskId, Verdict,
};
use crate::plan::TaskSpec;
use std::collections::BTreeMap;
use std::os::unix::process::CommandExt;
use std::process::Command;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

/// 执行器返回的结果。Agent 只能提交证据，不能直接声明任务成功。
#[derive(Debug, Clone, Default, PartialEq)]
pub struct TaskOutcome {
    pub evidence: AgentEvidence,
    /// 执行器认为自己做完了什么（仅用于 UI 与日志，不参与门禁）。
    pub self_report: String,
    /// 结构化过程事件，用于时间线渲染；不影响门禁判定。
    pub process_events: Vec<crate::runtime::ProcessEvent>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExecError(pub String);

impl std::fmt::Display for ExecError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl std::error::Error for ExecError {}

/// 上游任务的产出，作为下游任务的输入。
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

/// 取消信号：引擎在 rework 时通知仍在跑的任务。
///
/// 执行器在安全点检查它；不支持取消的执行器可以忽略，
/// 其结果会被 M1 的栅栏丢弃（代际不匹配）。
#[derive(Debug, Clone, Default)]
pub struct CancelToken {
    inner: std::sync::Arc<std::sync::atomic::AtomicBool>,
}

impl CancelToken {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn cancel(&self) {
        self.inner.store(true, std::sync::atomic::Ordering::SeqCst);
    }

    pub fn is_cancelled(&self) -> bool {
        self.inner.load(std::sync::atomic::Ordering::SeqCst)
    }

    fn same(&self, other: &Self) -> bool {
        std::sync::Arc::ptr_eq(&self.inner, &other.inner)
    }
}

/// 让子进程成为独立进程组组长，取消时可以连同它启动的孙进程一起终止。
pub(crate) fn process_group(cmd: &mut Command) -> &mut Command {
    cmd.process_group(0)
}

const SIGTERM: i32 = 15;
const SIGKILL: i32 = 9;
const ESRCH: i32 = 3;
#[cfg(test)]
const EINVAL: i32 = 22;

fn signal_process_group(pid: u32, signal: i32) -> std::io::Result<()> {
    extern "C" {
        fn kill(pid: i32, sig: i32) -> i32;
    }
    let result = unsafe { kill(-(pid as i32), signal) };
    if result == 0 {
        return Ok(());
    }
    let error = std::io::Error::last_os_error();
    if error.raw_os_error() == Some(ESRCH) {
        Ok(())
    } else {
        Err(error)
    }
}

/// 先 TERM 整个进程组，短暂等待后再 KILL 兜底。ESRCH 视为已经退出。
pub(crate) fn terminate_process_group(pid: u32) -> Result<(), String> {
    terminate_process_group_with(pid, signal_process_group)
}

fn terminate_process_group_with(
    pid: u32,
    signal: fn(u32, i32) -> std::io::Result<()>,
) -> Result<(), String> {
    let term_error = signal(pid, SIGTERM)
        .err()
        .map(|error| format!("向进程组发送 TERM 失败: {error}"));
    std::thread::sleep(std::time::Duration::from_millis(50));
    let kill_error = signal(pid, SIGKILL)
        .err()
        .map(|error| format!("向进程组发送 KILL 失败: {error}"));
    match (term_error, kill_error) {
        (None, None) => Ok(()),
        (Some(term), Some(kill)) => Err(format!("{term}; {kill}")),
        (Some(error), None) | (None, Some(error)) => Err(error),
    }
}

/// 有界回收直接子进程；超时后明确交回 Child，绝不静默宣称已回收。
pub(crate) fn wait_child_bounded(
    child: &mut std::process::Child,
    timeout: std::time::Duration,
) -> Result<Option<std::process::ExitStatus>, String> {
    let started = std::time::Instant::now();
    loop {
        match child.try_wait() {
            Ok(Some(status)) => return Ok(Some(status)),
            Ok(None) if started.elapsed() < timeout => {
                std::thread::sleep(std::time::Duration::from_millis(10));
            }
            Ok(None) => return Ok(None),
            Err(error) => return Err(format!("等待子进程退出失败: {error}")),
        }
    }
}

/// 在后台线程里阻塞读取 stdout，主线程用有界 `recv_timeout` 收行。
///
/// 直接把 `lines()` 放在执行线程里时，若子进程既不再输出、又因信号失败而
/// 持续存活，主线程会永远卡在 `read` 上，后面的有界 `wait` 根本执行不到。
/// 把读取隔离到独立线程后，主线程可以按取消状态主动退出，并在回收超时后
/// 明确报告"未回收"；被放弃的读取线程随子进程存活而泄漏，属有意隔离。
pub(crate) fn spawn_line_reader<R>(
    reader: R,
) -> std::io::Result<std::sync::mpsc::Receiver<std::io::Result<String>>>
where
    R: std::io::BufRead + Send + 'static,
{
    let (sender, receiver) = std::sync::mpsc::channel();
    std::thread::Builder::new()
        .name("a7-stdout-reader".into())
        .spawn(move || {
            for line in reader.lines() {
                if sender.send(line).is_err() {
                    break;
                }
            }
        })?;
    Ok(receiver)
}

/// stderr 排空线程：子进程写满 stderr 管道会阻塞，所以必须持续读取。
/// 只保留尾部 `keep_tail_bytes`，避免噪声把内存拖垮；返回接收端，调用方在
/// 进程退出后用 `recv_timeout` 有界收取。
pub(crate) fn spawn_stderr_drain(
    stderr: std::process::ChildStderr,
    keep_tail_bytes: usize,
) -> std::io::Result<std::sync::mpsc::Receiver<String>> {
    let (sender, receiver) = std::sync::mpsc::channel();
    std::thread::Builder::new()
        .name("a7-stderr-drain".into())
        .spawn(move || {
            use std::io::Read;
            let mut tail = std::collections::VecDeque::new();
            let mut total = 0usize;
            let mut reader = stderr;
            let mut buf = [0u8; 4096];
            loop {
                match reader.read(&mut buf) {
                    Ok(0) | Err(_) => break,
                    Ok(n) => {
                        total += n;
                        tail.push_back(buf[..n].to_vec());
                        while tail.iter().map(|c| c.len()).sum::<usize>() > keep_tail_bytes
                            && tail.len() > 1
                        {
                            tail.pop_front();
                        }
                    }
                }
            }
            let mut text = String::new();
            for chunk in tail {
                text.push_str(&String::from_utf8_lossy(&chunk));
            }
            if total > text.len() {
                let _ = sender.send(format!(
                    "…[stderr 共 {total} 字节，仅保留尾部 {} 字节]\n{text}",
                    text.len()
                ));
            } else {
                let _ = sender.send(text);
            }
        })?;
    Ok(receiver)
}

/// 每任务 deadline 看门狗：到点触发 cancel token；`disarm()` 在执行正常返回后停止。
/// 用独立的 finished 标志而不是 cancel token 来停止——否则正常完成的任务会被误判取消。
pub(crate) struct DeadlineWatch {
    finished: Arc<AtomicBool>,
    /// 看门狗自己触发了取消（而不是被外部取消）：失败原因据此标注超时。
    timed_out: Arc<AtomicBool>,
    monitor: Option<std::thread::JoinHandle<()>>,
}

impl DeadlineWatch {
    pub(crate) fn disarm(&self) {
        self.finished.store(true, Ordering::SeqCst);
    }

    /// 是否由看门狗触发了超时取消。
    pub(crate) fn timed_out(&self) -> bool {
        self.timed_out.load(Ordering::SeqCst)
    }
}

impl Drop for DeadlineWatch {
    fn drop(&mut self) {
        self.disarm();
        if let Some(monitor) = self.monitor.take() {
            let _ = monitor.join();
        }
    }
}

pub(crate) fn spawn_deadline_watch(cancel: CancelToken, timeout_secs: u64) -> DeadlineWatch {
    let finished = Arc::new(AtomicBool::new(false));
    let timed_out = Arc::new(AtomicBool::new(false));
    let monitor_finished = finished.clone();
    let monitor_timed_out = timed_out.clone();
    let timeout = std::time::Duration::from_secs(timeout_secs.max(1));
    let monitor = std::thread::Builder::new()
        .name("a7-deadline".into())
        .spawn(move || {
            let started = std::time::Instant::now();
            while !monitor_finished.load(Ordering::SeqCst) {
                if cancel.is_cancelled() {
                    return;
                }
                if started.elapsed() >= timeout {
                    monitor_timed_out.store(true, Ordering::SeqCst);
                    cancel.cancel();
                    return;
                }
                std::thread::sleep(std::time::Duration::from_millis(100));
            }
        })
        .ok();
    DeadlineWatch {
        finished,
        timed_out,
        monitor,
    }
}

/// 取消监视器只按 PID 给进程组发信号，不持有 `Child`，也不参与 wait/reap。
pub(crate) struct ChildCancellation {
    finished: Arc<AtomicBool>,
    cancelled: Arc<AtomicBool>,
    error: Arc<Mutex<Option<String>>>,
    monitor: Option<std::thread::JoinHandle<()>>,
}

impl ChildCancellation {
    /// 启动监视器；`terminate` 允许注入进程组终止函数（测试模拟 TERM/KILL 失败）。
    pub(crate) fn watch_with(
        pid: u32,
        cancel: &CancelToken,
        terminate: fn(u32) -> Result<(), String>,
    ) -> Self {
        let finished = Arc::new(AtomicBool::new(false));
        let cancelled = Arc::new(AtomicBool::new(false));
        let error = Arc::new(Mutex::new(None));
        let monitor_finished = finished.clone();
        let monitor_cancelled = cancelled.clone();
        let monitor_error = error.clone();
        let cancel = cancel.clone();
        let monitor = std::thread::spawn(move || {
            while !monitor_finished.load(Ordering::SeqCst) {
                if cancel.is_cancelled() {
                    if let Err(error) = terminate(pid) {
                        *monitor_error
                            .lock()
                            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(error);
                    }
                    monitor_cancelled.store(true, Ordering::SeqCst);
                    break;
                }
                std::thread::sleep(std::time::Duration::from_millis(10));
            }
        });
        Self {
            finished,
            cancelled,
            error,
            monitor: Some(monitor),
        }
    }

    /// 停止监视并等待监视线程退出。应在进程被 reaped 之前调用，避免 PID 复用后误杀。
    pub(crate) fn finish(&mut self) {
        self.finished.store(true, Ordering::SeqCst);
        if let Some(monitor) = self.monitor.take() {
            let _ = monitor.join();
        }
    }

    pub(crate) fn cancelled(&self) -> bool {
        self.cancelled.load(Ordering::SeqCst)
    }

    pub(crate) fn termination_error(&self) -> Option<String> {
        self.error
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }
}

impl Drop for ChildCancellation {
    fn drop(&mut self) {
        self.finish();
    }
}

/// 按 `(run_id, task_id)` 注册正在执行的任务令牌，控制面取消时能找到并触发它们。
#[derive(Clone, Default)]
pub struct CancelRegistry {
    inner: Arc<Mutex<BTreeMap<(crate::domain::RunId, TaskId), CancelToken>>>,
}

pub(crate) struct CancelRegistration {
    registry: CancelRegistry,
    key: (crate::domain::RunId, TaskId),
    token: CancelToken,
}

impl Drop for CancelRegistration {
    fn drop(&mut self) {
        let mut active = self
            .registry
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if active
            .get(&self.key)
            .is_some_and(|token| token.same(&self.token))
        {
            active.remove(&self.key);
        }
    }
}

impl CancelRegistration {
    /// 供调用方保存真实注册对象的占位对象；线程后端把真实注册对象放在
    /// `registrations` 中，直到 settle 结束才 drop。
    pub(crate) fn no_op() -> Self {
        Self {
            registry: CancelRegistry::default(),
            key: (crate::domain::RunId::new(), TaskId::new()),
            token: CancelToken::new(),
        }
    }
}

impl CancelRegistry {
    pub(crate) fn register(
        &self,
        run_id: crate::domain::RunId,
        task_id: TaskId,
        token: CancelToken,
    ) -> CancelRegistration {
        self.inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .insert((run_id, task_id), token.clone());
        CancelRegistration {
            registry: self.clone(),
            key: (run_id, task_id),
            token,
        }
    }

    pub(crate) fn cancel_run(&self, run_id: crate::domain::RunId) -> usize {
        let tokens: Vec<CancelToken> = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .iter()
            .filter(|((run, _), _)| *run == run_id)
            .map(|(_, token)| token.clone())
            .collect();
        let count = tokens.len();
        for token in tokens {
            token.cancel();
        }
        count
    }
}

/// 并行执行需要的工厂：每个任务一个独立执行器（`&mut` 不能跨线程共享）。
pub trait ExecutorFactory {
    fn create(&self) -> Box<dyn Executor + Send>;
}

/// 控制面与正在执行的任务共享的信箱注册表。
#[derive(Clone, Default)]
pub struct MailboxRegistry {
    inner: std::sync::Arc<
        std::sync::Mutex<std::collections::BTreeMap<(crate::domain::RunId, TaskId), MailboxHandle>>,
    >,
}

struct MailboxRequest {
    text: String,
    ack: std::sync::mpsc::SyncSender<Result<(), String>>,
}

#[derive(Clone)]
struct MailboxHandle {
    sender: std::sync::mpsc::Sender<MailboxRequest>,
}

/// 执行线程持有的信箱接收端；收到消息后同步调用执行器并回执控制面。
pub struct MailboxReceiver {
    receiver: std::sync::mpsc::Receiver<MailboxRequest>,
}

impl MailboxReceiver {
    pub fn recv_timeout<E: Executor + ?Sized>(
        &self,
        executor: &mut E,
        timeout: std::time::Duration,
    ) -> Result<(), std::sync::mpsc::RecvTimeoutError> {
        let request = self.receiver.recv_timeout(timeout)?;
        let result = executor
            .deliver_mailbox(&request.text)
            .map_err(|error| error.to_string());
        let _ = request.ack.send(result);
        Ok(())
    }
}

pub(crate) struct MailboxSession {
    registry: MailboxRegistry,
    run_id: crate::domain::RunId,
    task_id: TaskId,
    receiver: MailboxReceiver,
    registered: bool,
}

impl MailboxSession {
    pub(crate) fn receiver(&self) -> &MailboxReceiver {
        &self.receiver
    }
}

impl Drop for MailboxSession {
    fn drop(&mut self) {
        if self.registered {
            self.registry
                .inner
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .remove(&(self.run_id, self.task_id));
        }
    }
}

impl MailboxRegistry {
    pub(crate) fn register(
        &self,
        run_id: crate::domain::RunId,
        task_id: TaskId,
        enabled: bool,
    ) -> MailboxSession {
        let (sender, receiver) = std::sync::mpsc::channel();
        if enabled {
            self.inner
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .insert((run_id, task_id), MailboxHandle { sender });
        }
        MailboxSession {
            registry: self.clone(),
            run_id,
            task_id,
            receiver: MailboxReceiver { receiver },
            registered: enabled,
        }
    }

    pub(crate) fn deliver(
        &self,
        run_id: crate::domain::RunId,
        task_id: TaskId,
        text: &str,
    ) -> Result<(), String> {
        let handle = self
            .inner
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .get(&(run_id, task_id))
            .cloned();
        let Some(handle) = handle else {
            return Err("任务没有可用的信箱".into());
        };
        let (ack, receipt) = std::sync::mpsc::sync_channel(1);
        handle
            .sender
            .send(MailboxRequest {
                text: text.to_string(),
                ack,
            })
            .map_err(|_| "任务信箱已关闭".to_string())?;
        receipt
            .recv()
            .map_err(|_| "任务信箱未返回送达回执".to_string())?
    }
}

/// 固定的脚本化工厂，便于测试并行行为。
pub struct ScriptedFactory {
    outcome: TaskOutcome,
    /// 每个任务的模拟耗时，用于断言并行确实生效。
    delay_per_task: std::time::Duration,
}

impl ScriptedFactory {
    pub fn new(outcome: TaskOutcome) -> Self {
        Self {
            outcome,
            delay_per_task: std::time::Duration::ZERO,
        }
    }

    pub fn with_delay(mut self, delay: std::time::Duration) -> Self {
        self.delay_per_task = delay;
        self
    }
}

struct DelayedExecutor {
    outcome: TaskOutcome,
    delay: std::time::Duration,
}

impl Executor for DelayedExecutor {
    fn execute_task(
        &mut self,
        _task: &TaskSpec,
        _upstream: &[UpstreamInput],
        _sink: &mut dyn crate::runtime::ProcessSink,
    ) -> Result<TaskOutcome, ExecError> {
        if !self.delay.is_zero() {
            std::thread::sleep(self.delay);
        }
        Ok(self.outcome.clone())
    }
}

/// 默认 execute_full 只承诺 execute_task 返回；无法中途取消的实现必须声明为不可协作。
/// 引擎据此在并行截止时隔离 worker，而不是永久 join。
impl ExecutorFactory for ScriptedFactory {
    fn create(&self) -> Box<dyn Executor + Send> {
        Box::new(DelayedExecutor {
            outcome: self.outcome.clone(),
            delay: self.delay_per_task,
        })
    }
}

pub trait Executor {
    /// **唯一必须实现的方法**：顶层执行入口。
    ///
    /// 引擎只调用这一个方法（通过 `execute_full`），因此实现者不可能"实现了别的方法
    /// 但引擎调不到"。其余方法是**可选能力的收窄覆盖**，默认都转发到它。
    ///
    /// 早期版本有 5 个互相嵌套的默认方法，导致真实执行器实现 `execute_task`
    /// 却被默认链跳过、上游与事件全部丢失（2026-12-04 评审发现）。
    fn execute_task(
        &mut self,
        task: &TaskSpec,
        upstream: &[UpstreamInput],
        sink: &mut dyn crate::runtime::ProcessSink,
    ) -> Result<TaskOutcome, ExecError>;

    /// 是否需要信箱能力（运行中追加指令）。
    fn supports_mailbox(&self) -> bool {
        false
    }

    /// 是否能在执行中途响应取消信号。
    fn supports_cancel(&self) -> bool {
        false
    }

    /// 引擎的统一调用入口：把邮箱与取消令牌一并递交给实现者。
    ///
    /// 默认实现忽略邮箱，直接走 `execute_task`。
    fn execute_full(
        &mut self,
        task: &TaskSpec,
        upstream: &[UpstreamInput],
        sink: &mut dyn crate::runtime::ProcessSink,
        _cancel: &CancelToken,
        _mailbox: &MailboxReceiver,
    ) -> Result<TaskOutcome, ExecError> {
        self.execute_task(task, upstream, sink)
    }

    /// 运行中接收一条信箱消息。仅当 `supports_mailbox()` 为真时由引擎调用。
    fn deliver_mailbox(&mut self, _msg: &str) -> Result<(), ExecError> {
        Err(ExecError("执行器不支持信箱".into()))
    }
}

/// 按任务标题配置好的脚本化执行器，用于端到端测试与演示。
#[derive(Debug, Default)]
pub struct ScriptedExecutor {
    script: BTreeMap<String, TaskOutcome>,
}

impl ScriptedExecutor {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with(mut self, title: &str, outcome: TaskOutcome) -> Self {
        self.script.insert(title.to_string(), outcome);
        self
    }

    /// 默认行为：不给任何证据，用来证明"只自报完成不会成功"。
    pub fn with_empty(mut self, title: &str) -> Self {
        self.script
            .insert(title.to_string(), TaskOutcome::default());
        self
    }
}

impl Executor for ScriptedExecutor {
    fn execute_task(
        &mut self,
        task: &TaskSpec,
        _upstream: &[UpstreamInput],
        _sink: &mut dyn crate::runtime::ProcessSink,
    ) -> Result<TaskOutcome, ExecError> {
        Ok(self.script.get(&task.title).cloned().unwrap_or_default())
    }
}

// ---- 构造证据的小工具，测试和演示都用它 ----

pub fn outcome() -> TaskOutcome {
    TaskOutcome::default()
}

impl TaskOutcome {
    pub fn artifact(mut self, kind: &str) -> Self {
        self.evidence.artifacts.push(Artifact {
            id: ArtifactId::new(),
            task_id: TaskId::new(),
            kind: kind.to_string(),
            reference: format!("ref://{kind}"),
            // 由引擎在提交时按当前执行代统一赋值。
            attempt: 0,
        });
        self
    }

    pub fn check(mut self, check_id: &str, phase: CheckPhase, passed: bool) -> Self {
        self.evidence.checks.push(CheckResult {
            check_id: check_id.to_string(),
            task_id: None,
            phase,
            passed,
            exit_code: Some(if passed { 0 } else { 1 }),
            output_ref: Some(format!("ref://check/{check_id}")),
            reproduction_command: None,
            attempt: 0,
            // 脚本化执行器模拟的是"Agent 报告"，真实引擎执行请用 `check_by_engine`。
            source: crate::domain::CheckSource::Agent,
        });
        self
    }

    pub fn reproduction_command(mut self, check_id: &str, command: &str) -> Self {
        if let Some(check) = self
            .evidence
            .checks
            .iter_mut()
            .rev()
            .find(|check| check.check_id == check_id && check.phase == CheckPhase::Before)
        {
            check.reproduction_command = Some(command.to_string());
        }
        self
    }

    /// 标记为"引擎自己跑出来的"检查（可信来源）。
    pub fn check_by_engine(mut self, check_id: &str, passed: bool, exit_code: Option<i32>) -> Self {
        self.evidence.checks.push(CheckResult {
            check_id: check_id.to_string(),
            task_id: None,
            phase: CheckPhase::After,
            passed,
            exit_code,
            output_ref: None,
            reproduction_command: None,
            attempt: 0,
            source: crate::domain::CheckSource::Engine,
        });
        self
    }

    pub fn review(mut self, role: &str, verdict: Verdict) -> Self {
        self.evidence.reviews.push(Review {
            reviewer_role: role.to_string(),
            verdict,
            summary: format!("{role} said {verdict:?}"),
            attempt: 0,
            execution: None,
        });
        self
    }

    pub fn reporting(mut self, text: &str) -> Self {
        self.self_report = text.to_string();
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::Access;

    #[test]
    fn scripted_executor_returns_configured_outcome() {
        let task = TaskSpec::new("a", "dev", Access::Read);
        let mut exec = ScriptedExecutor::new().with("a", outcome().artifact("report"));
        let out = exec
            .execute_task(&task, &[], &mut crate::runtime::NoopSink)
            .unwrap();
        assert_eq!(out.evidence.artifacts.len(), 1);
    }

    #[test]
    fn unknown_task_yields_empty_evidence() {
        let task = TaskSpec::new("mystery", "dev", Access::Read);
        let mut exec = ScriptedExecutor::new();
        assert_eq!(
            exec.execute_task(&task, &[], &mut crate::runtime::NoopSink)
                .unwrap(),
            TaskOutcome::default()
        );
    }

    #[test]
    fn process_group_kill_failure_is_reported() {
        let error = signal_process_group(1, -1).unwrap_err();
        assert_eq!(error.raw_os_error(), Some(EINVAL));
    }

    #[test]
    fn term_failure_still_attempts_kill() {
        static SIGNALS: std::sync::Mutex<Vec<i32>> = std::sync::Mutex::new(Vec::new());
        fn record(_pid: u32, signal: i32) -> std::io::Result<()> {
            SIGNALS.lock().unwrap().push(signal);
            Err(std::io::Error::from_raw_os_error(1))
        }
        let error = terminate_process_group_with(123, record).unwrap_err();
        assert!(error.contains("TERM") && error.contains("KILL"), "{error}");
        assert_eq!(*SIGNALS.lock().unwrap(), vec![SIGTERM, SIGKILL]);
    }

    #[test]
    fn bounded_wait_reports_live_child() {
        let mut command = Command::new("sleep");
        command.arg("60");
        process_group(&mut command);
        let mut child = command.spawn().unwrap();
        let pid = child.id();
        let result = wait_child_bounded(&mut child, std::time::Duration::from_millis(20)).unwrap();
        assert!(result.is_none());
        terminate_process_group(pid).unwrap();
        assert!(
            wait_child_bounded(&mut child, std::time::Duration::from_secs(2))
                .unwrap()
                .is_some()
        );
    }
}

#[cfg(test)]
mod budget_tests {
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
