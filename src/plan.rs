//! 计划编译与 DAG 校验。
//!
//! 计划是"这次具体做什么"。所有结构约束在这里一次校验完，
//! 调度器因此可以假定计划已经合法。

use crate::domain::{Access, TaskId};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, VecDeque};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Gate {
    /// 必须提交指定种类的产物。
    ArtifactRequired { kind: String },
    /// 指定的检查必须通过。
    ///
    /// 默认要求 **Engine 来源**：Agent 自报的检查不能单独成立（P0-2）。
    CommandCheck {
        check_id: String,
        /// 是否接受 Agent 报告的检查。默认 `EngineOnly`。
        #[serde(default)]
        trust: CheckTrust,
    },
    /// 复现任务必须产出一条当前代、`phase=Before` 且失败的基线检查。
    ///
    /// 与 `ReproductionChanged` 配对使用：复现任务留下基线，复验任务引用并验证它已转为通过。
    ReproductionBaseline { check_id: String },
    /// 同一 check_id 必须"修复前失败、修复后通过"。
    ReproductionChanged { check_id: String },
    /// 必须有一份指定角色给出 Pass 的评审，且来自不同于当前执行的执行身份。
    AgentReview { reviewer_role: String },
    /// 必须由人确认。永远不能自动通过。
    HumanApproval,
}

/// 检查的可信度要求。
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CheckTrust {
    /// 只认引擎执行的检查（默认）。
    #[default]
    EngineOnly,
    /// 也接受 Agent 报告的检查。
    Any,
}

/// 由**引擎**执行的检查规范。
///
/// 模板声明"要跑什么"（稳定的 `check_id` + 命令），引擎负责执行并落证。
/// Agent 不再承担验证职责——这解决了 `check_id` 与命令文本对不上的问题。
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct CheckSpec {
    /// 稳定标识，模板的 `Gate::CommandCheck` 用它引用。
    pub check_id: String,
    /// 实际执行的命令。
    pub command: String,
    /// 超时秒数。
    #[serde(default = "default_check_timeout")]
    pub timeout_secs: u64,
    /// 项目检查配置派生的命令要约束的子进程环境（`KEY=VALUE` 白名单）。
    /// `None` 表示沿用宿主环境；`Some` 表示以最小必需环境 + 白名单取并集执行。
    #[serde(default)]
    pub env_whitelist: Option<Vec<String>>,
}

pub(crate) fn default_check_timeout() -> u64 {
    600
}

/// 任务的执行方式。
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "snake_case", tag = "type")]
pub enum TaskKind {
    /// 交给 Agent 执行（默认）。
    #[default]
    Agent,
    /// 引擎直接执行 shell 脚本，不调用模型。
    ///
    /// **不是安全沙箱**：只在 workspace 内以当前用户身份执行。
    /// 不要把不可信输入交给 Script 节点。
    Script {
        body: String,
        /// 超时秒数。
        #[serde(default = "default_script_timeout")]
        timeout_secs: u64,
        /// 脚本必须产出的产物路径（相对 workspace）。
        #[serde(default)]
        outputs: Vec<String>,
    },
}

pub(crate) fn default_script_timeout() -> u64 {
    600
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct TaskSpec {
    pub id: TaskId,
    pub title: String,
    pub role: String,
    pub access: Access,
    pub depends_on: Vec<TaskId>,
    pub gates: Vec<Gate>,
    pub max_attempts: u32,
    /// 引擎要执行的检查。门禁通过 `check_id` 引用它们。
    #[serde(default)]
    pub checks: Vec<CheckSpec>,
    /// 失败时打回哪个上游任务（必须是祖先）。`None` 表示只重试自身。
    #[serde(default)]
    pub reject_to: Option<TaskId>,
    /// 评审针对的上游任务（必须是祖先），用于校验评审执行与被审执行不同。
    #[serde(default)]
    pub review_of: Option<TaskId>,
    /// 复现任务的基线检查标识。执行器必须产出同 `check_id` 的 Before 结果。
    #[serde(default)]
    pub reproduction_baseline: Option<String>,
    /// 修复/复验显式引用的复现任务；引擎重跑它保存的同一条失败命令。
    #[serde(default)]
    pub reproduction_source: Option<TaskId>,
    /// 上游最多被打回几次。超出后转人工决策，而不是直接失败。
    #[serde(default = "default_max_reworks")]
    pub max_reworks: u32,
    /// 执行方式：Agent 或 Script。
    #[serde(default)]
    pub kind: TaskKind,
    /// 本次 Run 的用户目标。由引擎在派发前注入，让 Agent 知道"用户到底要什么"。
    ///
    /// 模板不需要填；`Plan::validate` 也不校验它。
    #[serde(default)]
    pub objective: String,
    /// 单个任务的整体执行时限（秒）。超时后取消执行并判失败。
    #[serde(default = "default_task_timeout")]
    pub timeout_secs: u64,
}

fn default_task_timeout() -> u64 {
    1800
}

fn default_max_reworks() -> u32 {
    2
}

impl TaskSpec {
    pub fn new(title: impl Into<String>, role: impl Into<String>, access: Access) -> Self {
        Self {
            id: TaskId::new(),
            title: title.into(),
            role: role.into(),
            access,
            depends_on: Vec::new(),
            gates: Vec::new(),
            max_attempts: 1,
            checks: Vec::new(),
            reject_to: None,
            review_of: None,
            reproduction_baseline: None,
            reproduction_source: None,
            max_reworks: default_max_reworks(),
            kind: TaskKind::Agent,
            objective: String::new(),
            timeout_secs: default_task_timeout(),
        }
    }

    pub fn depends_on(mut self, dep: TaskId) -> Self {
        self.depends_on.push(dep);
        self
    }

    pub fn gate(mut self, gate: Gate) -> Self {
        self.gates.push(gate);
        self
    }

    /// 把本任务改成引擎直接执行的 shell 脚本。
    ///
    /// 确定性步骤（build / test / lint）不该走 Agent：
    /// 受其权限模式干扰、消耗模型额度、结论还需二次解释。
    pub fn script(mut self, body: &str, outputs: &[&str]) -> Self {
        self.kind = TaskKind::Script {
            body: body.to_string(),
            timeout_secs: default_script_timeout(),
            outputs: outputs.iter().map(|s| s.to_string()).collect(),
        };
        // 脚本必须成功才算通过——没有门禁的检查等于没检查。
        // 引擎把脚本结果写成 `check_id = "script"` 的 Engine 证据。
        if !self
            .gates
            .iter()
            .any(|g| matches!(g, Gate::CommandCheck { check_id, .. } if check_id == "script"))
        {
            self.gates.push(Gate::CommandCheck {
                check_id: "script".into(),
                trust: CheckTrust::EngineOnly,
            });
        }
        self
    }

    /// 声明"失败时打回这个上游任务"。
    pub fn reject_to(mut self, upstream: TaskId) -> Self {
        self.reject_to = Some(upstream);
        self
    }

    pub fn review_of(mut self, subject: TaskId) -> Self {
        self.review_of = Some(subject);
        self
    }

    /// 声明复现任务的基线检查，并自动加上对应的门禁。
    pub fn reproduction_baseline(mut self, check_id: &str) -> Self {
        self.reproduction_baseline = Some(check_id.to_string());
        self.gates.push(Gate::ReproductionBaseline {
            check_id: check_id.to_string(),
        });
        self
    }

    pub fn reproduction_source(mut self, source: TaskId) -> Self {
        self.reproduction_source = Some(source);
        self
    }

    /// 声明一个由引擎执行的检查，并自动加上对应的门禁。
    pub fn check(mut self, check_id: &str, command: &str) -> Self {
        self.checks.push(CheckSpec {
            check_id: check_id.to_string(),
            command: command.to_string(),
            timeout_secs: default_check_timeout(),
            env_whitelist: None,
        });
        self.gates.push(Gate::CommandCheck {
            check_id: check_id.to_string(),
            trust: CheckTrust::EngineOnly,
        });
        self
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Plan {
    pub objective: String,
    pub workflow: String,
    pub workflow_version: u32,
    pub tasks: Vec<TaskSpec>,
    pub max_parallel: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlanError(pub String);

impl std::fmt::Display for PlanError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl std::error::Error for PlanError {}

impl Plan {
    pub fn validate(&self) -> Result<(), PlanError> {
        if self.tasks.is_empty() {
            return Err(PlanError("计划至少需要一个任务".into()));
        }
        if self.max_parallel == 0 {
            return Err(PlanError("max_parallel 必须大于 0".into()));
        }

        let mut by_id: BTreeMap<TaskId, &TaskSpec> = BTreeMap::new();
        for task in &self.tasks {
            if by_id.insert(task.id, task).is_some() {
                return Err(PlanError(format!("任务 id 重复: {}", task.id)));
            }
            if task.role.trim().is_empty() {
                return Err(PlanError(format!("任务 {} 缺少角色", task.title)));
            }
            if let TaskKind::Script { body, .. } = &task.kind {
                if body.trim().is_empty() {
                    return Err(PlanError(format!("脚本任务 {} 的脚本为空", task.title)));
                }
            }
            if task.max_attempts == 0 {
                return Err(PlanError(format!(
                    "任务 {} 的 max_attempts 必须大于 0",
                    task.title
                )));
            }
            if task.timeout_secs == 0 {
                return Err(PlanError(format!(
                    "任务 {} 的 timeout_secs 必须大于 0",
                    task.title
                )));
            }
        }

        for task in &self.tasks {
            let mut seen = BTreeSet::new();
            for dep in &task.depends_on {
                if dep == &task.id {
                    return Err(PlanError(format!("任务 {} 依赖自身", task.title)));
                }
                if !by_id.contains_key(dep) {
                    return Err(PlanError(format!(
                        "任务 {} 依赖了不存在的任务 {}",
                        task.title, dep
                    )));
                }
                if !seen.insert(*dep) {
                    return Err(PlanError(format!(
                        "任务 {} 重复声明依赖 {}",
                        task.title, dep
                    )));
                }
            }
        }

        // `reject_to` 必须是祖先，否则返工会绕成环或指向无关任务（M6）。
        for task in &self.tasks {
            if let Some(target) = task.reject_to {
                if target == task.id {
                    return Err(PlanError(format!("任务 {} 不能打回自己", task.title)));
                }
                if !by_id.contains_key(&target) {
                    return Err(PlanError(format!(
                        "任务 {} 的打回目标 {target} 不存在",
                        task.title
                    )));
                }
                let ancestors = self.ancestors_of(task.id, &by_id);
                if !ancestors.contains(&target) {
                    return Err(PlanError(format!(
                        "任务 {} 的打回目标必须是它的祖先",
                        task.title
                    )));
                }
            }
        }

        for task in &self.tasks {
            if let Some(target) = task.review_of {
                if !by_id.contains_key(&target)
                    || !self.ancestors_of(task.id, &by_id).contains(&target)
                {
                    return Err(PlanError(format!(
                        "任务 {} 的评审对象必须是它的祖先",
                        task.title
                    )));
                }
            }
            if let Some(source) = task.reproduction_source {
                if !by_id.contains_key(&source)
                    || !task.depends_on.contains(&source)
                    || by_id[&source].reproduction_baseline.is_none()
                {
                    return Err(PlanError(format!(
                        "任务 {} 的复现来源必须是直接依赖且声明了基线",
                        task.title
                    )));
                }
            }
        }

        if let Some(cycle) = self.find_cycle(&by_id) {
            let names: Vec<String> = cycle.iter().map(|id| by_id[id].title.clone()).collect();
            return Err(PlanError(format!("依赖成环: {}", names.join(" -> "))));
        }

        Ok(())
    }

    /// 某任务的全部后代（沿 `depends_on` 正向遍历）。
    pub fn descendants_of(&self, id: TaskId) -> Vec<TaskId> {
        let mut out = Vec::new();
        let mut stack = vec![id];
        while let Some(cur) = stack.pop() {
            for t in &self.tasks {
                if t.depends_on.contains(&cur) && !out.contains(&t.id) {
                    out.push(t.id);
                    stack.push(t.id);
                }
            }
        }
        out
    }

    /// 某任务的全部祖先（沿 `depends_on` 反向遍历）。
    fn ancestors_of(&self, id: TaskId, by_id: &BTreeMap<TaskId, &TaskSpec>) -> BTreeSet<TaskId> {
        let mut out = BTreeSet::new();
        let mut stack = vec![id];
        while let Some(cur) = stack.pop() {
            if let Some(t) = by_id.get(&cur) {
                for dep in &t.depends_on {
                    if out.insert(*dep) {
                        stack.push(*dep);
                    }
                }
            }
        }
        out
    }

    /// Kahn 拓扑排序；返回剩余环节点（如果存在）。
    fn find_cycle(&self, by_id: &BTreeMap<TaskId, &TaskSpec>) -> Option<Vec<TaskId>> {
        let mut indegree: BTreeMap<TaskId, usize> = BTreeMap::new();
        let mut children: BTreeMap<TaskId, Vec<TaskId>> = BTreeMap::new();
        for task in &self.tasks {
            indegree.entry(task.id).or_insert(0);
            for dep in &task.depends_on {
                *indegree.entry(task.id).or_insert(0) += 1;
                children.entry(*dep).or_default().push(task.id);
            }
        }

        let mut queue: VecDeque<TaskId> = indegree
            .iter()
            .filter(|(_, &v)| v == 0)
            .map(|(k, _)| *k)
            .collect();
        let mut visited = 0usize;
        while let Some(id) = queue.pop_front() {
            visited += 1;
            for child in children.get(&id).cloned().unwrap_or_default() {
                if let Some(v) = indegree.get_mut(&child) {
                    *v -= 1;
                    if *v == 0 {
                        queue.push_back(child);
                    }
                }
            }
        }

        if visited == by_id.len() {
            return None;
        }

        // 只返回仍然有入度的节点，让错误信息指向真正的环。
        let mut ring: Vec<TaskId> = indegree
            .into_iter()
            .filter(|(_, v)| *v > 0)
            .map(|(k, _)| k)
            .collect();
        ring.sort();
        Some(ring)
    }

    pub fn task(&self, id: TaskId) -> Option<&TaskSpec> {
        self.tasks.iter().find(|t| t.id == id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn plan(tasks: Vec<TaskSpec>) -> Plan {
        Plan {
            objective: "test".into(),
            workflow: "test".into(),
            workflow_version: 1,
            tasks,
            max_parallel: 2,
        }
    }

    #[test]
    fn rejects_empty_plan() {
        assert!(plan(vec![]).validate().is_err());
    }

    #[test]
    fn rejects_missing_dependency() {
        let a = TaskSpec::new("a", "dev", Access::Read);
        let b = TaskSpec::new("b", "dev", Access::Read).depends_on(TaskId::new());
        let err = plan(vec![a, b]).validate().unwrap_err();
        assert!(err.0.contains("不存在"), "got {}", err);
    }

    #[test]
    fn rejects_self_dependency() {
        let mut a = TaskSpec::new("a", "dev", Access::Read);
        let id = a.id;
        a.depends_on.push(id);
        assert!(plan(vec![a]).validate().is_err());
    }

    #[test]
    fn rejects_cycle_and_names_tasks() {
        let a = TaskSpec::new("alpha", "dev", Access::Read);
        let a_id = a.id;
        let b = TaskSpec::new("beta", "dev", Access::Read).depends_on(a_id);
        let b_id = b.id;
        let mut a = a;
        a.depends_on.push(b_id);
        let err = plan(vec![a, b]).validate().unwrap_err();
        assert!(err.0.contains("成环"), "got {}", err);
        assert!(
            err.0.contains("alpha") && err.0.contains("beta"),
            "got {}",
            err
        );
    }

    #[test]
    fn accepts_diamond() {
        let a = TaskSpec::new("a", "dev", Access::Read);
        let a_id = a.id;
        let b = TaskSpec::new("b", "dev", Access::Read).depends_on(a_id);
        let b_id = b.id;
        let c = TaskSpec::new("c", "dev", Access::Read).depends_on(a_id);
        let c_id = c.id;
        let d = TaskSpec::new("d", "dev", Access::Read)
            .depends_on(b_id)
            .depends_on(c_id);
        assert!(plan(vec![a, b, c, d]).validate().is_ok());
    }

    #[test]
    fn review_of_must_be_an_ancestor() {
        let subject = TaskSpec::new("subject", "dev", Access::Read);
        let reviewer = TaskSpec::new("reviewer", "reviewer", Access::Read).review_of(subject.id);
        let plan = Plan {
            objective: "o".into(),
            workflow: "w".into(),
            workflow_version: 1,
            tasks: vec![subject, reviewer],
            max_parallel: 1,
        };
        assert!(plan.validate().unwrap_err().to_string().contains("祖先"));
    }

    #[test]
    fn rejects_zero_parallelism() {
        let a = TaskSpec::new("a", "dev", Access::Read);
        let mut p = plan(vec![a]);
        p.max_parallel = 0;
        assert!(p.validate().is_err());
    }
}
