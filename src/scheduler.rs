//! 调度器：计算哪些任务可以启动。
//!
//! 只做纯计算，不执行、不持久化，便于测试。

use crate::domain::{Access, TaskId, TaskState};
use crate::plan::{Plan, TaskSpec};
use std::collections::BTreeSet;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunningTask {
    pub id: TaskId,
    pub access: Access,
}

#[derive(Debug, Clone, Default)]
pub struct ScheduleInput {
    pub states: Vec<(TaskId, TaskState)>,
    pub running: Vec<RunningTask>,
}

/// 返回本轮可以派发的任务 id（按计划顺序）。
///
/// 规则：
/// 1. 依赖必须全部 Succeeded。
/// 2. 并发不超过 max_parallel。
/// 3. 同一时刻最多一个 Write 任务在跑。
pub fn ready_tasks(plan: &Plan, input: &ScheduleInput) -> Vec<TaskId> {
    let mut states = std::collections::BTreeMap::new();
    for (id, s) in &input.states {
        states.insert(*id, *s);
    }

    let mut used = input.running.len();
    if used >= plan.max_parallel {
        return Vec::new();
    }

    // 已经有一个写任务在跑，本轮不能再派写任务。
    let mut writer_busy = input.running.iter().any(|r| r.access.is_write());

    let finished: BTreeSet<TaskId> = states
        .iter()
        .filter(|(_, s)| **s == TaskState::Succeeded)
        .map(|(id, _)| *id)
        .collect();

    let mut picked = Vec::new();
    for task in &plan.tasks {
        if used >= plan.max_parallel {
            break;
        }
        // Pending 与 Ready 都可以被派发：Ready 表示"已重试并重新就绪"。
        if !matches!(
            states.get(&task.id).copied(),
            Some(TaskState::Pending) | Some(TaskState::Ready)
        ) {
            continue;
        }
        if !deps_succeeded(task, &finished) {
            continue;
        }
        if task.access.is_write() && writer_busy {
            continue;
        }
        if task.access.is_write() {
            writer_busy = true;
        }
        used += 1;
        picked.push(task.id);
    }
    picked
}

fn deps_succeeded(task: &TaskSpec, finished: &BTreeSet<TaskId>) -> bool {
    task.depends_on.iter().all(|d| finished.contains(d))
}

/// 依赖已经失败/跳过的 Pending 任务必须被跳过，避免永远等待。
pub fn tasks_to_skip(plan: &Plan, states: &[(TaskId, TaskState)]) -> Vec<TaskId> {
    let map: std::collections::BTreeMap<TaskId, TaskState> = states.iter().copied().collect();
    plan.tasks
        .iter()
        .filter(|t| map.get(&t.id) == Some(&TaskState::Pending))
        .filter(|t| {
            t.depends_on
                .iter()
                .any(|d| map.get(d).is_some_and(|s| s.is_failure()))
        })
        .map(|t| t.id)
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn plan(tasks: Vec<TaskSpec>, max_parallel: usize) -> Plan {
        Plan {
            objective: "o".into(),
            workflow: "w".into(),
            workflow_version: 1,
            tasks,
            max_parallel,
        }
    }

    fn states(pairs: &[(TaskId, TaskState)]) -> ScheduleInput {
        ScheduleInput {
            states: pairs.to_vec(),
            running: Vec::new(),
        }
    }

    #[test]
    fn root_tasks_are_ready() {
        let a = TaskSpec::new("a", "dev", Access::Read);
        let id = a.id;
        let p = plan(vec![a], 2);
        assert_eq!(
            ready_tasks(&p, &states(&[(id, TaskState::Pending)])),
            vec![id]
        );
    }

    #[test]
    fn dependent_task_waits_for_dependency() {
        let a = TaskSpec::new("a", "dev", Access::Read);
        let a_id = a.id;
        let b = TaskSpec::new("b", "dev", Access::Read).depends_on(a_id);
        let b_id = b.id;
        let p = plan(vec![a, b], 2);
        let s = states(&[(a_id, TaskState::Pending), (b_id, TaskState::Pending)]);
        assert_eq!(ready_tasks(&p, &s), vec![a_id]);
    }

    #[test]
    fn dependent_task_starts_after_dependency_succeeds() {
        let a = TaskSpec::new("a", "dev", Access::Read);
        let a_id = a.id;
        let b = TaskSpec::new("b", "dev", Access::Read).depends_on(a_id);
        let b_id = b.id;
        let p = plan(vec![a, b], 2);
        let s = states(&[(a_id, TaskState::Succeeded), (b_id, TaskState::Pending)]);
        assert_eq!(ready_tasks(&p, &s), vec![b_id]);
    }

    #[test]
    fn read_tasks_run_in_parallel() {
        let a = TaskSpec::new("a", "dev", Access::Read);
        let b = TaskSpec::new("b", "dev", Access::Read);
        let (a_id, b_id) = (a.id, b.id);
        let p = plan(vec![a, b], 2);
        let s = states(&[(a_id, TaskState::Pending), (b_id, TaskState::Pending)]);
        assert_eq!(ready_tasks(&p, &s), vec![a_id, b_id]);
    }

    #[test]
    fn write_tasks_are_serialized() {
        let a = TaskSpec::new("a", "dev", Access::Write);
        let b = TaskSpec::new("b", "dev", Access::Write);
        let (a_id, b_id) = (a.id, b.id);
        let p = plan(vec![a, b], 4);
        let s = states(&[(a_id, TaskState::Pending), (b_id, TaskState::Pending)]);
        assert_eq!(ready_tasks(&p, &s), vec![a_id]);

        // a 已在运行，b 仍不能启动
        let s = ScheduleInput {
            states: vec![(a_id, TaskState::Running), (b_id, TaskState::Pending)],
            running: vec![RunningTask {
                id: a_id,
                access: Access::Write,
            }],
        };
        assert!(ready_tasks(&p, &s).is_empty());
    }

    #[test]
    fn write_task_blocks_while_another_write_runs() {
        let w = TaskSpec::new("w", "dev", Access::Write);
        let r = TaskSpec::new("r", "dev", Access::Read);
        let (w_id, r_id) = (w.id, r.id);
        let p = plan(vec![w, r], 4);
        let s = ScheduleInput {
            states: vec![(w_id, TaskState::Running), (r_id, TaskState::Pending)],
            running: vec![RunningTask {
                id: w_id,
                access: Access::Write,
            }],
        };
        // 只读仍可并行
        assert_eq!(ready_tasks(&p, &s), vec![r_id]);
    }

    #[test]
    fn respects_max_parallel() {
        let a = TaskSpec::new("a", "dev", Access::Read);
        let b = TaskSpec::new("b", "dev", Access::Read);
        let c = TaskSpec::new("c", "dev", Access::Read);
        let ids: Vec<TaskId> = vec![a.id, b.id, c.id];
        let p = plan(vec![a, b, c], 2);
        let s = states(
            &ids.iter()
                .map(|id| (*id, TaskState::Pending))
                .collect::<Vec<_>>(),
        );
        assert_eq!(ready_tasks(&p, &s).len(), 2);
    }

    #[test]
    fn running_count_consumes_budget() {
        let a = TaskSpec::new("a", "dev", Access::Read);
        let b = TaskSpec::new("b", "dev", Access::Read);
        let (a_id, b_id) = (a.id, b.id);
        let p = plan(vec![a, b], 1);
        let s = ScheduleInput {
            states: vec![(a_id, TaskState::Running), (b_id, TaskState::Pending)],
            running: vec![RunningTask {
                id: a_id,
                access: Access::Read,
            }],
        };
        assert!(ready_tasks(&p, &s).is_empty());
    }

    #[test]
    fn children_of_failed_task_are_skipped() {
        let a = TaskSpec::new("a", "dev", Access::Read);
        let a_id = a.id;
        let b = TaskSpec::new("b", "dev", Access::Read).depends_on(a_id);
        let b_id = b.id;
        let p = plan(vec![a, b], 2);
        let s = vec![(a_id, TaskState::Failed), (b_id, TaskState::Pending)];
        assert_eq!(tasks_to_skip(&p, &s), vec![b_id]);
    }
}
