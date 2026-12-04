<div align="center">

# a7gent

**流程驱动的多 Agent 工作台**

![rust](https://img.shields.io/badge/rust-stable-orange) ![version](https://img.shields.io/badge/version-0.3.0-green) ![tests](https://img.shields.io/badge/tests-222_passed-brightgreen)

</div>

---

## 目录

- [简介](#简介)
- [核心特性](#核心特性)
- [快速开始](#快速开始)
  - [环境要求](#环境要求)
  - [安装](#安装)
  - [演示模式](#演示模式)
  - [真实模式](#真实模式)
  - [Web 服务](#web-服务)
- [架构](#架构)
- [目录结构](#目录结构)
- [硬约束清单](#硬约束清单)
- [开发](#开发)

## 简介

a7gent 是一个流程驱动的多 Agent 工作台：用户给出目标，系统选择工作流、生成任务图，
在**可预览、可干预、可验收**的前提下调度 Agent 执行，并把过程渲染成人能看懂的执行流。

它不重复造 Agent —— 而是把工程流程（复现 → 根因 → 修复 → 复验）编译成
**有状态、有门禁、可恢复**的 Workflow，任何 Agent CLI 只需一个解析器就能接入。

**Core 是状态唯一写入者。** Agent 只能提交证据，任务是否成功由门禁求值决定 ——
这意味着执行器崩溃、伪造、重试都不会污染状态。

当前版本 v0.3，已实现：可恢复编排内核、取消/暂停、真实并行、受控上下文、
双 Agent 运行时（Codex / Claude Code）、可订阅事件流（SSE）、设备 Fleet 绑定。

## 核心特性

- **门禁化工作流** —— 复现门禁要求"前失败后通过"，缺证据不算成功，人工门禁不可自动放行
- **可恢复编排** —— 状态与事件同事务持久化，进程崩溃重启后不重复派发，Running 自动回收
- **真实并行** —— 只读任务并行、写入任务串行，并发下事件顺序确定
- **双 Agent 运行时** —— Codex 与 Claude Code 的协议差异全部收敛在 parser 内，事件形状统一
- **过程可视化** —— 事件来自真实运行录制的 fixture（不是从文档猜的），`summary` 给人看、`detail` 给机器看
- **零外部依赖** —— SQLite 已 bundled，只需 Rust stable

## 快速开始

### 环境要求

| 依赖 | 版本 |
| --- | --- |
| Rust | stable（rustup 安装即可） |

无其他系统依赖。真实模式需要本机已安装对应 Agent CLI（`codex` 或 `claude`）。

### 安装

```bash
git clone git@github.com:sevenhi/a7gent.git
cd a7gent
cargo build --release
# 产物: target/release/a7gent
```

### 演示模式

用脚本化证据验证调度与门禁链路，无需任何 Agent CLI：

```bash
cargo run -- run bug-fix "修复滚动抖动" --approve
```

### 真实模式

驱动真实 Agent 执行，实时打印它正在做什么：

```bash
# Codex
cargo run -- run investigation "说明 lib.rs 做什么" --real --cwd /path/to/repo --approve

# Claude Code
cargo run -- run investigation "说明 lib.rs 做什么" --claude --cwd /path/to/repo --approve

# 并行执行 + 持久化
cargo run -- run feature "加分页" --real --cwd . --parallel 4 --db ./a7gent.db --approve
```

输出示例（每一步都是人能读懂的一句话，不是原始 JSON）：

```text
执行器: 真实 codex（/tmp/repo）
已批准计划，开始执行
    · 会话已建立
    · 开始处理任务
    · 阅读代码…
    · 阅读代码 · 完成
    · 整理结论: 这个函数把两个整数相加…
    · 本轮结束
```

### Web 服务

```bash
cargo run -- serve --bind 127.0.0.1:7777 --db ./a7gent.db
```

| 接口 | 说明 |
| --- | --- |
| `GET /health` | 健康检查 |
| `GET /runs` | Run 列表 |
| `GET /runs/{id}/snapshot` | 状态快照 |
| `GET /runs/{id}/events?after=<seq>` | 事件流（SSE），支持断线续传 |
| `GET /devices` | 设备列表 |

用 `--db` 让 `run` 持久化，`serve` 才能读到同一份数据。

## 架构

```text
┌─────────────────────────────────────────────┐
│                   a7gent Core               │
│                                             │
│  Workflow ─ 怎么做（阶段、门禁）  ← Core 拥有 │
│  Team     ─ 谁来做（角色、能力）  ← Core 拥有 │
│  Task DAG ─ 这次做什么           ← Core 拥有 │
│  Runtime  ─ 在哪台设备执行       ← 可替换边界 │
└─────────────────────────────────────────────┘
                    │ 唯一写入者
        ┌───────────┴───────────┐
        ▼                       ▼
   Codex Runtime          Claude Runtime
   (parser + fixture)     (parser + fixture)
```

**Core 是 Run/Task/Gate 状态的唯一写入者。** Agent 只能提交结果，不能直接改状态。
状态迁移走白名单，人工门禁不可被执行器伪造放行。

事件统一收敛为：

```rust
ProcessEvent { seq, activity, summary, detail }
```

- `summary`：给人看的一句话（"阅读代码"、"运行命令 · 退出码 3"）
- `detail`：给机器看的原始命令、输出、退出码
- `activity`：由确定性规则分类（`Reading` / `RunningCommand` / `Editing` / `Responding` …）
- 未知事件保留原文，不丢弃

## 目录结构

```
src/
  main.rs            # CLI 入口（run / serve）
  lib.rs             # 库根
  domain.rs          # 实体与状态机白名单
  workflow.rs        # 工作流模板（investigation / bug-fix / feature）
  plan.rs            # 计划校验：无环、依赖存在、并发 > 0
  scheduler.rs       # 派发：依赖未成功不派发，只读并行写入串行
  engine.rs          # 推进循环：门禁求值、取消/暂停、崩溃恢复
  gate.rs            # 门禁：产物 / 命令 / 复现变化 / 评审 / 人工
  executor.rs        # 执行器接口与上下文预算
  lease.rs           # 执行租约（CAS 获取 + generation 递增）
  fleet.rs           # 设备资源与 Run 的唯一设备绑定
  store.rs           # SQLite 存储：状态与事件同事务写入
  migrations.rs      # schema 版本迁移（当前 v5）
  server.rs          # HTTP/SSE 服务
  runner.rs          # 运行入口编排
  control.rs         # 控制动作（批准 / 取消 / 暂停 / 验收）
  runtime/
    codex.rs         # Codex 协议解析（真实录制 fixture）
    codex_exec.rs    # Codex 执行沙箱（只读任务强制只读）
    claude.rs        # Claude Code 协议解析（真实录制 fixture）
tests/
  acceptance.rs      # 端到端验收：恢复、审批、并行、取消
  server.rs          # HTTP/SSE 接口测试
  fixtures/          # 真实运行录制的事件样本
web/                 # 内置静态页面（订阅 snapshot + events）
docs/
  PLAN.md            # 完整设计方案
  ROADMAP-v0.4.md    # 下一步规划
```

## 硬约束清单

每条约束都有对应测试锁住，不是口头承诺：

| 约束 | 位置 | 测试 |
|---|---|---|
| 计划无环、依赖存在、并发 > 0 | `src/plan.rs` | `plan::tests` |
| 依赖未成功不派发 | `src/scheduler.rs` | `scheduler::tests` |
| 只读并行、写入串行 | `src/scheduler.rs` | `scheduler::tests` |
| 状态迁移白名单 | `src/domain.rs` | `domain::tests` |
| 缺证据不算成功 | `src/gate.rs` | `gate::tests` |
| 复现必须"前失败后通过" | `src/gate.rs` | `gate::tests` |
| 人工门禁不可自动通过 | `src/engine.rs` | `engine::tests` |
| 重启后不重复派发 | `src/store.rs` | `tests/acceptance.rs` |
| 事件序号单调持久化 | `src/store.rs` | `tests/acceptance.rs` |
| Run 完成必须显式验收 | `src/engine.rs` | `engine::tests` |
| 执行前必须显式批准计划 | `src/engine.rs` | `tests/acceptance.rs` |
| 状态写口不对执行器开放 | `src/store.rs` | `tests/acceptance.rs` |
| 执行器无法伪造人工放行 | `src/domain.rs` | `tests/acceptance.rs` |
| 门禁取最新证据（重试不掩盖失败） | `src/gate.rs` | `tests/acceptance.rs` |
| 状态与事件同事务写入 | `src/store.rs` | `tests/acceptance.rs` |
| 崩溃遗留 Running 回收为失败 | `src/engine.rs` | `tests/acceptance.rs` |
| 被拒绝的验收无副作用 | `src/engine.rs` | `tests/acceptance.rs` |
| 下游必须收到上游产物 | `src/engine.rs` | `tests/acceptance.rs` |
| 只读任务强制只读沙箱 | `src/runtime/codex_exec.rs` | 单元测试 |
| 过程事件不丢未知类型 | `src/runtime/codex.rs` | 录制回放测试 |
| 存储损坏返回错误而非 panic | `src/store.rs` | `store::robustness_tests` |
| 取消后无 Running 残留 | `src/engine.rs` | `tests/acceptance.rs` |
| 有任务在跑时不能暂停 | `src/engine.rs` | `tests/acceptance.rs` |
| 并行下事件顺序确定 | `src/engine.rs` | `tests/acceptance.rs` |
| 上下文超出预算显式截断 | `src/executor.rs` | `executor::budget_tests` |
| 内部机制事件不进用户视图 | `src/runtime/claude.rs` | 单元测试 |
| SSE 补历史并发送终止事件 | `src/server.rs` | `tests/server.rs` |

## 开发

```bash
cargo test                                # 177 单元 + 45 端到端
cargo clippy --all-targets -- -D warnings
cargo fmt --check
```

完整方案见 [`docs/PLAN.md`](docs/PLAN.md)，下一步规划见 [`docs/ROADMAP-v0.4.md`](docs/ROADMAP-v0.4.md)。

### Roadmap

1. 通用 ACP 适配，减少每种 CLI 单独写 parser
2. 前端 UI：直接消费 `snapshot` + `events`
3. 设备（Fleet）与 Provider 生命周期管理
4. Workflow 规划器：由目标生成 Plan，而不是只从固定模板取
