<div align="center">

# a7gent

**流程驱动的多 Agent 工作台**

[![CI](https://github.com/sevenhi/a7gent/actions/workflows/ci.yml/badge.svg)](https://github.com/sevenhi/a7gent/actions/workflows/ci.yml)
[![version](https://img.shields.io/badge/dynamic/toml?url=https%3A%2F%2Fraw.githubusercontent.com%2Fsevenhi%2Fa7gent%2Fmain%2FCargo.toml&query=%24.package.version&label=version&color=green)](https://github.com/sevenhi/a7gent/blob/main/Cargo.toml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)
![rust](https://img.shields.io/badge/rust-stable-orange)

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
- [开发](#开发)
- [许可证](#许可证)

## 简介

a7gent 是一个流程驱动的多 Agent 工作台：用户给出目标，系统选择工作流、生成任务图，
在**可预览、可干预、可验收**的前提下调度 Agent 执行，并把过程渲染成人能看懂的执行流。

它不重复造 Agent —— 而是把工程流程（复现 → 根因 → 修复 → 复验）编译成
**有状态、有门禁、可恢复**的 Workflow，任何 Agent CLI 只需一个解析器就能接入。

**Core 是状态唯一写入者。** Agent 只能提交证据，任务是否成功由门禁求值决定 ——
这意味着执行器崩溃、伪造、重试都不会污染状态。

当前已实现：可恢复编排内核、取消/暂停、真实并行、受控上下文、
双 Agent 运行时（Codex / Claude Code）、可订阅事件流（SSE）、设备 Fleet 绑定。

## 核心特性

- **门禁化工作流** —— 复现门禁要求"前失败后通过"，缺证据不算成功，人工门禁不可自动放行
- **可恢复编排** —— 状态与事件同事务持久化，进程崩溃重启后不重复派发，Running 自动回收
- **真实并行** —— 只读任务并行、写入任务串行，并发下事件顺序确定
- **双 Agent 运行时** —— Codex 与 Claude Code 的协议差异全部收敛在 parser 内，事件形状统一
- **过程可视化** —— 事件来自真实运行录制的 fixture（不是从文档猜的），`summary` 给人看、`detail` 给机器看
- **运行时无外部服务依赖** —— SQLite 以 bundled 源码编译内嵌，无需单独安装数据库服务
- **跨进程取消** —— `run --db` 与 `serve --db` 使用同一 SQLite；控制面取消由执行器轮询并终止整个进程组
- **同命令复验** —— 复现保存失败命令，修复与复验重跑该命令；并行执行器不可协作时记录 `worker.abandoned` 并永久丢弃迟到结果，不保证外部副作用已停止

## 快速开始

### 环境要求

| 依赖 | 版本 |
| --- | --- |
| Rust | 1.100.1（由 rust-toolchain.toml 固定，rustup 自动安装） |
| C 编译器与链接器 | `cc`、`ar`（构建 bundled SQLite 需要） |

目前支持 Linux x86_64（`runner.rs` 使用 Unix API）；macOS 未验证，Windows 不支持。
真实模式需要本机已安装对应 Agent CLI（`codex` 或 `claude`）。

### 安装

```bash
git clone git@github.com:sevenhi/a7gent.git
cd a7gent
cargo build --release
# 产物: target/release/a7gent

# 本地安装（二进制为 a7gent）
cargo install --path . --locked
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

## 开发

```bash
cargo test                                # 单元 + 集成测试
cargo clippy --all-targets -- -D warnings
cargo fmt --check
```

完整方案见 [`docs/PLAN.md`](docs/PLAN.md)，下一步规划见 [`docs/ROADMAP-v0.4.md`](docs/ROADMAP-v0.4.md)。

### Roadmap

1. 通用 ACP 适配，减少每种 CLI 单独写 parser
2. 前端 UI：直接消费 `snapshot` + `events`
3. 设备（Fleet）与 Provider 生命周期管理
4. Workflow 规划器：由目标生成 Plan，而不是只从固定模板取
## 许可证

本项目采用 [MIT 许可证](LICENSE)。
