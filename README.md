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
- [已知限制](#已知限制)
- [开发](#开发)
- [许可证](#许可证)

## 简介

a7gent 是一个流程驱动的多 Agent 工作台：用户给出目标，系统选择工作流、生成任务图，
在**可预览、可干预、可验收**的前提下调度 Agent 执行，并把过程渲染成人能看懂的执行流。

它不重复造 Agent —— 而是把工程流程（复现 → 根因 → 修复 → 复验）编译成
**有状态、有门禁、可恢复**的 Workflow，任何 Agent CLI 只需一个解析器就能接入。

**Core 是状态唯一写入者。** Agent 只能提交证据，任务是否成功由门禁求值决定 ——
这意味着执行器崩溃、伪造、重试都不会污染状态。

当前已实现：编排内核、取消/暂停、真实并行、受控上下文、Script 节点、
双 Agent 运行时（Codex / Claude Code）、运行中补充输入（mailbox）、可订阅事件流（SSE）、Web 页面。
设备注册与绑定目前只有数据结构，尚未接入调度。

## 核心特性

- **门禁化工作流** —— 复现门禁要求"前失败后通过"，缺证据不算成功，人工门禁只能由控制面放行
- **状态持久化** —— 状态与事件同事务写入 SQLite，`run --db` 与 `serve --db` 读同一份数据；目前没有续跑命令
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

`--approve` 会自动放行所有人工门禁并直接验收。去掉它，运行会停在第一道人工门禁，
以退出码 3 结束并打印等待确认的任务；目前没有续跑命令，这样的运行不能接着执行。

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
| `GET /` | Web 页面 |
| `GET /health` | 健康检查 |
| `GET /runs` | Run 列表 |
| `GET /runs/{id}/snapshot` | 状态快照 |
| `GET /runs/{id}/events?after=<seq>` | 事件流（SSE），从指定序号之后开始推送 |
| `GET /runs/{id}/device` | Run 绑定的设备 |
| `GET /devices` | 设备列表 |
| `POST /runs/{id}/{action}` | 控制操作：`approve`、`accept`、`cancel`、`pause`、`resume`、`mailbox` |

用 `--db` 让 `run` 持久化，`serve` 才能读到同一份数据。

写接口没有鉴权。服务绑定在回环地址时才接受写操作；绑定其他地址时需要 `--allow-remote-writes`
才开放写接口，此时同一网络内的任何客户端都能操作 Run，不要暴露到不可信网络。

`serve` 只提供读取与控制接口，本身不执行任务。`run` 进程结束后再经 HTTP 放行人工门禁，
后续任务不会继续执行（见[已知限制](#已知限制)）。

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

## 已知限制

以下是目前仍存在的问题；已修复的缺陷与后续路线见
[`docs/a7gent-plan-2026-12-07.html`](docs/a7gent-plan-2026-12-07.html)。

- **中间人工门禁放行后运行无法继续** —— `run` 进程退出后经 Web 放行，后续任务一直停在 Pending；
  `bug-fix` 与 `feature` 模板必然如此，只有 `investigation` 模板能经 Web 走完
- **没有执行所有权** —— `run` 不获取租约，不要用两个进程同时操作同一个数据库里的同一个 Run
- **并行任务共享同一工作区** —— 兄弟任务在某任务执行期间写入的改动，可能被算入该任务的 diff
- **未知参数被静默忽略** —— 例如把 `--parallel` 拼错，命令照常以串行执行
- **`--approve` 是演示语义** —— 它自动放行全部人工门禁并直接验收，不是人工在环

以下问题已在 S0 补丁批修复：用户目标现在无条件注入每个任务的 prompt；`diff` 工件由 Core
从真实 Git 采集，Agent 自述只登记为 `report`；Agent 进程的 stderr 持续排空，每任务有整体
超时；写端点校验来源与内容类型，请求有大小上限；未投递的 mailbox 消息不再被误删；
串行返工后不再派发本轮过期快照；下游只取上游当前有效代的产物；终态 Run 拒绝返工；
Script 与 Agent 共用并发上限。

S0.5 收尾补丁进一步关闭了以下缺口：带 diff 门禁的任务在执行前后比较工作区指纹，
用户原有的未提交改动不再被当作 Agent 的 diff；
任务超时可通过 `--task-timeout <秒>` 配置，默认从 600 秒改为 1800 秒，超时失败原因写明时限，
串行与并行路径均已按该参数生效；
回环绑定的写端点拒绝非回环 Host（防 DNS rebinding），连接有读写超时与并发上限；
上游返工后下游 prompt 提示"上游曾返工，旧结论已作废"。

M12' 已完成单一执行循环收敛：串行与并行入口共用同一条波次驱动循环，结果处理与
Run 状态收敛各自只有一份实现；线程后端仍保留 600 秒波次截止，作为不响应取消的
执行器兜底。

## 开发

```bash
cargo test                                # 单元 + 集成测试
cargo clippy --all-targets -- -D warnings
cargo fmt --check
```

`cargo test` 默认不访问任何模型。3 项真实模型测试标了 `#[ignore]`，
需要时用 `cargo test -- --ignored` 显式启用；启用后缺少 CLI 或调用失败会直接失败，不会跳过。
S0.5 后全量结果为：lib 237 通过、3 忽略；acceptance 34 通过；adapter_contract 15 通过；
cli_timeout 5 通过；server 16 通过；server_security 5 通过；合计 312 通过、3 忽略。
M12' 完成后的当前全量结果为：lib 251 通过、3 忽略；acceptance 34 通过；
adapter_contract 15 通过；cli_timeout 5 通过；server 16 通过；server_security 5 通过；
合计 326 通过、3 忽略。

### 文档

| 文档 | 内容 |
| --- | --- |
| [`docs/a7gent-plan-2026-12-07.html`](docs/a7gent-plan-2026-12-07.html) | 当前代码深度评审与后续路线：缺陷清单、补丁批、里程碑 |
| [`docs/M12-EXECUTION-PLAN-2026-12-07.html`](docs/M12-EXECUTION-PLAN-2026-12-07.html) | M12' 单一执行循环收敛的执行流程：切片顺序、语义对照表、差分测试方案 |
| [`docs/PLAN-v1.html`](docs/PLAN-v1.html) | 架构总纲（v1 草案） |
| [`docs/PLAN-v1-REVIEW.html`](docs/PLAN-v1-REVIEW.html) | 总纲的评审记录 |
| [`docs/ANALYSIS-loopforge-codexhost.html`](docs/ANALYSIS-loopforge-codexhost.html) | 外部项目分析与取舍依据 |

README 是仓库里唯一的 Markdown 文档，其余文档一律用 HTML。`PLAN-v1`、评审记录与深度评审方案属于开发阶段文档，
产品正式发布时删除，只保留 README。

### Roadmap

S0 止血补丁、S0.5 收尾与 M12' 单一执行循环收敛已完成。下一步是 M13'：补上执行所有权与续跑命令、
做常驻执行与可信交付、完成开箱与发布。规划器、设备 Fleet、通用 Agent 适配层排在其后。
里程碑内容与验收标准见 [`docs/a7gent-plan-2026-12-07.html`](docs/a7gent-plan-2026-12-07.html)。

## 许可证

本项目采用 [MIT 许可证](LICENSE)。
