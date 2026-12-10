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
- **状态持久化** —— 状态与事件同事务写入 SQLite，`run --db` 与 `serve --db` 读同一份数据，`resume` / `show` 读回并续跑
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
cargo run -- run bug-fix "修复滚动抖动"
cargo run -- run bug-fix "修复滚动抖动" --yes --approve --accept
```

`run` 默认只生成并打印计划，不执行；加 `--yes` 才执行。`--approve` 只自动放行所有人工门禁、
不再兼验收，`--accept` 在到达待验收后执行最终验收。去掉 `--yes` 只会打印计划。

也可以先导出计划、人工修改后用 `run --plan <file>` 执行；计划里包含递归删除、`sudo`、
`curl … | sh`、写系统路径等危险命令时，CLI 会逐行标注规则名并默认拒绝，确认风险后
加 `--yes` 才执行：

```bash
cargo run -- run feature "加分页" > plan.json
# 编辑 plan.json 后显式执行
cargo run -- run --plan plan.json --yes --cwd /path/to/repo
```

使用 `--db` 持久化后，进程退出也能用 `resume` 接着跑、用 `show` 只读查看：

```bash
cargo run -- run bug-fix "修复滚动抖动" --yes --db ./a7gent.db
cargo run -- resume <run-id> --db ./a7gent.db --yes --approve --accept
cargo run -- show <run-id> --db ./a7gent.db
```

### 真实模式

驱动真实 Agent 执行，实时打印它正在做什么：

```bash
# Codex
cargo run -- run investigation "说明 lib.rs 做什么" --real --cwd /path/to/repo --yes --approve --accept

# Claude Code
cargo run -- run investigation "说明 lib.rs 做什么" --claude --cwd /path/to/repo --yes --approve --accept

# 并行执行 + 持久化
cargo run -- run feature "加分页" --real --cwd . --parallel 4 --db ./a7gent.db --yes --approve --accept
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
| `GET /runs/{id}/artifacts/{artifact_id}` | 产物/diff 内容（不透明 id，不传路径） |
| `GET /devices` | 设备列表 |
| `POST /runs/{id}/{action}` | 控制操作：`approve`、`accept`、`cancel`、`pause`、`resume`、`mailbox` |

用 `--db` 让 `run` 持久化，`serve` 才能读到同一份数据。

写接口没有鉴权。服务绑定在回环地址时才接受写操作；绑定其他地址时需要 `--allow-remote-writes`
才开放写接口，此时同一网络内的任何客户端都能操作 Run，不要暴露到不可信网络。

`serve` 只提供读取与控制接口，本身不执行任务。`run --db` 或 `resume` 停止后，
经 HTTP 放行人工门禁可通过 `resume` 续跑；`serve --worker` 可常驻执行与复用同一 Run。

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

- **并行任务共享同一工作区** —— 兄弟任务在某任务执行期间写入的改动，可能被算入该任务的 diff
- **未知参数被静默忽略** —— 例如把 `--parallel` 拼错，命令照常以串行执行
- **进程崩溃后接管有粗粒度延迟** —— 租约 TTL 取 `max(默认 TTL, 单任务 timeout)` 再加余量，其他进程需等整段 TTL 才能接管
- **串行长任务没有独立心跳** —— 主循环只在波次间隙内联续租，靠 TTL 覆盖单任务维持所有权
- **文件锁与 DB 租约是两把锁** —— symlink 指向与嵌套目录可以绕过单写者文件锁
- **提交侧过期校验必要而非充分** —— 剩余窗口由 generation 栅栏、文件锁与失租自我终止共同兜底
- **续租只做内联** —— 没有独立心跳线程；只在每波与每个结果回调续租。真实长任务计划若 TTL 被任务总时长超界，会 fail-closed（超时错误）；完整核心跳留 v0.6。
- **`run --plan` 危险检测是最小字面黑名单** —— 不是完整白名单，多数改写形态可绕过，当前只拦截最朴素的危险命令形式；完整命令白名单与签名验证留 M15'/v0.6。只跑内置模板或受信任的计划文件。
- **总 deadline 仅落库展示** —— 驱动循环不主动执行总 deadline，run 主要受每任务 timeout + `max_rounds` 约束。
- **supervisor 用裸墙钟续租** —— 与 Engine 内 `LeaseClock` 不同源；墙钟回拨会缩短租约并 fail-closed（安全方向），但不等同于 D3 承诺的全程单调下界；统一时钟源留 v0.6。
- **`resume` 不重跑危险检测** —— 依赖 DB 里只存已验证或模板计划的前提；DB 被篡改是纵深防御缺口（需用户级写权限）。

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

M13' 已完成执行所有权与人工在环续跑：`claim` / `renew` / `release` 关闭 R4 缺口，
提交侧也在 owner + generation 之外校验租约未过期；执行配置（workspace / runtime /
deadline）随 Run 持久化；`RunSupervisor` 固定「取租约 → 恢复 → 驱动 → 释放」顺序；
同目录写 Run 有单写者文件锁；`run` 两阶段、`run --plan` 危险命令检测、`--approve` 与
`--accept` 拆分、`resume` / `show` 已接好。


M14' 已完成常驻 owner 与可信交付：typed artifact 受管存储（内容寻址、读一次校验、原子写）；
有效代冻结与 baseline 冻结；控制命令三态（accepted/applied/rejected，cancel 保持即时）；
`serve --worker` 稳定 device id + 文件锁 + 复用同一 Run；
活动即时入库（20ms 粒度 drain）；项目检查配置（`checks.cfg`）批准时冻结进执行配置快照；
不透明 artifact_id 读端点 + GET Host/Origin 校验 + snapshot 含 owner 在线与控制态。
## 开发

```bash
cargo test                                # 单元 + 集成测试
cargo clippy --all-targets -- -D warnings
cargo fmt --check
```

`cargo test` 默认不访问任何模型。3 项真实模型测试标了 `#[ignore]`，
需要时用 `cargo test -- --ignored` 显式启用；启用后缺少 CLI 或调用失败会直接失败，不会跳过。
M12' 完成后的全量结果为：lib 251 通过、3 忽略；acceptance 34 通过；
adapter_contract 15 通过；cli_timeout 5 通过；server 16 通过；server_security 5 通过；
合计 326 通过、3 忽略。M14' 完成后的当前全量结果为：lib 311 通过、3 忽略；
acceptance 44 通过；adapter_contract 15 通过；cli_timeout 5 通过；server 18 通过；
server_security 5 通过；worker 1 通过；合计 399 通过、3 忽略。

### 文档

| 文档 | 内容 |
| --- | --- |
| [`docs/a7gent-plan-2026-12-07.html`](docs/a7gent-plan-2026-12-07.html) | 当前代码深度评审与后续路线：缺陷清单、补丁批、里程碑 |
| [`docs/M12-EXECUTION-PLAN-2026-12-07.html`](docs/M12-EXECUTION-PLAN-2026-12-07.html) | M12' 单一执行循环收敛的执行流程：切片顺序、语义对照表、差分测试方案 |
| [`docs/M14-EXECUTION-PLAN-2026-12-10.html`](docs/M14-EXECUTION-PLAN-2026-12-10.html) | M14' 常驻 owner + 可信交付 + UI 闭环：设计决策 D1–D12、逐切片流程与验收映射 |
| [`docs/M13-EXECUTION-PLAN-2026-12-09.html`](docs/M13-EXECUTION-PLAN-2026-12-09.html) | M13' 执行所有权最小版 + CLI 续跑：设计决策 D1–D10、逐切片流程与验收映射 |
| [`docs/PLAN-v1.html`](docs/PLAN-v1.html) | 架构总纲（v1 草案） |
| [`docs/PLAN-v1-REVIEW.html`](docs/PLAN-v1-REVIEW.html) | 总纲的评审记录 |
| [`docs/ANALYSIS-loopforge-codexhost.html`](docs/ANALYSIS-loopforge-codexhost.html) | 外部项目分析与取舍依据 |

README 是仓库里唯一的 Markdown 文档，其余文档一律用 HTML。`PLAN-v1`、评审记录与深度评审方案属于开发阶段文档，
产品正式发布时删除，只保留 README。

### Roadmap

S0 止血补丁、S0.5 收尾、M12' 单一执行循环收敛、M13' 执行所有权 + CLI 续跑、M14' 常驻 owner + 可信交付 + UI 闭环已完成。
下一步是 M15'：规划器、设备 Fleet 与通用 Agent 适配层，随后完成开箱与发布。
里程碑内容与验收标准见 [`docs/a7gent-plan-2026-12-07.html`](docs/a7gent-plan-2026-12-07.html)。

## 许可证

本项目采用 [MIT 许可证](LICENSE)。
