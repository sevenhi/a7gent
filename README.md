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
- [安装](#安装)
- [快速开始](#快速开始)
  - [演示模式](#演示模式)
  - [项目检查配置](#项目检查配置)
  - [非 Rust 示例](#非-rust-示例)
  - [Web 服务](#web-服务)
  - [真实模式](#真实模式)
- [模板与 --plan](#模板与---plan)
- [HTTP 接口](#http-接口)
- [安全模型](#安全模型)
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

当前版本 **0.5.0**（「v0.5 可信执行」收官）。已实现：编排内核、取消/暂停、真实并行、
受控上下文、Script 节点、双 Agent 运行时（Codex / Claude Code）、运行中补充输入（mailbox）、
可断线重连的事件流（SSE）、Web 页面、内容寻址产物、执行配置与项目检查冻结、
常驻 worker，以及可分发打包。设备注册与绑定目前只有数据模型与只读接口，尚未接入调度；
规划器与命令白名单留 v0.6。

## 核心特性

- **门禁化工作流** —— 复现门禁要求"前失败后通过"，缺证据不算成功，人工门禁只能由控制面放行
- **状态持久化** —— 状态与事件同事务写入 SQLite，`run --db` 与 `serve --db` 读同一份数据，`resume` / `show` 读回并续跑
- **执行所有权** —— 租约 + generation 栅栏 + 单写者文件锁；进程崩溃后可由 `resume` / `serve --worker` 接管
- **真实并行** —— 只读任务并行、写入任务串行，并发下事件顺序确定
- **双 Agent 运行时** —— Codex 与 Claude Code 的协议差异全部收敛在 parser 内，事件形状统一；provider CLI 缺失时明确报错，不静默降级
- **过程可视化** —— 事件来自真实运行录制的 fixture；`summary` 给人看、`detail` 给机器看；SSE 断线用 `Last-Event-ID` 只补增量
- **运行时无外部服务依赖** —— SQLite 以 bundled 源码编译内嵌，单二进制，无需单独安装数据库服务
- **跨进程取消** —— `run --db` 与 `serve --db` 使用同一 SQLite；控制面取消由执行器轮询并终止整个进程组

## 安装

### 环境要求

| 场景 | 依赖 |
| --- | --- |
| 运行发布产物 | Linux x86_64；glibc 不低于构建基线（见下）；无其他系统依赖 |
| 源码构建 | Rust 1.100.1（由 `rust-toolchain.toml` 固定，rustup 自动安装）、`cc` / `ar`（构建 bundled SQLite） |
| 真实模式 | 本机已安装并登录 `codex` 或 `claude` CLI |

发布产物在 Debian 12（glibc 2.36）上构建。目标机 glibc 更旧时，用源码构建，
或按 `scripts/release.sh` 头部注释切换 musl 静态目标重编译。

### 方式一：下载产物

```bash
# 从 GitHub Releases 下载 v0.5.0 的 tar.gz
tar xzf a7gent-0.5.0-x86_64-unknown-linux-gnu.tar.gz
install -m 0755 a7gent-0.5.0-x86_64-unknown-linux-gnu/a7gent ~/.local/bin/
a7gent --version        # a7gent 0.5.0
```

`a7gent --version` 与 `GET /health` 返回的 `version` 同源（同一个编译期常量）。

### 方式二：源码构建

```bash
git clone git@github.com:sevenhi/a7gent.git
cd a7gent
cargo build --release
# 产物: target/release/a7gent

cargo install --path . --locked
```

仓库自带打包脚本，产出 tar.gz + SHA256SUMS 并在干净目录解包自测：

```bash
./scripts/release.sh
# dist/a7gent-<version>-x86_64-unknown-linux-gnu.tar.gz
# dist/SHA256SUMS（附构建机 libc / 工具链与产物 ldd 清单）
```

## 快速开始

### 演示模式

用脚本化证据验证调度与门禁链路，无需任何 Agent CLI：

```bash
# 只打印计划，不执行
a7gent run investigation "梳理请求处理链路"

# 确认后执行；--approve 自动放行人工门禁，--accept 在到达待验收后执行最终验收
a7gent run investigation "梳理请求处理链路" --yes --approve --accept

# bug-fix 模板：复现 → 根因 → 修复 → 复验 → 审查 → 验收
a7gent run bug-fix "修复滚动抖动" --yes --approve
```

`run` 默认只生成并打印计划；加 `--yes` 才执行。`--approve` 只自动放行所有人工门禁、
不再兼验收，`--accept` 在到达待验收后执行最终验收。

使用 `--db` 持久化后，进程退出也能用 `resume` 接着跑、用 `show` 只读查看：

```bash
a7gent run bug-fix "修复滚动抖动" --yes --db ./a7gent.db
a7gent resume <run-id> --db ./a7gent.db --yes --approve --accept
a7gent show <run-id> --db ./a7gent.db
```

### 项目检查配置

`feature` 模板的「实现」检查与「验证」脚本来自 workspace 的 `checks.cfg`（JSON）。
批准计划时配置会被**冻结**（内容 hash + 快照）；执行期不重新读工作区。
命令与 `--plan` 走同一道危险命令关卡：

```json
{
  "test": "python -m unittest discover -q",
  "lint": "python -m compileall -q .",
  "build": null,
  "env": [],
  "dangerous": []
}
```

`env` 是允许透传的环境变量白名单；`dangerous` 是项目自定义的危险子串。
文件缺失时 `feature` 模板会明确拒绝并提示放置 `checks.cfg`，不会默认猜成 Cargo 命令。
`bug-fix` 模板在 workspace 有 `checks.cfg` 时，把 `test` 命令用作复现基线（`repro`），
由引擎在派发「复现问题」时**自己执行**并按修复前（Before）记录——不采信 Agent 自述的
命令退出码（Agent 用 `; echo $?` 就能把失败抹成 0）；复验再由引擎重跑同一命令验证
「前失败后通过」。没有 `checks.cfg` 时沿用模板默认（基线由 Agent 报告的命令历史提供）。

### 非 Rust 示例

`examples/non-rust-python/` 是一个带 `checks.cfg` 的 Python 小项目，
完整走通 `feature` 模板（演示执行器）：

```bash
cd examples/non-rust-python
a7gent run feature "给 calc 增加 safe_div" --yes --approve --accept --db /tmp/a7gent-python.db
```

真实执行时加 `--real --cwd .`（或 `--claude --cwd .`）。

### Web 服务

```bash
# 先建一个 Run（--yes 批准计划，Run 停在人工门禁前；--approve 会自动放行，
# 想在页面里点「放行」就不要带它）
a7gent run bug-fix "修复滚动抖动" --db ./a7gent.db --yes

# 启动 Web 服务（默认 127.0.0.1:7777）和一个常驻 worker（执行方）
a7gent serve --bind 127.0.0.1:7777 --db ./a7gent.db
a7gent serve --worker --db ./a7gent.db --run <run-id> --name w1
```

打开 <http://127.0.0.1:7777>：

- 左侧是任务清单（✓ 成功 / ● 运行中 / ○ 待处理 / ✗ 失败），右侧是所选任务的过程时间线
- 底部浮出「需要你处理」的事项；按钮可**批准 / 验收 / 暂停 / 继续 / 取消**
- 页面通过 SSE 实时更新；断线自动重连（`Last-Event-ID`），只补增量，不重复回放全量
- 事件超过保留水位（默认 5000 条/Run）时，旧事件归档到
  `<workspace>/.a7gent/events-archive/<run_id>.jsonl`，页面会提示归档位置

`serve` 只提供读取与控制接口，本身不执行任务；`serve --worker` 持有 Run 并在
你放行后续跑。不用常驻 worker 的话，也可以在页面放行后用 `resume` 推进：

```bash
a7gent resume <run-id> --db ./a7gent.db --yes
```

### 真实模式

驱动真实 Agent 执行，实时打印它正在做什么：

```bash
# Codex
a7gent run investigation "说明 lib.rs 做什么" --real --cwd /path/to/repo --yes --approve --accept

# Claude Code
a7gent run investigation "说明 lib.rs 做什么" --claude --cwd /path/to/repo --yes --approve --accept

# 并行执行 + 持久化
a7gent run feature "加分页" --real --cwd . --parallel 4 --db ./a7gent.db --yes --approve --accept
```

启动前会在 `PATH` 上探测 provider CLI 并执行 `--version`；缺失或不可执行时明确报错退出，
不会静默降级为演示执行器。`resume` / `serve --worker` 从持久化配置推导出真实 provider 时同样探测。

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

## 模板与 --plan

| 模板 | 任务链 | 关键门禁 |
| --- | --- | --- |
| `investigation` | 调查现状 → 汇总结论 | 产物门禁 + 人工验收 |
| `bug-fix` | 复现问题 → 定位根因 → 实施修复 → 同场景复验 → 独立审查 → 用户验收 | 复现门禁（前失败后通过）、diff 门禁、人工审查/验收 |
| `feature` | 影响面分析 → 技术方案 → 实现 → 验证 → 审查 → 用户验收 | 产物门禁、`checks.cfg` 检查、人工审查/验收 |

计划可以导出、人工修改后显式执行：

```bash
# 导出计划 JSON（feature 模板构造计划时要读 checks.cfg，
# examples/non-rust-python 里现成一份；examples/ 下有三套模板的导出示例）
a7gent run feature "加分页" --cwd examples/non-rust-python --print-plan-json > plan.json

# 编辑后执行
a7gent run --plan plan.json --yes --cwd /path/to/repo --db ./a7gent.db
```

计划里包含递归删除、`sudo`、`curl … | sh`、写系统路径等危险命令时，CLI 会逐行标注规则名
并默认拒绝，确认风险后加 `--yes` 才执行。这是最小字面黑名单，不是完整命令白名单（见[已知限制](#已知限制)）。

## HTTP 接口

`serve` 提供以下接口（`GET /` 为 Web 页面）：

| 接口 | 说明 |
| --- | --- |
| `GET /health` | 健康检查（`version` 与 `--version` 同源） |
| `GET /runs` | Run 列表 |
| `GET /runs/{id}/snapshot` | 状态快照（任务、证据、owner 在线、控制态、最近事件） |
| `GET /runs/{id}/events?after=<seq>` | 事件流（SSE）；`Last-Event-ID` 头优先于 `after`；无游标从尾部起播 |
| `GET /runs/{id}/events/page?after=<seq>&limit=<n>` | 事件游标分页（JSON，`{events, next_after}`） |
| `GET /runs/{id}/device` | Run 绑定的设备 |
| `GET /runs/{id}/artifacts/{artifact_id}` | 产物/diff 内容（不透明 id，不传路径） |
| `GET /devices` | 设备列表 |
| `POST /runs/{id}/{action}` | 控制操作：`approve`、`accept`、`cancel`、`pause`、`resume`、`approve_reproduction`、`mailbox` |

请求游标低于保留水位（所需历史已归档）时，事件接口返回 `410` 并给出归档路径。

## 安全模型

- **唯一写入者** —— Core 是 Run/Task/Gate 状态的唯一写入者；Agent 只能提交证据，
  提交侧校验 owner + generation + 租约未过期，人工门禁不可被执行器伪造放行。
- **来源与内容校验** —— 写端点校验 `Origin` / 非回环 `Host`（防跨站与 DNS rebinding），
  有请求大小上限、读写超时与并发上限；Web 写接口默认只在回环绑定开放，
  绑定其他地址需显式 `--allow-remote-writes`。
- **风险关卡** —— `run --plan` 与 `checks.cfg` 中的命令经过同一道内置危险命令规则，
  命中即拒绝；确认风险后显式 `--yes` 才放行。
- **冻结** —— 批准计划时冻结执行配置（workspace / runtime / deadline）、`checks.cfg`
  （hash + 快照）、执行版本与工作区基线；执行期不重新读工作区，spec 或工作树变动会使冻结批准失效。
- **三态控制** —— 控制命令结果分 `accepted` / `applied` / `rejected`（cancel 保持即时）；
  `--approve` 与 `--accept` 分离；复现门禁要求修复前失败、修复后通过，`diff` 由 Core 从真实 Git 采集。
- **产物读取** —— 通过不透明 `artifact_id` 读取，不接受文件路径；内容寻址、读一次校验、原子写。

## 已知限制

以下是目前仍存在的问题；历史修复记录见 [CHANGELOG.md](CHANGELOG.md)。

- **并行任务共享同一工作区** —— 兄弟任务在某任务执行期间写入的改动，可能被算入该任务的 diff
- **进程崩溃后接管有粗粒度延迟** —— 租约 TTL 取 `max(默认 TTL, 单任务 timeout)` 再加余量，其他进程需等整段 TTL 才能接管
- **串行长任务没有独立心跳** —— 主循环只在波次间隙内联续租，靠 TTL 覆盖单任务维持所有权
- **文件锁与 DB 租约是两把锁** —— symlink 指向与嵌套目录可以绕过单写者文件锁
- **提交侧过期校验必要而非充分** —— 剩余窗口由 generation 栅栏、文件锁与失租自我终止共同兜底
- **续租只做内联** —— 没有独立心跳线程；只在每波与每个结果回调续租。真实长任务计划若 TTL 被任务总时长超界，会 fail-closed；完整核心跳留 v0.6
- **`run --plan` 危险检测是最小字面黑名单** —— 不是完整白名单，多数改写形态可绕过；完整命令白名单与签名验证留 v0.6。只跑内置模板或受信任的计划文件
- **总 deadline 仅落库展示** —— 驱动循环不主动执行总 deadline，run 主要受每任务 timeout + `max_rounds` 约束
- **supervisor 用裸墙钟续租** —— 与 Engine 内 `LeaseClock` 不同源；墙钟回拨会缩短租约并 fail-closed（安全方向），但不等同于全程单调下界；统一时钟源留 v0.6
- **`resume` 不重跑危险检测** —— 依赖 DB 里只存已验证或模板计划的前提；DB 被篡改是纵深防御缺口（需用户级写权限）
- **事件保留水位依赖 Run 的 workspace** —— 没有 workspace 的 Run 不归档也不删事件（只增不删）；水位以下的请求返回 `410`，旧事件需人工从归档文件取阅
- **设备 Fleet 尚未接入调度** —— 注册/绑定只有数据模型与只读接口，队列调度留 v0.6

## 开发

```bash
cargo test                                # 单元 + 集成测试
cargo clippy --all-targets -- -D warnings
cargo fmt --check
```

`cargo test` 默认不访问任何模型。3 项真实模型测试标了 `#[ignore]`，
需要时用 `cargo test -- --ignored` 显式启用；启用后缺少 CLI 或调用失败会直接失败，不会跳过。
0.5.0 收口实测（2026-12-14）：lib 325 通过、3 忽略；acceptance 46；adapter_contract 15；
checks_config 3；cli_basics 13；cli_timeout 5；server 24；server_security 7；worker 2；
worker_control 2；合计 **442 通过、3 忽略**，fmt/clippy 零告警。

打包与干净目录自测：

```bash
./scripts/release.sh
```

浏览器验收（真实浏览器 + R5 跨站用例，不进 `cargo test`）：

```bash
cd tests/browser
npm install
npm test        # 使用系统 Chrome（playwright channel: "chrome"），不下载浏览器
```

需要 Node 18+、Google Chrome 与 python3（用例从 SQLite 取一个产物 id 用于读取端点断言）；
结果 JSON 与截图落在 `tests/browser/results/`（gitignore）。`npm test` 等价于
`node run.mjs`，也可单独跑 `node run.mjs lifecycle` / `node run.mjs security`。

### 文档

| 文档 | 内容 |
| --- | --- |
| [`docs/OVERVIEW.md`](docs/OVERVIEW.md) | 能力状态矩阵（结构 / API / 真实验收三档）、文档索引与发布流程 |
| [`CHANGELOG.md`](CHANGELOG.md) | 版本变更记录（Keep a Changelog） |
| [`docs/archive/M15-EXECUTION-PLAN-2026-12-11.html`](docs/archive/M15-EXECUTION-PLAN-2026-12-11.html) | M15' 开箱与发布准备：设计决策 D1–D9、逐切片流程与验收映射 |
| [`docs/archive/M14-EXECUTION-PLAN-2026-12-10.html`](docs/archive/M14-EXECUTION-PLAN-2026-12-10.html) | M14' 常驻 owner + 可信交付 + UI 闭环：设计决策 D1–D12、逐切片流程与验收映射 |
| [`docs/archive/M13-EXECUTION-PLAN-2026-12-09.html`](docs/archive/M13-EXECUTION-PLAN-2026-12-09.html) | M13' 执行所有权最小版 + CLI 续跑：设计决策 D1–D10、逐切片流程与验收映射 |
| [`docs/archive/M12-EXECUTION-PLAN-2026-12-07.html`](docs/archive/M12-EXECUTION-PLAN-2026-12-07.html) | M12' 单一执行循环收敛的执行流程：切片顺序、语义对照表、差分测试方案 |
| [`docs/archive/a7gent-plan-2026-12-07.html`](docs/archive/a7gent-plan-2026-12-07.html) | 当前代码深度评审与后续路线：缺陷清单、补丁批、里程碑 |
| [`docs/archive/PLAN-v1.html`](docs/archive/PLAN-v1.html) | 架构总纲（v1 草案） |
| [`docs/archive/PLAN-v1-REVIEW.html`](docs/archive/PLAN-v1-REVIEW.html) | 总纲的评审记录 |
| [`docs/archive/ANALYSIS-loopforge-codexhost.html`](docs/archive/ANALYSIS-loopforge-codexhost.html) | 外部项目分析与取舍依据 |

文档约定：新文档一律用 Markdown（GitHub 可直接阅读）；`docs/` 下存量 HTML 开发文档维持原样。
0.5.0 发布时已把开发阶段文档（里程碑执行方案、评审记录、架构草案、E5 脚本与证据）
移入 `docs/archive/`；仓库根只保留 README、CHANGELOG 与 `docs/OVERVIEW.md`。

### Roadmap

S0 止血补丁、S0.5 收尾、M12' 单一执行循环收敛、M13' 执行所有权 + CLI 续跑、
M14' 常驻 owner + 可信交付 + UI 闭环、M15' 开箱与发布准备（0.5.0）已完成。

下一步 **v0.6**：Planner v1、结构化 AgentReview、执行所有权 full（独立心跳与统一时钟源），
以及命令白名单与签名验证。路线图中的 v0.6 / v0.7 是**里程碑代号**（内容集），
与产品 semver 不一一对应（v0.6 交付时预计版本号 0.6.0）。
能力现状见 [`docs/OVERVIEW.md`](docs/OVERVIEW.md)。

## 许可证

本项目采用 [MIT 许可证](LICENSE)。
