# Changelog

本文件记录 a7gent 的产品变更，格式遵循 [Keep a Changelog](https://keepachangelog.com/zh-CN/1.1.0/)，
版本号遵循 [语义化版本](https://semver.org/lang/zh-CN/)。

说明：路线图中的 v0.6 / v0.7 是**里程碑代号**（内容集），与产品 semver 不一一对应；
M15' 收口「v0.5 可信执行」主题，对应产品版本 0.5.0。

## [Unreleased]

### Added

- Web：「新建运行」面板（目标 / 工作流模板 / 工作目录 / 执行器）、顶部 Run 切换；
  `serve` 为页面新建的 Run 自动拉起 `serve --worker` 执行，页面即可完成
  创建 → 放行 → 验收，不再需要先开终端建 Run。
- HTTP：`GET /config`（页面表单默认值与本机 provider 能力）、`POST /runs`
  （新建 Run，创建即批准计划；沿用写端点的 Origin / Host / 内容类型守卫，
  计划命中危险命令规则时拒绝）。

### Fixed

- Web 首屏时间线只取 `task.activity`，演示执行器或纯状态迁移的 Run 永远显示
  「还没有活动记录」；`snapshot` 现在带最近 50 条全部事件（含状态机迁移）。
- `.pending` 的 `display: flex` 覆盖 `[hidden]`，无待办时「需要你处理」空栏仍常驻，
  底部出现一条空白操作栏。
- 桌面启动器首次启动种一个已验收的演示 Run，打开页面时所有按钮都是灰的、
  也找不到新建入口；改为首次打开直接弹出「新建运行」。

## [0.5.0] - 2026-12-11

### Added

- CLI：`--version` / `-V`（与 `GET /health` 的 version 同源）、`--help` / `-h`；
  未知参数与拼错参数在五个子命令入口（run / resume / show / serve / serve --worker）一律明确报错并点名；
  `--real` / `--claude` 缺 provider CLI 时明确报错，不再静默降级 demo。
- 事件流：SSE 支持 `Last-Event-ID` 重连（只回放增量，优先于 `?after=`）；无游标时从尾部起播；
  新增 `GET /runs/{id}/events/page?after=&limit=` 游标分页；单 Run 事件保留水位
  （默认 5000 条，`--event-watermark` 可调，0 关闭），溢出事件归档为
  `<workspace>/.a7gent/events-archive/<run_id>.jsonl` 后删行，水位以下的请求返回 410 + 归档路径。
- 发布：根目录 `CHANGELOG.md`；`scripts/release.sh` 一键打包
  （release 构建 → 组装 dist 目录 → tar.gz + SHA256SUMS → 干净目录解包自测）。
- 计划导出：`run <template> --print-plan-json` 把模板生成的计划导出为 JSON（不执行）；
  `examples/` 提供三套模板的导出样例与非 Rust 的 Python 示例项目。
- 浏览器验收：`tests/browser/`（playwright + 系统 Chrome）生命周期与 R5 跨站用例。

### Fixed

- CLI `--approve` / `--accept` 放行人工门禁时未按 workspace 计算 git tree hash，
  导致带 `--cwd` 的 Run 必然误报「执行环境或检查配置已变化」。
- 事件游标取 `u64::MAX` 时：水位判断回绕（debug 构建 panic）改为饱和运算，
  分页 `after as i64` 符号回绕（返回全量）改为超界返回空页。
- `--event-watermark` 不带 `--db` 时不再被静默忽略（内存存储显式拒绝）。
- README 两处流程描述：`--print-plan-json` 的 feature 示例补 `--cwd`（需 checks.cfg）；
  Web 快速开始去掉 `--approve`（否则 Run 停在待验收而非人工门禁，页面无「放行」可点）。
- 真实 provider 下模板分析任务必然失败（E5 第二轮暴露）：适配器只把 Agent 最终回复登记为
  `report`，而 investigation / bug-fix / feature 的产物门禁使用语义化种类
  （`investigation_report` / `conclusion` / `root_cause` / `impact_analysis` / `design`）。
  任务声明**唯一**必需产物时，引擎按该种类登记该回复，下游上下文也按该 kind 选中；
  `diff` 仍只认 Core 从 Git 采集的 `git_diff`。
- bug-fix 的复现基线不再依赖 Agent 报告的命令退出码（Agent 用 `; echo $?` 就能把失败抹成 0）：
  workspace 有 `checks.cfg` 时，`test` 命令作为 `repro` 检查由引擎在派发任务时自跑并按
  Before 记录，Agent 自报的同名结果作废；该命令也不再按 After 重跑。
- `run --accept` 在 Run 已 Failed 时不再尝试验收，也不再打印误导性的「存储错误」。
- 返工重置原地把 Run 的 `generation` +1 做结果栅栏，但租约持有者缓存的 generation
  随之过期，导致持租约的 CLI 在返工后的下一轮续租/提交全部报「执行租约已失效」——
  被自己触发的返工 fence 出局（bug-fix 复验失败触发返工时必然中断）。
  现在引擎在返工后刷新缓存代，续租（`lease::renew_owned`）在**缓存租约尚未过期**
  且仍是同一 owner 时采用当前代重试；缓存已过期时即便同名 owner（重启的 worker）
  也不采纳，保持 R4 的接管 fencing。终审复审补齐两处残余：引擎 drive 期间续租过的
  租约同步回 supervisor（`sync_lease`，否则 drive 超过一个 TTL 后 supervisor 的
  陈旧缓存仍会被自己 fence 出局）；`renew_owned` 采纳与返工后的缓存刷新都同时
  要求**库中租约未过期**（过期的租约任何人都能获取，采纳它等于把执行权交回
  不确定的持有者）。

### Changed

- 产品版本号由 `0.1.0` 统一为 `0.5.0`（对应「v0.5 可信执行」）。

### 历史批次（回填）

- S0：止血补丁批 #1–#10——收口取消、复现门禁、返工缺口等已知问题。
- S0.5：收尾补丁——diff 指纹、超时、HTTP 层与返工提示。
- M12'：单一执行循环收敛（串行/并行差分测试、过程事件恰好一次、并行推进尊重 Run 终态）。
- M13'：执行所有权最小版 + CLI 续跑（LeaseClock、lease 与单写者锁、supervisor 续跑、
  `run` / `--plan` / `approve` / `accept`、双进程 resume）。
- M14'：可信交付与 UI 闭环（内容寻址产物、执行版本与基线冻结、checks.cfg 冻结、
  三态控制与复现审批、常驻 `serve --worker` 设备身份、活动流、Web UI 产物端点、
  E5 真模型纵向脚本——当时阻塞于环境）。

[0.5.0]: https://github.com/sevenhi/a7gent/releases/tag/v0.5.0
