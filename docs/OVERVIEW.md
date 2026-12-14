# a7gent 总览

本文是 0.5.0 的产品能力总纲：能力状态矩阵（三档）、文档索引与发布流程。
详细历史见 [CHANGELOG.md](../CHANGELOG.md)，使用方式见 [README](../README.md)。

## 能力状态矩阵

三档口径：

- **结构（代码在位）** —— 实现已进主干，有单元/集成测试覆盖。
- **API（接口可用）** —— CLI 或 HTTP 接口已对外可用，行为在集成测试中锁定。
- **真实验收（运行证据）** —— 有真实运行证据（真实进程 / 真实浏览器 / 真实模型）。
  标注「演示执行器」表示链路已用脚本化证据跑通，但未用真实模型验收。

| 能力 | 结构 | API | 真实验收与证据指针 |
| --- | --- | --- | --- |
| Workflow 模板与任务图 | ✓ `src/workflow.rs`（investigation / bug-fix / feature） | ✓ `run <template>` | 演示执行器：acceptance 46 项；`release.sh` 解包自测跑通至「已验收」。真实模型：E5 已通过（发布候选包 `2e649151`，三模板均「已验收」），见下 |
| 计划导出与示例 | ✓ `run --print-plan-json`；`examples/` 三套模板计划 + 非 Rust Python 项目 | ✓ 导出 JSON 直接喂 `run --plan` | `print_plan_json_exports_template_plan`、`print_plan_json_rejects_plan_file`；Python 示例的 `compileall` / `unittest` 手工实测通过 |
| 门禁求值（产物 / diff / 复现 / 人工） | ✓ `src/plan.rs`、`src/engine.rs` | ✓ 状态机内置 | acceptance：`ac4_missing_artifact_blocks_success`、`ac5_reproduction_gate_rejects_unreproducible_fix`、`downstream_receives_upstream_artifacts`；E5 修复回归：`runtime_report_is_registered_under_declared_artifact_kind`（真实回复按任务声明种类登记）、`engine_runs_reproduction_baseline_and_ignores_agent_claim`（基线引擎自跑，Agent 谎报无效） |
| 单一执行循环 + 真实并行 | ✓ 串行/并行共用波次驱动循环 | ✓ `--parallel <n>` | `src/engine/tests/differential.rs` 串行/并行差分测试；`parallel_diff_gate_works_without_initial_commit` |
| 状态持久化与恢复 | ✓ `src/store.rs` + `src/migrations.rs`（SCHEMA_VERSION 10） | ✓ `run --db` / `resume` / `show` | `dual_process_resume_dispatches_only_once`、`b3_pause_then_resume_completes`、`cli_resume_continues_after_stopping_at_human_gate` |
| 执行所有权（租约 / generation / 文件锁） | ✓ lease、WorkspaceLock、RunSupervisor | ✓ `resume` / `serve --worker` | 双进程 resume 只派发一次；`worker_resumes_existing_run_without_creating_a_new_one`；返工后租约持有者不被自己 fence 出局（`renew_owned_adopts_current_generation_after_in_place_bump`、`cli_bug_fix_rework_survives_lease_generation_bump`）；drive 后租约同步回 supervisor、过期库中租约不采纳（`synced_engine_lease_survives_rework_beyond_original_ttl`、`renew_owned_does_not_adopt_expired_store_lease`） |
| Agent 运行时（Codex / Claude Code） | ✓ parser + 录制 fixture | ✓ `--real` / `--claude` | adapter_contract 15 项（含 fixture 回放）；CLI 缺失探测见 `real_without_provider_cli_errors_instead_of_demo_fallback`。真实模型：E5 已通过（codex-cli 0.177.4，三模板均「已验收」） |
| 事件流 SSE | ✓ `src/server.rs` `stream_events` | ✓ `GET /runs/{id}/events` | `m15_sse_last_event_id_wins_over_after_and_replays_only_increment`、`m15_sse_without_cursor_starts_from_tail`、`m15_slow_subscriber_does_not_block_other_connections`（真实 TCP） |
| 事件分页与保留水位 | ✓ `Store::events_page` / `enforce_event_watermark` 同事务归档 | ✓ `GET /runs/{id}/events/page`、`--event-watermark` | `m15_events_page_cursor_walks_the_whole_log`、`m15_requests_below_watermark_get_410_with_archive_reference`、`m15_huge_cursor_returns_empty_without_wrapping`；store 归档/翻页 3 项测试 |
| Web UI | ✓ `web/`（零依赖）；页面内新建 / 切换 Run、放行 / 验收、时间线显示全部事件 | ✓ `GET /`、`POST /runs`、`GET /config` | HTTP 集成：`bug_fix_through_http_middle_gate_completes`、`feature_through_http_middle_gate_completes`、`m16_web_create_run_*`（含自动拉起 driver 走完整条 Run）。真实浏览器：`tests/browser/`（0.5.0 进仓，执行结果见下） |
| 产物存储与读取 | ✓ 内容寻址、原子写、读一次校验 | ✓ `GET /runs/{id}/artifacts/{artifact_id}` | M14' 集成测试 + `server_security` GET Host/Origin 校验 |
| `checks.cfg` 项目检查 | ✓ 批准时冻结 hash + 快照 | ✓ `feature`、`bug-fix` 模板 | `non_rust_feature_runs_checks_config_commands`、`approve_plan_freezes_checks_config_into_runtime_snapshot`、`approve_plan_rejects_dangerous_checks_config_command`、`bug_fix_with_checks_injects_engine_baseline`（bug-fix 把 `test` 用作引擎自跑的复现基线） |
| 三态控制（accepted / applied / rejected） | ✓ 控制面 + 存储 | ✓ `POST /runs/{id}/{action}` | `m3_control_rejects_invalid_state_with_409`、`worker_continues_after_http_approve_and_accept` |
| 常驻 worker | ✓ `serve --worker` 稳定 device id + 文件锁 | ✓ `--worker --run <id>` | `worker_stays_alive_and_applies_idle_pause`、`device_id_is_stable_across_independent_worker_processes` |
| CLI 基本功 | ✓ 白名单参数解析、provider 探测 | ✓ `--version` / `--help` / 未知参数报错 | `tests/cli_basics.rs` 13 项；`--version` 与 `/health` 同源 |
| 打包与分发 | ✓ `scripts/release.sh` | ✓ tar.gz + SHA256SUMS | 实跑通过：干净目录解包自测三步（`--version` / demo run / serve `/health`） |
| 浏览器验收（含 R5 跨站） | ✓ `tests/browser/`（playwright-core + 系统 Chrome） | —（非产品接口） | 2026-12-11 全过：生命周期 5 断言（放行 2 次 → accepted → 产物端点 200）+ R5 3 断言（恶意 Origin 写 403、rebinding 读 403、非回环 Host GET 403）；`node run.mjs`，结果 JSON/截图在 `tests/browser/results/`（gitignore） |
| 设备 Fleet（注册 / 绑定） | ✓ 数据模型 + `fleet.rs` | 部分：`GET /devices`、`GET /runs/{id}/device` 只读 | 未接入调度（v0.6） |
| Planner v1 | — | — | v0.6 |
| 命令白名单与签名验证 | — | — | v0.6（当前是最小字面黑名单） |

### E5 真实模型纵向

**最终通过（2026-12-14 第四轮，候选包 `2e649151…2a572`，与发布二进制一致；干净 Ubuntu 24.04 机器，codex-cli 0.177.4）。**
三条纵向全部到达终态「已验收」，零门禁失败、零返工：

| 模板 | Run | 关键验证点 |
| --- | --- | --- |
| investigation | run-04be941f | 两任务全 Succeeded，产物门禁（`investigation_report` / `conclusion`）通过 |
| bug-fix | run-538b0b2f | 时间线出现引擎自跑基线 `复现基线: python3 -m unittest -q · 失败（缺陷已复现）`，修复后复验通过 |
| feature | run-f015a630 | `safe_div`（含 0.0 / -0.0 处理）+ 新用例全过，`checks.cfg` 冻结哈希落库 |

证据归档 `docs/archive/e5-results/2026-12-14-ubuntu2404-clean-2e649151/`；
第三轮（`d537f88c`）同样通过，但终审复审返工（drive 后租约同步）后重出包，以第四轮为准。
更早两轮（`dc345f39…` / `c2e56b96…`，均 Failed）暴露的三个引擎侧缺陷已修复并回归：
产物 kind 断链、复现基线依赖 Agent 裸退出码、返工后租约世代过期（见 CHANGELOG 0.5.0 Fixed）。
遗留观察（不阻断）：① bug-fix 首跑曾出现一次 codex 进程瞬时退出（后续轮次未复现），
建议后续给 `codex exec` 传 `approval_policy="never"`，并评估进程级失败重试；
② 无 `checks.cfg` 的项目仍走「从 Agent 命令推导基线」的旧路径。
E5 已闭环，0.5.0 按 D9 收口。

## 文档索引

| 文档 | 状态 | 内容 |
| --- | --- | --- |
| [README.md](../README.md) | 维护中 | 安装、快速开始、接口与安全模型摘要 |
| [CHANGELOG.md](../CHANGELOG.md) | 维护中 | 版本变更（Keep a Changelog） |
| [docs/OVERVIEW.md](OVERVIEW.md) | 维护中 | 本文：能力矩阵、文档索引、发布流程 |
| [docs/archive/M15-EXECUTION-PLAN-2026-12-11.html](archive/M15-EXECUTION-PLAN-2026-12-11.html) | 开发阶段 | M15' 开箱与发布准备（D1–D9、逐切片与验收映射） |
| [docs/archive/M14-EXECUTION-PLAN-2026-12-10.html](archive/M14-EXECUTION-PLAN-2026-12-10.html) | 开发阶段 | M14' 常驻 owner + 可信交付 + UI 闭环 |
| [docs/archive/M13-EXECUTION-PLAN-2026-12-09.html](archive/M13-EXECUTION-PLAN-2026-12-09.html) | 开发阶段 | M13' 执行所有权最小版 + CLI 续跑 |
| [docs/archive/M12-EXECUTION-PLAN-2026-12-07.html](archive/M12-EXECUTION-PLAN-2026-12-07.html) | 开发阶段 | M12' 单一执行循环收敛 |
| [docs/archive/a7gent-plan-2026-12-07.html](archive/a7gent-plan-2026-12-07.html) | 开发阶段 | 代码深度评审与后续路线 |
| [docs/archive/PLAN-v1.html](archive/PLAN-v1.html) / [评测记录](archive/PLAN-v1-REVIEW.html) | 开发阶段 | 架构总纲草案与评审 |
| [docs/archive/ANALYSIS-loopforge-codexhost.html](archive/ANALYSIS-loopforge-codexhost.html) | 开发阶段 | 外部项目分析与取舍依据 |
| [docs/archive/e5-scripts/README.md](archive/e5-scripts/README.md) | 已闭环 | E5 恢复执行步骤（2026-12-14 通过；保留供复跑） |

文档约定：新文档一律用 Markdown（GitHub 可直接阅读）；`docs/` 下存量 HTML 开发文档维持原样。
0.5.0 发布时已把「开发阶段」文档（里程碑执行方案、评审记录、架构草案、E5 脚本与证据）
移入 `docs/archive/`；仓库根只保留 README、CHANGELOG 与 `docs/OVERVIEW.md`。

## 发布流程

1. **门禁**：`cargo fmt --check`、`cargo clippy --all-targets -- -D warnings`、`cargo test` 全绿。
2. **打包**：`./scripts/release.sh` —— 校验工作区干净 → release 构建 → 组装
   `dist/a7gent-<version>-<target>/`（二进制 + README + LICENSE + CHANGELOG + `examples/`）→
   tar.gz + SHA256SUMS（附构建机 libc / 工具链与产物 ldd 清单）→ 干净目录解包自测
   （`--version` / demo run / serve `/health`）。
3. **兼容性**：产物依赖构建机 glibc（构建基线 glibc 2.36 / Debian 12）。目标机更旧时按
   `scripts/release.sh` 头部注释切换 musl 静态目标重出；真实兼容性以目标机实测为准。
4. **发布**：合并 `main`（ff-only）→ annotated tag `v0.5.0` → GitHub Release 附 tar.gz 与
   SHA256SUMS。E5 未闭环时，打 tag 须显式确认「带 E5 欠账发布」。
5. **文档**：CHANGELOG 按版本记录；能力矩阵与 README 数字以实测回填；开发阶段文档移入
   `docs/archive/`。
