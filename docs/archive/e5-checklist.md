# a7gent 0.5.0 E5 干净机器验收清单

> **状态（2026-12-14）：已通过。** 发布候选包 `2e649151…2a572` 三模板真实模型纵向全部「已验收」
> （零门禁失败、零返工），证据见 `docs/archive/e5-results/2026-12-14-ubuntu2404-clean-2e649151/`。
> 本清单保留供复跑。

E5 = 在**没有源码仓库、没有 cargo** 的干净机器上，只按发布产物与本文档完成
「安装 → 三模板真实模型纵向」，中途不需要查源码。

- 候选产物：`a7gent-0.5.0-x86_64-unknown-linux-gnu.tar.gz`
- 校验文件：`SHA256SUMS`（附构建机 glibc、内核、工具链与产物 `ldd` 清单）
- 判定口径：见 `docs/archive/M15-EXECUTION-PLAN-2026-12-11.html` D8；E5 是 0.5.0 第一条退出标准

## 0. 前提条件

| 项 | 要求 | 自检命令 |
| --- | --- | --- |
| 系统 | x86_64 Linux，glibc ≥ 2.36（构建机 Debian 12 / glibc 2.36） | `ldd --version \| head -1` |
| Provider CLI | `codex` 或 `claude` 已安装且**已登录**，网络可达对应 API | `codex --version` / `claude --version` |
| 其他 | `git`、`python3`（本清单的示例工作区用 Python） | `git --version; python3 --version` |

glibc 低于 2.36 时二进制会报 `GLIBC_2.36 not found`：**不要继续**，记录
`ldd --version` 输出并回报，改用 musl 静态目标重出候选包（见 `scripts/release.sh` 头部决策树）。

## 1. 安装

```bash
mkdir -p ~/a7gent-e5 && cd ~/a7gent-e5
# 把 tar.gz 与 SHA256SUMS 放到本目录后：
sha256sum -c SHA256SUMS
tar xzf a7gent-0.5.0-x86_64-unknown-linux-gnu.tar.gz
install -m 755 a7gent-0.5.0-x86_64-unknown-linux-gnu/a7gent ~/.local/bin/a7gent
a7gent --version          # 期望: a7gent 0.5.0
```

## 2. 准备示例工作区（真实 Agent 需要一个 git 仓库）

```bash
cd ~/a7gent-e5
cp -r a7gent-0.5.0-x86_64-unknown-linux-gnu/examples/non-rust-python ws
cd ws
git init -q && git config user.email e5@test && git config user.name e5
git add . && git commit -qm init
cd ..
```

## 3. investigation（真实模型）

```bash
cd ~/a7gent-e5
a7gent run investigation "分析 calc.py 的结构与测试覆盖" \
  --real --cwd ws --db e5-investigation.db --yes --approve --accept \
  2>&1 | tee investigation.log
```

观察点：

- [ ] 终态 `结果: 已验收`
- [ ] 时间线里是真实 Agent 活动（不是 `模拟完成`）
- [ ] 产物 / 检查 / 评审计数与任务角色匹配（`a7gent show <run-id> --db e5-investigation.db`）

## 4. bug-fix（含复现门禁与返工）

先植入一个真实缺陷（`sub` 返回加法，单元测试基线必失败）：

```bash
cd ~/a7gent-e5
printf 'def add(a, b):\n    return a + b\n\ndef sub(a, b):\n    return a + b\n' > ws/calc.py
git -C ws commit -qam "introduce sub bug"
a7gent run bug-fix "修复 calc.py 中 sub 的错误实现" \
  --real --cwd ws --db e5-bugfix.db --yes --approve --accept \
  2>&1 | tee bugfix.log
```

观察点：

- [ ] 复现任务：时间线出现 `复现基线: python3 -m unittest -q · 失败（缺陷已复现）`——
      基线由**引擎自跑**（不依赖 Agent 的命令退出码），基线检查**前失败**，
      修复后**后通过**（ReproductionChanged 生效）
- [ ] 实施修复产出 diff 门禁证据（`产物` 计数 ≥ 1）
- [ ] 若验证被驳回并重新派发，记录返工链路（`task.rejected` / 重新执行事件）；
      真实模型一次通过时如实记录「未触发返工」，不要伪造
- [ ] 终态 `结果: 已验收`

## 5. feature（含 checks.cfg 冻结）

```bash
cd ~/a7gent-e5
a7gent run feature "为 calc 增加 safe_div（除零返回 None）" \
  --real --cwd ws --db e5-feature.db --yes --approve --accept \
  2>&1 | tee feature.log
```

观察点：

- [ ] 批准计划时 `checks.cfg` 被冻结（时间线有快照/hash 记录）
- [ ] 实现任务的检查用 `python3 -m unittest -q`、`python3 -m compileall` 跑通
- [ ] 终态 `结果: 已验收`
- [ ] `ws` 中出现 `safe_div` 实现（`grep -n safe_div ws/calc.py`）

## 6. 浏览器验收（可选）

开发机已用系统 Chrome 跑通两套用例（生命周期 + R5 跨站）。若需在本地机复核：

```bash
# 需要仓库源码、Node 18+、系统 Chrome、python3
cd tests/browser && npm install && npm test
```

## 7. 证据回传

把以下文件/输出打包回传（不要只回传截图，保留原始日志）：

- `investigation.log`、`bugfix.log`、`feature.log`
- 三个 Run 的 `a7gent show <run-id> --db <db>` 输出
- `sha256sum -c SHA256SUMS` 与 `a7gent --version` 的输出
- 安装机的 `ldd --version`、`uname -a`

回传后归档到仓库 `docs/e5-results/`，并把 `docs/archive/e5-scripts/README.md` 与
`docs/OVERVIEW.md` 的「阻塞（环境）」改为实测结论。

## 8. 判定

- **全部勾选** → E5 通过，0.5.0 可按 D9 收口（打 tag 仍需用户确认）。
- **provider 安装/登录/网络不可达** → E5 记「阻塞（环境）」：其余退出标准照常判定，
  0.5.0 属于**条件收口（带欠账）**，打 tag 与 GitHub Release 必须由用户显式确认
  「带 E5 欠账发布」后才能执行。
- **二进制无法启动（glibc）/ 产物缺失** → 记录完整报错，回到打包环节重出候选包，
  此时 E5 尚未开始，不算欠账。
