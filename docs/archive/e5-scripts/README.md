# M14' E5 真实模型纵向 — 已闭环（2026-12-14）

> 0.5.0 发布候选包（2026-12-14，SHA256 `2e649151…2a572`，SRC：`db36277`）的干净机器验收步骤，
> 见 [`docs/archive/e5-checklist.md`](../e5-checklist.md)。本文档保留 M14' 的历史步骤与阻塞说明。

## 状态

**已闭环。** 2026-12-14 用发布候选包 `2e649151…2a572` 在干净 Ubuntu 24.04 机器上
跑完三模板真实模型纵向（investigation / bug-fix / feature 均「已验收」，零门禁失败、零返工），
证据见 [`docs/archive/e5-results/2026-12-14-ubuntu2404-clean-2e649151/`](../e5-results/2026-12-14-ubuntu2404-clean-2e649151/)。
第三轮 `d537f88c` 包同样通过，终审复审返工后重出包，以第四轮为准。下方步骤保留供复跑。

## 规格

上位方案退出标准 6（E4/E5 映射 §5）：
- investigation 模板 1 条
- bug-fix 模板 1 条（含一次返工）
- feature 模板 1 条
- 三条均真实调用 codex 或 claude CLI

## 恢复执行步骤

当网络恢复可用后：

### 1. investigation
```bash
cargo run -- run investigation "分析 a7gent 的 store.rs 模块结构" \
  --real --cwd . --db /tmp/e5_investigation.db --yes --approve --accept
```

### 2. bug-fix（含返工）
```bash
cargo run -- run bug-fix "修复 store.rs 中的拼写错误" \
  --real --cwd . --db /tmp/e5_bugfix.db --yes --approve
# 观察返工链路：repro → root_cause → fix → verify
# 确认复现门禁（前失败后通过）生效
```

### 3. feature
```bash
cargo run -- run feature "为 store.rs 添加 get_run_count 方法" \
  --real --cwd . --db /tmp/e5_feature.db --yes --approve --accept
```

## 预期验证点

- 三条均走完且 Run 终态为 Reviewing / Succeeded
- bug-fix 的复现门禁正确触发 ReproductionChanged
- 事件流包含真实 Agent 活动（非 demo fixture）
- diff 门禁对真实代码变更生效

## 当前环境

- cargo/rustc: 1.100.1
- codex CLI: 0.172.0（已安装）
- claude CLI: 2.1.332（已安装）
- 网络: DNS/TLS 不可达到 api.openai.com / api.anthropic.com
