# a7gent v0.4 开发方案：Web UI + 可操作 API

## 0. 为什么先做 UI 而不是 ACP

上一轮遗留两个方向：

| 方向 | 收益 | 代价 |
|---|---|---|
| 通用 ACP 适配 | 减少重复 parser | 需要新增依赖或手写 ACP 客户端；不改变用户可见价值 |
| Web UI + 可操作 API | **直接兑现产品核心价值**：把 Agent 执行过程渲染出来、可干预 | 需要后端补几个端点 + 前端 |

`snapshot` + `events` 已经够用，UI 能立刻验证“过程可视化”这个核心假设是否成立。
ACP 留到 v0.5。

## 1. 当前后端能力与缺口

已有（v0.3）：

```
GET /health
GET /runs
GET /runs/{id}/snapshot     任务状态 + 证据计数 + last_sequence
GET /runs/{id}/events?after  SSE 历史补齐 + 增量推送 + end 事件
```

缺口：

| # | 缺口 | 后果 |
|---|---|---|
| G1 | 无静态文件服务 | UI 无处加载 |
| G2 | snapshot 不含活动事件 | 首屏要等 SSE 才有内容 |
| G3 | 无写端点 | UI 只能看，不能放行/取消 |
| G4 | 无 CORS 预检处理 | 浏览器跨端口调试会被拦 |
| G5 | 事件里 `detail` 太大时直接内联 | 单条 SSE 可能几十 KB |

## 2. 后端改动

### 2.1 静态文件（G1）

```
GET /            → 内嵌 index.html
GET /app.js      → 内嵌 app.js
GET /style.css   → 内嵌 style.css
```

用 `include_str!` 内嵌，**不引入新依赖**，二进制自带 UI。
这套 UI 只读本地 SQLite + SSE，不需要构建步骤。

### 2.2 snapshot 扩展（G2）

```json
{
  "run_id": "...",
  "state": "running",
  "tasks": [...],
  "recent_events": [ { "sequence": 12, "kind": "task.activity", ... } ],
  "last_sequence": 42
}
```

`recent_events` 取最近 50 条 `task.activity`（不含状态机事件），让首屏立刻有内容。

### 2.3 写端点（G3）

```
POST /runs/{id}/approve          body: {"task_id": "..."}  放行一个人工门禁
POST /runs/{id}/accept                                     验收（需 Reviewing）
POST /runs/{id}/cancel           body: {"reason": "..."}
POST /runs/{id}/pause
POST /runs/{id}/resume
```

全部返回 `{"ok": true}` 或 `{"ok": false, "error": "..."}`。
失败用 409（状态不允许）而非 500。

**安全**：写端点默认只接受 `127.0.0.1` 来源（见 2.5）。

### 2.4 CORS 预检（G4）

处理 `OPTIONS`，返回 `Access-Control-Allow-Methods` 与 `Headers`。

### 2.5 本地写保护

服务启动时记录 `bind` 是否为回环地址。**非回环时必须显式传 `--allow-remote-writes`**，
否则写端点返回 403。理由：写端点会驱动真实 Agent 执行任意命令。

### 2.6 事件瘦身（G5）

SSE 推送时，`detail` 超过 4KB 时只发 `{"truncated": true, "size": N}`，
完整内容通过 `GET /runs/{id}/events/{seq}` 单取。

## 3. 前端设计

### 3.1 形态

单页、零构建、零依赖：

```
web/index.html
web/app.js
web/style.css
```

用原生 ES Module + `EventSource`。不引入 React/Vue：这一阶段目标是**验证信息架构**，
不是做产品级前端。

### 3.2 信息架构

```text
┌─────────────────────────────────────────────────────┐
│ a7gent          Run 状态: running    [暂停][取消]    │
├──────────────┬──────────────────────────────────────┤
│ 任务列表      │ 过程时间线（当前选中任务）             │
│              │                                       │
│ ✓ 复现问题    │ 10:21 阅读 src/scheduler.rs           │
│ ✓ 定位根因    │ 10:23 找到未取消的定时器               │
│ ● 实施修复    │ 10:26 修改 scheduler.rs +32 −8        │
│ ○ 同场景复验  │ 10:28 运行命令: pnpm test · 失败       │
│ ○ 独立审查    │ 10:31 修正取消分支                     │
│ ○ 用户验收    │ 10:33 原始复现通过                     │
├──────────────┴──────────────────────────────────────┤
│ 需要你处理: [放行「用户验收」]                         │
└─────────────────────────────────────────────────────┘
```

三条硬要求：

1. **状态用符号表达**：`✓` 成功 / `●` 进行中 / `○` 待办 / `✗` 失败 / `—` 跳过。
2. **活动必须是人读摘要**，原始命令折叠在 `<details>` 里。
3. **审批浮在底部**，不随事件流滚走（对应 Antumi 的做法）。

### 3.3 数据流

```text
加载 → GET /runs → 选第一个 → GET snapshot（渲染骨架 + recent_events）
     → EventSource /events?after=last_sequence
     → 每条事件：若 task.activity 则追加到时间线；若是 state_changed 则更新任务符号
     → event: end 则关闭连接并显示终态
```

断线：`EventSource` 自带重连；重连后从内存里最后 `sequence` 续。

### 3.4 不做的事

- 不做多 Run 切换（v0.5）
- 不做 diff 渲染（需要后端算 diff，独立一轮）
- 不做文件树/终端（属于 IDE 能力，不是编排核心）
- 不做鉴权（本地回环 + 写保护足够本阶段）

## 4. 验收标准

| # | 标准 | 验证方式 |
|---|---|---|
| U1 | `GET /` 返回 HTML，含 `app.js` 引用 | 真实 HTTP |
| U2 | snapshot 含 `recent_events`，首屏无需等 SSE | 真实 HTTP |
| U3 | `POST /approve` 能放行人工门禁，状态更新 | 真实 HTTP + 重新读 snapshot |
| U4 | `POST /cancel` 后 Run=cancelled，任务无 Running | 真实 HTTP |
| U5 | 非法状态的操作返回 409 且不改状态 | 真实 HTTP |
| U6 | 非回环 bind 且未加 `--allow-remote-writes` 时写端点 403 | 真实 HTTP |
| U7 | 超过 4KB 的 `detail` 在 SSE 中被瘦身 | 单元测试 |
| U8 | 浏览器可打开并看到任务与活动（人工确认一次） | 手工 |

U1–U7 自动化，U8 由我在真实服务上打开验证 DOM 结构（不依赖人的眼睛）。

## 5. 执行顺序

```
S1  server: 静态文件 + CORS + 写端点 + 写保护
S2  server: snapshot 增加 recent_events；SSE 事件瘦身
S3  web: index.html / style.css / app.js
S4  tests/server.rs 补 U1–U7
S5  真实端到端：起服务 → 跑真实 Agent → 浏览器侧 DOM 断言
```

每步结束跑 `cargo fmt && cargo clippy --all-targets && cargo test`。

## 6. 风险

- 手写 HTTP 的 POST 解析要处理 `Content-Length` 与 body，容易漏读导致连接挂住。必须读完 body 再响应。
- 写端点会驱动真实执行，**误触代价高**：所有写操作都要在响应里回传操作后的状态，便于确认。
- 内嵌静态资源会增加二进制体积（预计 < 50KB），可接受。
- 这套 UI 是验证性质的，不做组件化；如果信息架构验证通过，v0.5 再换正经前端框架。
