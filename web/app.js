// a7gent Web UI —— 零依赖，直接消费 /snapshot 与 /events(SSE)。
//
// 设计要点：
// 1. 首屏靠 snapshot 立刻有内容，不空等 SSE。
// 2. 状态用符号表达（✓ ● ○ ✗ —），不靠颜色单一通道。
// 3. 活动默认显示人读摘要，原始命令折叠。
// 4. 等待处理的事项浮在底部，不随事件流滚走。

const GLYPH = {
  succeeded: { ch: "✓", cls: "ok" },
  running: { ch: "●", cls: "running" },
  ready: { ch: "●", cls: "running" },
  pending: { ch: "○", cls: "idle" },
  awaiting_input: { ch: "◉", cls: "wait" },
  failed: { ch: "✗", cls: "fail" },
  skipped: { ch: "—", cls: "idle" },
  cancelled: { ch: "—", cls: "idle" },
};

const state = {
  runId: null,
  lastSeq: 0,
  source: null,
  tasks: [],
  selected: null,
  activity: new Map(), // task_id -> [event]
  pending: [],
};

const $ = (id) => document.getElementById(id);

async function json(url, opts) {
  const res = await fetch(url, opts);
  const text = await res.text();
  let body;
  try {
    body = JSON.parse(text);
  } catch {
    body = { error: text };
  }
  return { ok: res.ok, status: res.status, body };
}

async function post(path, payload) {
  const { ok, status, body } = await json(path, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload ?? {}),
  });
  if (!ok) {
    alert(`操作失败（${status}）：${body.error ?? "未知错误"}`);
    return null;
  }
  await refresh();
  return body;
}

function glyphFor(taskState) {
  return GLYPH[taskState] ?? { ch: "?", cls: "idle" };
}

function renderTasks() {
  const ul = $("task-list");
  ul.innerHTML = "";
  for (const t of state.tasks) {
    const li = document.createElement("li");
    if (state.selected === t.task_id) li.classList.add("active");

    const g = glyphFor(t.state);
    const glyph = document.createElement("span");
    glyph.className = `glyph ${g.cls}`;
    glyph.textContent = g.ch;

    const title = document.createElement("span");
    title.textContent = t.title;

    const role = document.createElement("span");
    role.className = "role";
    role.textContent = t.role;

    li.append(glyph, title, role);
    li.title = `${t.title}（${t.role}）· 产物 ${t.artifacts} / 检查 ${t.checks} / 评审 ${t.reviews}`;
    li.addEventListener("click", () => {
      state.selected = t.task_id;
      renderTasks();
      renderEvents();
    });
    ul.appendChild(li);
  }

  // 待处理事项：等待人工确认的任务。
  state.pending = state.tasks.filter((t) => t.state === "awaiting_input");
  const bar = $("pending");
  if (state.pending.length > 0) {
    bar.hidden = false;
    $("pending-text").textContent = `需要你处理：${state.pending
      .map((t) => t.title)
      .join("、")}`;
  } else {
    bar.hidden = true;
  }
}

function fmtTime(ms) {
  if (!ms) return "--:--:--";
  const d = new Date(ms);
  return d.toLocaleTimeString("zh-CN", { hour12: false });
}

function renderEvents() {
  const ol = $("events");
  ol.innerHTML = "";
  const items = state.selected
    ? state.activity.get(state.selected) ?? []
    : [...state.activity.values()].flat().sort((a, b) => a.sequence - b.sequence);

  $("timeline-title").textContent = state.selected
    ? `过程 · ${state.tasks.find((t) => t.task_id === state.selected)?.title ?? ""}`
    : "过程 · 全部";

  if (items.length === 0) {
    const li = document.createElement("li");
    li.className = "muted";
    li.textContent = "还没有活动记录。";
    ol.appendChild(li);
    return;
  }

  for (const e of items) {
    const li = document.createElement("li");
    const time = document.createElement("span");
    time.className = "time";
    time.textContent = fmtTime(e.ts_millis);

    const kind = document.createElement("span");
    kind.className = "kind";
    kind.textContent = e.activity ?? e.kind;

    const summary = document.createElement("span");
    summary.className = "summary";

    if (e.detail) {
      // 有原始细节时：摘要可见，细节折叠。
      const details = document.createElement("details");
      const sum = document.createElement("summary");
      sum.textContent = e.summary || "(无摘要)";
      const pre = document.createElement("pre");
      pre.textContent = typeof e.detail === "string" ? e.detail : JSON.stringify(e.detail, null, 2);
      details.append(sum, pre);
      summary.appendChild(details);
    } else {
      summary.textContent = e.summary || e.kind;
    }

    li.append(time, kind, summary);
    ol.appendChild(li);
  }
  ol.scrollTop = ol.scrollHeight;
}

function renderRunMeta(snap) {
  $("workflow").textContent = snap.workflow ? `${snap.workflow} v${snap.workflow_version}` : "";
  const el = $("run-state");
  el.textContent = snap.state ?? "—";
  el.className = `state ${snap.state ?? ""}`;

  const terminal = ["accepted", "cancelled", "failed"].includes(snap.state);
  $("btn-pause").disabled = snap.state !== "running";
  $("btn-resume").disabled = snap.state !== "paused";
  $("btn-cancel").disabled = terminal;
  $("btn-accept").disabled = snap.state !== "reviewing";
}

async function refresh() {
  if (!state.runId) return;
  const { ok, body } = await json(`/runs/${state.runId}/snapshot`);
  if (!ok) return;
  state.tasks = body.tasks ?? [];
  if (!state.selected && state.tasks.length > 0) state.selected = state.tasks[0].task_id;

  // snapshot 里的 recent_events 只用于首屏补空白，去重交给 sequence。
  for (const e of body.recent_events ?? []) {
    ingest(e);
    state.lastSeq = Math.max(state.lastSeq, e.sequence);
  }
  renderRunMeta(body);
  renderTasks();
  renderEvents();
}

function ingest(e) {
  if (!e.task_id) return;
  const list = state.activity.get(e.task_id) ?? [];
  if (list.some((x) => x.sequence === e.sequence)) return;
  list.push(e);
  list.sort((a, b) => a.sequence - b.sequence);
  state.activity.set(e.task_id, list);
}

function connect() {
  if (state.source) state.source.close();
  const src = new EventSource(`/runs/${state.runId}/events?after=${state.lastSeq}`);
  state.source = src;

  src.onmessage = (msg) => {
    let evt;
    try {
      evt = JSON.parse(msg.data);
    } catch {
      return;
    }
    state.lastSeq = Math.max(state.lastSeq, evt.sequence ?? 0);

    if (evt.kind === "task.activity") {
      ingest({
        sequence: evt.sequence,
        task_id: evt.task_id,
        ts_millis: evt.ts_millis,
        activity: evt.payload?.activity,
        summary: evt.payload?.summary,
        detail: evt.payload?.detail,
      });
      renderEvents();
    } else {
      // 状态机事件：刷新任务符号。
      refresh();
    }
  };

  src.addEventListener("end", async () => {
    src.close();
    await refresh();
  });

  src.onerror = async () => {
    // 游标低于保留水位时服务端返回 410（历史已归档）；EventSource 看不到
    // 状态码，用分页端点探测一次，命中就提示归档并停止重连。
    try {
      const res = await fetch(
        `/runs/${state.runId}/events/page?after=${state.lastSeq}&limit=1`
      );
      if (res.status === 410) {
        const body = await res.json().catch(() => ({}));
        const li = document.createElement("li");
        li.className = "muted";
        li.textContent =
          "较早的事件已超出保留水位并归档" +
          (body.archive ? `：${body.archive}` : "") +
          "，需要时请人工取阅。";
        $("events").prepend(li);
        src.close();
        state.source = null;
        return;
      }
    } catch {
      // 网络仍不可用：交给 EventSource 自动重连。
    }
    // EventSource 会自动重连；这里只提示。
    console.warn("事件流中断，正在重连…");
  };
}

async function boot() {
  const { ok, body } = await json("/runs");
  if (!ok || !body.runs || body.runs.length === 0) {
    $("timeline-title").textContent = "没有运行记录";
    const ol = $("events");
    ol.innerHTML =
      '<li class="muted">还没有任何运行。先用 <code>a7gent run ... --db ./a7gent.db</code> 跑一次。</li>';
    return;
  }
  state.runId = body.runs[body.runs.length - 1].run_id;
  await refresh();
  connect();
}

$("btn-cancel").addEventListener("click", () => {
  const reason = prompt("取消原因：", "用户在 UI 取消");
  if (reason === null) return;
  post(`/runs/${state.runId}/cancel`, { reason });
});

$("btn-pause").addEventListener("click", () => post(`/runs/${state.runId}/pause`));
$("btn-resume").addEventListener("click", () => post(`/runs/${state.runId}/resume`));
$("btn-accept").addEventListener("click", () => post(`/runs/${state.runId}/accept`));

$("btn-approve").addEventListener("click", () => {
  const first = state.pending[0];
  if (!first) return;
  post(`/runs/${state.runId}/approve`, { task_id: first.task_id });
});

boot();
