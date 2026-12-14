// a7gent Web UI —— 零依赖，直接消费 /snapshot 与 /events(SSE)。
//
// 设计要点：
// 1. 首屏靠 snapshot 立刻有内容，不空等 SSE；没有运行时直接打开「新建运行」。
// 2. 状态用符号表达（✓ ● ○ ✗ —），不靠颜色单一通道。
// 3. 时间线同时显示活动与状态机迁移；活动默认显示人读摘要，原始细节折叠。
// 4. 等待处理的事项浮在底部，不随事件流滚走。
// 5. 新建运行、切换运行都在页面上完成，不再需要终端。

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
  runs: [],
  tasks: [],
  selected: null,
  events: [],
  pending: [],
  config: null,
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

function shortId(id) {
  return id?.startsWith("run-") ? id.slice(0, 12) : id;
}

function renderRunSelect() {
  const select = $("run-select");
  select.innerHTML = "";
  if (state.runs.length === 0) {
    const option = document.createElement("option");
    option.textContent = "（还没有运行）";
    option.value = "";
    option.disabled = true;
    select.appendChild(option);
    return;
  }
  // 新的在前，方便找到刚创建的那个。
  for (const run of [...state.runs].reverse()) {
    const option = document.createElement("option");
    option.value = run.run_id;
    const objective = run.objective ?? "";
    const title = objective.length > 36 ? `${objective.slice(0, 36)}…` : objective;
    option.textContent = `${shortId(run.run_id)} · ${run.state ?? "?"} · ${title}`;
    option.title = `${run.run_id}\n${objective}`;
    select.appendChild(option);
  }
  if (state.runId) select.value = state.runId;
}

function renderTasks() {
  const ul = $("task-list");
  ul.innerHTML = "";

  // 「全部」条目：清除任务过滤，回到整条 Run 的时间线。
  const all = document.createElement("li");
  all.className = "all";
  if (!state.selected) all.classList.add("active");
  const allLabel = document.createElement("span");
  allLabel.className = "all-label";
  allLabel.textContent = "全部";
  all.append(allLabel);
  all.addEventListener("click", () => {
    state.selected = null;
    renderTasks();
    renderEvents();
  });
  ul.appendChild(all);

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

function detailOf(e) {
  return e.detail && typeof e.detail === "object" ? e.detail : {};
}

function stateMove(detail) {
  const from = detail.from ?? "?";
  const to = detail.to ?? "?";
  return detail.reason ? `${from} → ${to}（${detail.reason}）` : `${from} → ${to}`;
}

// 把事件翻译成人能读懂的一句话。
function humanize(e) {
  const detail = detailOf(e);
  switch (e.kind) {
    case "task.activity":
      return e.summary || detail.activity || "活动";
    case "task.self_report":
      return detail.text || "提交自述报告";
    case "task.state_changed":
      return stateMove(detail);
    case "run.state_changed":
      return stateMove(detail);
    case "task.dispatched":
      return `第 ${detail.attempt ?? "?"} 次派发（${
        detail.owner ? String(detail.owner).slice(0, 8) : "未知 owner"
      }）`;
    case "task.approved":
      return "人工放行";
    case "plan.approved":
      return "计划已批准";
    case "run.accepted":
      return "已验收";
    case "run.cancelled":
      return detail.reason || "已取消";
    case "run.paused":
      return "已暂停";
    case "run.resumed":
      return "已继续";
    case "rework.triggered":
    case "rework.applied":
      return "触发返工";
    default:
      return e.summary || e.kind || "事件";
  }
}

function renderEvents() {
  const ol = $("events");
  ol.innerHTML = "";
  const items = state.selected
    ? state.events.filter((e) => e.task_id === state.selected)
    : state.events;

  $("timeline-title").textContent = state.selected
    ? `过程 · ${state.tasks.find((t) => t.task_id === state.selected)?.title ?? ""}`
    : "过程 · 全部";

  if (items.length === 0) {
    const li = document.createElement("li");
    li.className = "muted";
    li.textContent = state.runId
      ? "还没有活动记录。"
      : "还没有任何运行。点右上角「新建运行」开始。";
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
    kind.textContent = e.kind ?? e.activity ?? "event";

    const summary = document.createElement("span");
    summary.className = "summary";

    if (e.kind === "task.activity" && e.detail) {
      // 活动有原始细节时：摘要可见，细节折叠。
      const details = document.createElement("details");
      const sum = document.createElement("summary");
      sum.textContent = humanize(e);
      const pre = document.createElement("pre");
      pre.textContent =
        typeof e.detail === "string" ? e.detail : JSON.stringify(e.detail, null, 2);
      details.append(sum, pre);
      summary.appendChild(details);
    } else {
      summary.textContent = humanize(e);
    }

    li.append(time, kind, summary);
    ol.appendChild(li);
  }
  ol.scrollTop = ol.scrollHeight;
}

function renderRunMeta(snap) {
  const el = $("run-state");
  el.textContent = snap.state ?? "—";
  el.className = `state ${snap.state ?? ""}`;

  const terminal = ["accepted", "cancelled", "failed"].includes(snap.state);
  const hasRun = Boolean(state.runId);
  $("btn-pause").disabled = !hasRun || snap.state !== "running";
  $("btn-resume").disabled = !hasRun || snap.state !== "paused";
  $("btn-cancel").disabled = !hasRun || terminal;
  $("btn-accept").disabled = !hasRun || snap.state !== "reviewing";
}

function ingest(e) {
  if (!e || e.sequence == null) return;
  if (state.events.some((x) => x.sequence === e.sequence)) return;
  state.events.push(e);
  state.events.sort((a, b) => a.sequence - b.sequence);
}

async function refresh() {
  if (!state.runId) return;
  const { ok, body } = await json(`/runs/${state.runId}/snapshot`);
  if (!ok) return;
  state.tasks = body.tasks ?? [];
  state.lastSeq = Math.max(state.lastSeq, body.last_sequence ?? 0);

  for (const e of body.recent_events ?? []) ingest(e);

  // 顶部的运行下拉框也跟着状态走，避免显示上一次拉列表时的旧状态。
  const current = state.runs.find((run) => run.run_id === state.runId);
  if (current && (current.state !== body.state || current.objective !== body.objective)) {
    current.state = body.state;
    current.objective = body.objective;
    renderRunSelect();
  }

  renderRunMeta(body);
  renderTasks();
  renderEvents();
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

    ingest({
      sequence: evt.sequence,
      task_id: evt.task_id,
      ts_millis: evt.ts_millis,
      kind: evt.kind,
      activity: evt.payload?.activity,
      summary: evt.payload?.summary,
      detail:
        evt.kind === "task.activity" ? evt.payload?.detail : evt.payload,
    });
    if (evt.kind === "task.activity") {
      renderEvents();
    } else {
      // 状态机事件：刷新任务符号与 Run 状态。
      refresh();
    }
  };

  src.addEventListener("end", async () => {
    src.close();
    await refresh();
    await loadRuns();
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
    console.warn("事件流中断，正在重连…");
  };
}

async function loadConfig() {
  const { ok, body } = await json("/config");
  if (ok) state.config = body;
}

async function loadRuns() {
  const { ok, body } = await json("/runs");
  state.runs = ok ? body.runs ?? [] : [];
  renderRunSelect();
}

function selectRun(runId) {
  if (!runId || runId === state.runId) return;
  if (state.source) {
    state.source.close();
    state.source = null;
  }
  state.runId = runId;
  state.lastSeq = 0;
  state.selected = null;
  state.tasks = [];
  state.events = [];
  renderRunSelect();
  renderTasks();
  renderEvents();
  refresh().then(connect);
}

async function boot() {
  await loadConfig();
  await loadRuns();

  if (state.runs.length === 0) {
    $("timeline-title").textContent = "过程";
    renderRunMeta({});
    renderTasks();
    renderEvents();
    openNewRunDialog();
    return;
  }
  state.runId = state.runs[state.runs.length - 1].run_id;
  renderRunSelect();
  await refresh();
  connect();
}

// ---- 新建运行 ----

const DRAFT_KEY = ["a7gent", "new-run", "draft"].join(".");

function saveDraft() {
  try {
    localStorage.setItem(
      DRAFT_KEY,
      JSON.stringify({
        template: $("nr-template").value,
        cwd: $("nr-cwd").value,
        runtime: $("nr-runtime").value,
      })
    );
  } catch {
    // 隐私模式等场景不可用：忽略，不影响主流程。
  }
}

function restoreDraft() {
  let draft = null;
  try {
    draft = JSON.parse(localStorage.getItem(DRAFT_KEY) ?? "null");
  } catch {
    draft = null;
  }
  if (!draft) return;
  if (draft.template) $("nr-template").value = draft.template;
  if (draft.cwd) $("nr-cwd").value = draft.cwd;
  if (draft.runtime) $("nr-runtime").value = draft.runtime;
}

function markProviders() {
  const providers = state.config?.providers ?? {};
  for (const option of $("nr-runtime").options) {
    const available = providers[option.value] !== false;
    option.disabled = !available;
    if (option.dataset.label === undefined) option.dataset.label = option.textContent;
    option.textContent = available
      ? option.dataset.label
      : `${option.dataset.label}（未安装）`;
  }
  // 上次选的执行器现在不可用：退回演示。
  const current = $("nr-runtime").selectedOptions[0];
  if (current?.disabled) $("nr-runtime").value = "demo";
}

function openNewRunDialog() {
  const dialog = $("new-run-dialog");
  if (dialog.open) return;
  $("nr-hint").textContent = "feature 需要工作目录里有 checks.cfg。";
  if (state.config?.cwd && !$("nr-cwd").value) $("nr-cwd").value = state.config.cwd;
  restoreDraft();
  markProviders();
  if (state.config && state.config.driver === false) {
    $("nr-hint").textContent =
      "当前服务未启用执行驱动：创建后需要另行启动 worker 才会推进。";
  }
  dialog.showModal();
  $("nr-objective").focus();
}

async function submitNewRun(event) {
  event.preventDefault();
  const submit = $("nr-submit");
  const hint = $("nr-hint");
  const payload = {
    objective: $("nr-objective").value.trim(),
    template: $("nr-template").value,
    runtime: $("nr-runtime").value,
    cwd: $("nr-cwd").value.trim(),
  };
  if (!payload.objective) {
    hint.textContent = "目标不能为空。";
    return;
  }
  submit.disabled = true;
  hint.textContent = "正在创建…";
  try {
    const { ok, status, body } = await json("/runs", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(payload),
    });
    if (!ok) {
      hint.textContent = `创建失败（${status}）：${body.error ?? "未知错误"}`;
      return;
    }
    saveDraft();
    $("new-run-dialog").close();
    $("nr-objective").value = "";
    await loadRuns();
    state.runId = null;
    selectRun(body.run_id);
    if (body.warning) alert(body.warning);
    $("nr-hint").textContent = "feature 需要工作目录里有 checks.cfg。";
  } finally {
    submit.disabled = false;
  }
}

$("btn-new").addEventListener("click", openNewRunDialog);
$("nr-cancel").addEventListener("click", () => $("new-run-dialog").close());
$("new-run-form").addEventListener("submit", submitNewRun);

$("run-select").addEventListener("change", (event) => selectRun(event.target.value));

$("btn-cancel").addEventListener("click", () => {
  if (!state.runId) return;
  const reason = prompt("取消原因：", "用户在 UI 取消");
  if (reason === null) return;
  post(`/runs/${state.runId}/cancel`, { reason });
});

$("btn-pause").addEventListener("click", () => {
  if (state.runId) post(`/runs/${state.runId}/pause`);
});
$("btn-resume").addEventListener("click", () => {
  if (state.runId) post(`/runs/${state.runId}/resume`);
});
$("btn-accept").addEventListener("click", () => {
  if (state.runId) post(`/runs/${state.runId}/accept`);
});

$("btn-approve").addEventListener("click", () => {
  const first = state.pending[0];
  if (!first) return;
  post(`/runs/${state.runId}/approve`, { task_id: first.task_id });
});

boot();
