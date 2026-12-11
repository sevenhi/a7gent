// 生命周期用例：真实 serve/worker + demo 执行器，浏览器完成放行与验收。
//
// 断言全部来自页面与浏览器发出的请求：
// 创建 → 观察执行（SSE/活动流）→ 放行人工门禁 → 续跑 → 验收 → 终态。

import path from "node:path";
import { chromium } from "playwright-core";
import {
  createRun,
  firstArtifactId,
  freePort,
  gitWorkspace,
  screenshot,
  snapshot,
  startServe,
  startWorker,
  stopChild,
  tempRoot,
  waitForHealth,
  waitForRunState,
  waitUntil,
} from "./harness.mjs";

export async function lifecycle(result) {
  const root = tempRoot("lifecycle");
  const workspace = path.join(root, "ws");
  gitWorkspace(workspace);
  const { db, runId } = createRun(root, workspace);

  const port = await freePort();
  const server = startServe(db, port);
  const worker = startWorker(db, runId);
  let browser;
  try {
    await waitForHealth(port);
    await waitForRunState(
      port,
      runId,
      (snap) => snap.tasks.some((t) => t.state === "awaiting_input"),
      "Run 停在人工门禁",
    );

    browser = await chromium.launch({
      channel: "chrome",
      headless: true,
      args: ["--no-proxy-server"],
    });
    const context = await browser.newContext();
    const page = await context.newPage();
    const sseRequests = [];
    page.on("request", (request) => {
      if (request.url().includes(`/runs/${runId}/events`)) {
        sseRequests.push(request.url());
      }
    });

    await page.goto(`http://127.0.0.1:${port}/`);
    await page.waitForFunction(
      () => document.querySelectorAll("#task-list li").length > 0,
      null,
      { timeout: 15_000 },
    );

    // 1. 页面反映了 Run 与人工门禁。
    await page.waitForSelector("#pending:not([hidden])", { timeout: 15_000 });
    const pendingText = await page.textContent("#pending-text");
    if (!pendingText.includes("需要你处理")) {
      throw new Error(`待处理提示不符合预期：${pendingText}`);
    }
    const stateText = (await page.textContent("#run-state"))?.trim();
    if (stateText === "—") {
      throw new Error("页面没有拿到 Run 状态");
    }
    const shotPending = await screenshot(page, "lifecycle-1-pending");
    result.checks.push({ name: "页面加载 Run 并显示人工门禁", ok: true, detail: pendingText });

    // 2. 活动流可见（首屏 snapshot + SSE 增量）。
    const eventCount = await page.locator("#events li").count();
    if (eventCount === 0) {
      throw new Error("活动流为空");
    }
    await waitUntil("SSE 连接建立", async () => sseRequests.length > 0, 10_000);
    result.checks.push({
      name: "活动流与 SSE 连接",
      ok: true,
      detail: `${eventCount} 条活动；SSE ${sseRequests[0]}`,
    });

    // 3. 逐个放行人工门禁（审查 → 用户验收），直到 Run 进入 reviewing。
    let approvals = 0;
    while (approvals < 4) {
      const snap = await snapshot(port, runId);
      if (snap.state === "reviewing") break;
      const awaiting = snap.tasks.find((t) => t.state === "awaiting_input");
      if (!awaiting) {
        await page.waitForTimeout(200);
        continue;
      }
      await page.waitForSelector("#pending:not([hidden])", { timeout: 15_000 });
      await page.click("#btn-approve");
      await waitUntil(`放行 ${awaiting.title}`, async () => {
        const after = await snapshot(port, runId);
        return after.tasks.find((t) => t.task_id === awaiting.task_id)?.state !== "awaiting_input";
      }, 20_000);
      approvals += 1;
    }
    if (approvals === 0) {
      throw new Error("没有通过页面放行任何人工门禁");
    }
    await waitForRunState(port, runId, (snap) => snap.state === "reviewing", "Run 进入待验收");
    result.checks.push({ name: "页面放行人工门禁并续跑到待验收", ok: true, detail: `放行 ${approvals} 次` });

    // 4. 页面点击验收 → 终态 accepted。
    await page.waitForFunction(
      () => !document.getElementById("btn-accept").disabled,
      null,
      { timeout: 15_000 },
    );
    await page.click("#btn-accept");
    const accepted = await waitForRunState(
      port,
      runId,
      (snap) => snap.state === "accepted",
      "Run 验收通过",
    );
    await waitUntil("页面状态更新为 accepted", async () => {
      const text = (await page.textContent("#run-state"))?.trim();
      return text === "accepted";
    }, 15_000);
    const failedGlyphs = await page.locator("#task-list .glyph.fail").count();
    if (failedGlyphs > 0) {
      throw new Error(`终态仍有失败任务：${failedGlyphs}`);
    }
    const shotAccepted = await screenshot(page, "lifecycle-2-accepted");
    result.checks.push({
      name: "页面验收至 accepted",
      ok: true,
      detail: `${accepted.tasks.length} 个任务，无失败`,
    });

    // 5. 产物 / diff 阅读端点在浏览器里真实可达。
    const artifactId = firstArtifactId(db, runId, "text_report");
    const artifact = await page.evaluate(async ({ runId, artifactId }) => {
      const res = await fetch(`/runs/${runId}/artifacts/${artifactId}`);
      return { status: res.status, body: await res.text() };
    }, { runId, artifactId });
    if (artifact.status !== 200 || !artifact.body.includes("模拟完成")) {
      throw new Error(`产物读取失败：${artifact.status} ${artifact.body.slice(0, 120)}`);
    }
    result.checks.push({
      name: "产物阅读端点（浏览器 fetch）",
      ok: true,
      detail: `${artifactId} → 200，${artifact.body.length} 字节`,
    });

    result.screenshots.push(shotPending, shotAccepted);
    result.artifacts.push({ run_id: runId, db, workspace, port, screenshot: shotAccepted });
    return { runId, db, workspace, port, root, server };
  } finally {
    await stopChild(worker);
    await stopChild(server);
    if (browser) await browser.close();
  }
}
