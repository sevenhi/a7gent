// R5 跨站用例：全部用浏览器发出的真实请求断言（不用 curl 替代）。
//
// 1. 恶意 Origin 的写请求被拒（攻击页在另一个回环端口提供）。
// 2. 非回环 Host 的 GET 被拒（rebind.test 解析到 127.0.0.1 后导航读取）。
// 3. DNS rebinding 读尝试被拒（rebind.test 页面里 fetch /runs）。

import http from "node:http";
import path from "node:path";
import { chromium } from "playwright-core";
import {
  createRun,
  freePort,
  gitWorkspace,
  screenshot,
  snapshot,
  startServe,
  stopChild,
  tempRoot,
  waitForHealth,
  waitForRunState,
  waitUntil,
} from "./harness.mjs";

function startAttackerPage(port, html) {
  const server = http.createServer((req, res) => {
    res.writeHead(200, { "Content-Type": "text/html; charset=utf-8" });
    res.end(html);
  });
  return new Promise((resolve) => {
    server.listen(port, "127.0.0.1", () => resolve(server));
  });
}

export async function security(result) {
  const root = tempRoot("security");
  const workspace = path.join(root, "ws");
  gitWorkspace(workspace);
  const { db, runId } = createRun(root, workspace);
  const port = await freePort();
  const server = startServe(db, port);
  let browser;
  let attacker;
  try {
    await waitForHealth(port);
    const before = await waitForRunState(
      port,
      runId,
      (snap) => snap.tasks.some((t) => t.state === "awaiting_input"),
      "Run 停在人工门禁",
    );
    const awaiting = before.tasks.find((t) => t.state === "awaiting_input");

    // ---- 1. 恶意 Origin 的写请求 ----
    const attackerPort = await freePort();
    const attackHtml = `<!doctype html><meta charset="utf-8"><title>attacker</title>
<script>
  window.attempt = fetch("http://127.0.0.1:${port}/runs/${runId}/approve", {
    method: "POST",
    mode: "no-cors",
    headers: { "Content-Type": "text/plain" },
    body: JSON.stringify({ task_id: "${awaiting.task_id}" }),
  }).then(() => "sent", (e) => "error:" + e.message);
</script>`;
    attacker = await startAttackerPage(attackerPort, attackHtml);

    browser = await chromium.launch({
      channel: "chrome",
      headless: true,
      args: ["--no-proxy-server"],
    });
    const page = await browser.newPage();
    const responses = [];
    page.on("response", (response) => {
      if (response.url().includes(`/runs/${runId}/approve`)) {
        responses.push(response);
      }
    });
    await page.goto(`http://127.0.0.1:${attackerPort}/`);
    const status = await waitUntil("跨站写请求得到响应", async () => {
      const hit = responses.find((r) => r.url().includes("/approve"));
      return hit ? hit.status() : null;
    }, 15_000);
    if (status !== 403) {
      throw new Error(`跨站写请求应被拒（403），实际 ${status}`);
    }
    const after = await snapshot(port, runId);
    if (after.tasks.find((t) => t.task_id === awaiting.task_id)?.state !== "awaiting_input") {
      throw new Error("跨站写请求被拒后任务状态不应变化");
    }
    result.checks.push({
      name: "恶意 Origin 的写请求被拒",
      ok: true,
      detail: `POST /approve → 403，任务仍 awaiting_input（Origin http://127.0.0.1:${attackerPort}）`,
    });
    result.screenshots.push(await screenshot(page, "security-1-cross-site-write"));
    await page.close();

    // ---- 2/3. 非回环 Host 与 DNS rebinding ----
    const rebind = await chromium.launch({
      channel: "chrome",
      headless: true,
      args: [
        "--no-proxy-server",
        "--host-resolver-rules=MAP rebind.test 127.0.0.1",
      ],
    });
    try {
      const rpage = await rebind.newPage();
      // 静态页不校验 Host：先拿到 rebinding 域下的页面，模拟恶意站点。
      await rpage.goto(`http://rebind.test:${port}/`);
      const read = await rpage.evaluate(async () => {
        const res = await fetch("/runs");
        return { status: res.status, body: await res.text() };
      });
      if (read.status !== 403 || !read.body.includes("拒绝跨站读请求")) {
        throw new Error(`rebinding 读尝试应被拒（403），实际 ${read.status} ${read.body.slice(0, 120)}`);
      }
      result.checks.push({
        name: "DNS rebinding 读尝试被拒",
        ok: true,
        detail: "rebind.test 页面内 fetch /runs → 403 拒绝跨站读请求",
      });

      // 直接用非回环 Host 导航读取：同一道 Host 校验。
      const response = await rpage.goto(`http://rebind.test:${port}/runs`);
      if (!response || response.status() !== 403) {
        throw new Error(`非回环 Host 的 GET 应被拒（403），实际 ${response?.status()}`);
      }
      result.checks.push({
        name: "非回环 Host 的 GET 被拒",
        ok: true,
        detail: "http://rebind.test:PORT/runs → 403",
      });
      result.screenshots.push(await screenshot(rpage, "security-2-rebinding"));
    } finally {
      await rebind.close();
    }

    result.artifacts.push({ run_id: runId, db, workspace, port, attacker_port: attackerPort });
    return { runId, db };
  } finally {
    await stopChild(server);
    if (browser) await browser.close();
    if (attacker) await new Promise((resolve) => attacker.close(resolve));
  }
}
