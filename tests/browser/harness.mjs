// 浏览器验收公共工具：起真实 serve/worker、临时 git 工作区、等待与结果落盘。
//
// 约定：
// - 被测二进制默认 target/debug/a7gent，可用 A7GENT_BIN 覆盖（release 产物亦可）。
// - 浏览器用系统 Chrome（playwright channel: "chrome"），不下载浏览器。
// - 结果 JSON 与截图落 tests/browser/results/（gitignore）。

import { spawn, spawnSync } from "node:child_process";
import fs from "node:fs";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";

export const here = path.dirname(fileURLToPath(import.meta.url));
export const repoRoot = path.resolve(here, "../..");
export const resultsDir = path.join(here, "results");

export function binary() {
  const bin = process.env.A7GENT_BIN ?? path.join(repoRoot, "target/debug/a7gent");
  if (!fs.existsSync(bin)) {
    throw new Error(`找不到二进制 ${bin}，先运行 cargo build 或设置 A7GENT_BIN`);
  }
  return bin;
}

export function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

export async function waitUntil(label, fn, timeoutMs = 20_000) {
  const deadline = Date.now() + timeoutMs;
  let lastError;
  while (Date.now() < deadline) {
    try {
      const value = await fn();
      if (value) return value;
    } catch (error) {
      lastError = error;
    }
    await sleep(100);
  }
  const suffix = lastError ? `（最后一次错误：${lastError.message}）` : "";
  throw new Error(`等待超时：${label}${suffix}`);
}

export async function freePort() {
  const server = net.createServer();
  await new Promise((resolve, reject) => {
    server.once("error", reject);
    server.listen(0, "127.0.0.1", resolve);
  });
  const port = server.address().port;
  await new Promise((resolve) => server.close(resolve));
  return port;
}

export function gitWorkspace(dir) {
  const git = (args) => {
    const out = spawnSync(
      "git",
      ["-c", "core.excludesfile=", ...args],
      { cwd: dir, encoding: "utf8" },
    );
    if (out.status !== 0) {
      throw new Error(`git ${args.join(" ")} 失败：${out.stderr}`);
    }
    return out.stdout;
  };
  fs.mkdirSync(dir, { recursive: true });
  git(["init", "-q"]);
  git(["config", "user.email", "a7@test"]);
  git(["config", "user.name", "a7"]);
  fs.writeFileSync(path.join(dir, "README"), "browser acceptance\n");
  git(["add", "."]);
  git(["commit", "-qm", "init"]);
}

/// 建 Run（demo 执行器），停在人工门禁；返回 run id 与落库路径。
export function createRun(root, workspace) {
  const db = path.join(root, "run.db");
  const out = spawnSync(
    binary(),
    ["run", "bug-fix", "浏览器验收", "--db", db, "--cwd", workspace, "--yes"],
    { encoding: "utf8", timeout: 60_000 },
  );
  if (out.status !== 0) {
    throw new Error(`建 Run 失败（${out.status}）：${out.stderr || out.stdout}`);
  }
  const runId = /^Run\s+(\S+)/m.exec(out.stdout)?.[1];
  if (!runId) {
    throw new Error(`建 Run 输出里找不到 Run id：\n${out.stdout}`);
  }
  return { db, runId, output: out.stdout };
}

export function startServe(db, port) {
  const child = spawn(
    binary(),
    ["serve", "--bind", `127.0.0.1:${port}`, "--db", db],
    { stdio: ["ignore", "pipe", "pipe"] },
  );
  const logs = [];
  child.stdout.on("data", (chunk) => logs.push(chunk.toString()));
  child.stderr.on("data", (chunk) => logs.push(chunk.toString()));
  child.logs = logs;
  return child;
}

export function startWorker(db, runId) {
  const child = spawn(
    binary(),
    ["serve", "--worker", "--db", db, "--run", runId],
    { stdio: ["ignore", "pipe", "pipe"] },
  );
  const logs = [];
  child.stdout.on("data", (chunk) => logs.push(chunk.toString()));
  child.stderr.on("data", (chunk) => logs.push(chunk.toString()));
  child.logs = logs;
  return child;
}

export async function waitForHealth(port) {
  await waitUntil(`/health @${port}`, async () => {
    const res = await fetch(`http://127.0.0.1:${port}/health`);
    return res.ok;
  }, 15_000);
}

export async function snapshot(port, runId) {
  const res = await fetch(`http://127.0.0.1:${port}/runs/${runId}/snapshot`);
  if (!res.ok) {
    throw new Error(`snapshot 返回 ${res.status}`);
  }
  return res.json();
}

export async function waitForRunState(port, runId, predicate, label) {
  return waitUntil(label, async () => {
    const snap = await snapshot(port, runId);
    return predicate(snap) ? snap : null;
  }, 30_000);
}

export async function stopChild(child) {
  if (!child || child.exitCode !== null) return;
  child.kill("SIGTERM");
  const deadline = Date.now() + 5_000;
  while (child.exitCode === null && Date.now() < deadline) {
    await sleep(100);
  }
  if (child.exitCode === null) child.kill("SIGKILL");
}

/// 从 SQLite 里取一个产物 id（产物阅读端点需要 id；用 python3 标准库读库）。
export function firstArtifactId(db, runId, kind) {
  const code = [
    "import sqlite3, sys",
    "conn = sqlite3.connect(sys.argv[1])",
    "row = conn.execute(",
    "    'SELECT id FROM artifacts WHERE run_id = ? AND kind = ? ORDER BY created_at LIMIT 1',",
    "    (sys.argv[2], sys.argv[3]),",
    ").fetchone()",
    "print(row[0] if row else '')",
  ].join("\n");
  const out = spawnSync("python3", ["-c", code, db, runId, kind], {
    encoding: "utf8",
  });
  if (out.status !== 0) {
    throw new Error(`读取产物 id 失败（需要 python3）：${out.stderr}`);
  }
  const id = out.stdout.trim();
  if (!id) {
    throw new Error(`没有找到 ${kind} 产物`);
  }
  return id;
}

export function tempRoot(label) {
  return fs.mkdtempSync(path.join(os.tmpdir(), `a7gent-${label}-`));
}

export function writeResult(name, payload) {
  fs.mkdirSync(resultsDir, { recursive: true });
  const stamp = new Date().toISOString().replace(/[:.]/g, "-");
  const file = path.join(resultsDir, `${name}-${stamp}.json`);
  fs.writeFileSync(file, JSON.stringify(payload, null, 2));
  return file;
}

export async function screenshot(page, name) {
  fs.mkdirSync(resultsDir, { recursive: true });
  const file = path.join(resultsDir, `${name}.png`);
  await page.screenshot({ path: file, fullPage: true });
  return path.relative(repoRoot, file);
}
