// 浏览器验收入口：node run.mjs [lifecycle|security]
//
// 退出码：0 全部通过；1 有失败（失败详情与截图落 tests/browser/results/）。

import { lifecycle } from "./lifecycle.mjs";
import { security } from "./security.mjs";
import { writeResult } from "./harness.mjs";

const suites = { lifecycle, security };
const only = process.argv[2];
if (only && !suites[only]) {
  console.error(`未知用例: ${only}（可选: ${Object.keys(suites).join(" | ")}）`);
  process.exit(2);
}

const report = {
  started_at: new Date().toISOString(),
  chrome: "系统 Google Chrome（playwright channel: chrome）",
  cases: [],
};
let failed = 0;

for (const [name, run] of Object.entries(suites)) {
  if (only && only !== name) continue;
  const result = { name, ok: true, checks: [], screenshots: [], artifacts: [] };
  const started = Date.now();
  try {
    await run(result);
    console.log(`✓ ${name}（${result.checks.length} 项断言）`);
  } catch (error) {
    failed += 1;
    result.ok = false;
    result.error = error?.stack ?? String(error);
    console.error(`✗ ${name}: ${error?.message ?? error}`);
  }
  result.duration_ms = Date.now() - started;
  for (const check of result.checks) {
    console.log(`    ${check.ok ? "✓" : "✗"} ${check.name}${check.detail ? ` — ${check.detail}` : ""}`);
  }
  report.cases.push(result);
}

report.finished_at = new Date().toISOString();
report.ok = failed === 0;
const file = writeResult(only ?? "all", report);
console.log(`\n结果: ${report.ok ? "全部通过" : `${failed} 个用例失败`}（${file}）`);
process.exit(report.ok ? 0 : 1);
