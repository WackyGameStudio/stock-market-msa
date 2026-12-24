// Layer B — Real Browser UI E2E against Nginx + core-api + PostgreSQL.
// Usage:
//   WEB_MONITOR_URL=http://127.0.0.1:18080 OPS_ADMIN_TOKEN=e2e-ops-secret \
//   EMIT_LIVE_CMD="uv run python scripts/seed_e2e_browser.py --emit-live-event" \
//   node tests/e2e/browser_ui_e2e.mjs

import assert from "node:assert/strict";
import { execSync } from "node:child_process";
import { createRequire } from "node:module";

const require = createRequire(import.meta.url);
const { chromium } = require("playwright");

const baseUrl = (process.env.WEB_MONITOR_URL || "http://127.0.0.1:8080").replace(/\/$/, "");
const opsToken = process.env.OPS_ADMIN_TOKEN || "e2e-ops-secret";
const emitLiveCmd = process.env.EMIT_LIVE_CMD || "";

const consoleErrors = [];
const pageErrors = [];
const serverErrors = [];

const browser = await chromium.launch({ headless: true });
try {
  const page = await browser.newPage();
  page.on("console", (msg) => {
    if (msg.type() === "error") consoleErrors.push(msg.text());
  });
  page.on("pageerror", (err) => pageErrors.push(err.message));
  page.on("response", (res) => {
    if (res.status() >= 500) serverErrors.push(`${res.status()} ${res.url()}`);
  });

  // 1. Landing & Health Bar
  await page.goto(baseUrl, { waitUntil: "networkidle" });
  await page.waitForFunction(
    () => document.getElementById("badge-db")?.textContent?.includes("DB: ok"),
    undefined,
    { timeout: 15000 }
  );
  const macroText = await page.locator("#macro-list").innerText();
  assert.match(macroText, /SPY/, "Expected SPY macro card on Briefing tab");
  const dartText = await page.locator("#dart-list").innerText();
  assert.match(dartText, /단일판매|공급계약/, "Expected DART filing card on Briefing tab");

  // 2. Live SSE tab & real-time DOM push without page reload
  await page.click('button.tab[data-tab="live"]');
  await page.waitForFunction(
    () => document.getElementById("sse-status")?.textContent?.includes("실시간 수신 중"),
    undefined,
    { timeout: 15000 }
  );
  if (emitLiveCmd) {
    execSync(emitLiveCmd, { stdio: "inherit" });
    await page.waitForFunction(
      () =>
        document
          .getElementById("live-feed")
          ?.innerText?.includes("E2E 실시간 SSE 테스트 공시"),
      undefined,
      { timeout: 15000 }
    );
  }

  // Entity alias search chip
  await page.fill("#entity-query", "삼전");
  await page.click("#btn-resolve");
  await page.waitForFunction(
    () => document.getElementById("resolve-result")?.innerText?.includes("005930"),
    undefined,
    { timeout: 10000 }
  );

  // 3. Stock Unified Timeline tab (AAPL Form 4 + 13F)
  await page.click('button.tab[data-tab="stock"]');
  await page.fill("#stock-code-input", "AAPL");
  await page.click("#btn-load-stock");
  await page.waitForFunction(
    () => document.getElementById("insider-list")?.innerText?.includes("Form 4") ||
          document.getElementById("insider-list")?.innerText?.includes("4/"),
    undefined,
    { timeout: 15000 }
  );
  const instText = await page.locator("#institution-list").innerText();
  assert.match(instText, /BERKSHIRE HATHAWAY/, "Expected 13F holding card on Stock tab");

  // 4. Ops tab & DLQ token-gated reprocess
  await page.click('button.tab[data-tab="ops"]');
  await page.waitForFunction(
    () => document.getElementById("ops-sources-list")?.innerText?.includes("dart"),
    undefined,
    { timeout: 15000 }
  );
  await page.waitForFunction(
    () => document.getElementById("ops-dlq-list")?.innerText?.includes("ValueError"),
    undefined,
    { timeout: 15000 }
  );

  // Click without token -> expects 403 warning label
  await page.locator("#ops-dlq-list button").first().click();
  await page.waitForFunction(
    () => document.getElementById("ops-dlq-list")?.innerText?.includes("403 토큰 필요"),
    undefined,
    { timeout: 10000 }
  );
  // Enter ops token -> reprocess succeeds and clears seeded DLQ row
  await page.fill("#ops-admin-token", opsToken);
  await page.locator("#ops-dlq-list button").first().click();
  await page.waitForFunction(
    () => document.getElementById("ops-dlq-list")?.innerText?.includes("미처리 DLQ 없음"),
    undefined,
    { timeout: 15000 }
  );

  assert.equal(pageErrors.length, 0, `Uncaught page errors: ${pageErrors.join("; ")}`);
  assert.equal(serverErrors.length, 0, `HTTP 5xx errors: ${serverErrors.join("; ")}`);
  // Ignore the single intentional 403 console error from testing unauthorized DLQ reprocess
  const unexpectedConsoleErrors = consoleErrors.filter((msg) => !msg.includes("403"));
  assert.equal(
    unexpectedConsoleErrors.length,
    0,
    `Unexpected console errors: ${unexpectedConsoleErrors.join("; ")}`
  );

  console.log("Browser UI E2E PASSED (4 tabs + live SSE push + entity search + DLQ auth)");
} finally {
  await browser.close();
}
