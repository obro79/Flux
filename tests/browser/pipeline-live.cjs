// Explicit smoke test. Starts or joins ONE bounded public session.
"use strict";
const { chromium } = require("playwright-core");
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");

const base = process.argv[2];
if (!base) throw new Error("Supply the exact public URL or opt-in loopback preview to test");
const capture = process.env.FLUX_SCREENSHOTS;
if (capture) fs.mkdirSync(capture, { recursive: true });
const shot = (page, name) =>
  capture && page.screenshot({ path: path.join(capture, name + ".png"), fullPage: true });
const failures = [];

async function visit(browser, width) {
  const page = await browser.newPage({ viewport: { width, height: width === 390 ? 844 : 920 } });
  let posts = 0;
  page.on("request", (request) => {
    if (new URL(request.url()).pathname === "/api/pipeline" && request.method() === "POST") posts++;
  });
  page.on("pageerror", (error) => failures.push(error.message));
  page.on("response", (r) => {
    if (new URL(r.url()).pathname === "/api/pipeline") console.log("Pipeline HTTP", r.status());
  });
  await page.goto(new URL("pipeline.html", base).href);
  await page.evaluate(() => document.fonts.ready);
  await page.locator('body[data-state="recorded"]').waitFor();
  assert.equal(await page.locator("#state").innerText(), "Recorded");
  assert.equal(await page.locator("#start").innerText(), "Start live run");
  assert.equal(posts, 0, "Loading the recording must not start a live session");
  if (width > 500) await shot(page, "recorded");
  await page.locator("#start").click();
  await page.waitForFunction(() => ["error", "running"].includes(document.body.dataset.state), null, {
    timeout: 48000,
  });
  console.log(width, await page.locator(".run").innerText());
  assert.equal(await page.locator("#state").innerText(), "Live");
  assert.equal(posts, 1, "Each viewer should request one session");
  return page;
}

(async () => {
  const browser = await chromium.launch({ channel: "chrome", headless: true });
  try {
    const page = await visit(browser, 1440);
    const mobile = await visit(browser, 390);
    assert.match(await mobile.locator("#runNote").innerText(), /joined a shared run/);
    await page.waitForFunction(
      () =>
        [...document.querySelectorAll('[data-field="handled"]')].every((x) => parseInt(x.textContent) > 0) &&
        document.querySelectorAll("#prices tr").length > 1 &&
        document.querySelectorAll("#rateChart path, #rateChart polyline").length > 0,
      null,
      { timeout: 22000 },
    );
    await shot(page, "running");
    await shot(mobile, "mobile");
    for (const p of [page, mobile]) {
      assert.equal(await p.evaluate(() => document.documentElement.scrollWidth <= innerWidth), true);
    }
    await mobile.locator("#start").click();
    await mobile.getByText("Left run", { exact: true }).waitFor({ timeout: 8000 });
    await mobile.locator("#example").click();
    await mobile.locator('body[data-state="recorded"]').waitFor();
    assert.equal(
      await mobile.locator("#prices tr").count(),
      (await import("../../web/pipeline-example.mjs")).sample.markets.length,
    );
    assert(await mobile.locator("#example").isHidden());
    const before = await page.locator("#updated").innerText();
    await page.waitForFunction((old) => document.querySelector("#updated").textContent !== old, before, {
      timeout: 9000,
    });
    console.log("Continued after a second viewer left", await page.locator("#updated").innerText());
    await page.waitForFunction(
      () => document.querySelector('[data-candle="trades"]').textContent !== "—",
      null,
      { timeout: 96000 },
    );
    console.log("Candle", await page.locator(".candle-context").innerText());
    console.log(
      "Groups",
      await page.locator("tbody").first().innerText(),
      "Prices",
      await page.locator("#prices tr").count(),
    );
    await shot(page, "candle");
    if (capture) {
      const next = page.waitForEvent("download");
      await page.locator("#metricsCSV").click();
      const csv = await next;
      assert.match(csv.suggestedFilename(), /^flux-kafka-live-\d+\.csv$/);
      await csv.saveAs(path.join(capture, "metrics.csv"));
    }
    await page.getByRole("link", { name: /Recorded crash test/ }).click();
    await page.locator("#pipeline:visible").waitFor({ timeout: 8000 });
    await page.locator('[data-page="pipeline"]').click();
    await page.waitForURL("**/pipeline.html");
    assert.deepEqual(failures, []);
    console.log("Shared pipeline and crash test verified");
  } finally {
    await browser.close();
  }
})().catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
