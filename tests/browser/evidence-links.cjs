// Fresh-tab walkthroughs. Only static files can load, even on the public deployment.
"use strict";
const assert = require("node:assert/strict");
const { readFile } = require("node:fs/promises");
const { chromium } = require("playwright-core");
const { privatePipeline } = require("../../docs/results/markets-48.json");
const recovery = require("../../docs/results/recovery.json");
const native = require("../../docs/results/native.json");

async function pipeline(page) {
  assert.equal(await page.locator("#state").innerText(), "Recorded");
  const { pinned, lag, trades } = privatePipeline.workers.candles;
  await page.locator('[data-node="candles"]').click();
  assert((await page.locator("#nodeData").innerText()).includes(pinned + " offsets held"));
  const row = page.locator('tr[data-group="candles"]');
  const field = async (key, value) => {
    const cell = row.locator('[data-field="' + key + '"]');
    assert(await cell.isVisible(), key);
    assert.equal(await cell.innerText(), value.toLocaleString("en-US"));
  };
  await field("handled", trades);
  const timing = page.locator('#groups button[data-columns="timing"]');
  if (await timing.isVisible()) await timing.click();
  await field("held", pinned);
  await field("lag", lag);
  assert.equal(await page.locator(".crash-link").getAttribute("href"), "/lab.html#pipeline");
}

async function crash(page) {
  assert.equal(await page.title(), "Flux · Recorded crash test");
  const stage = async (name, value) => {
    await page.locator("#stages").getByRole("button", { name }).click();
    assert((await page.locator("#stageInfo strong").innerText()).includes(value), value);
  };
  const { candle, before_second_sigkill: write, final } = recovery;
  await stage("Redeliver", candle.trades + " unique trades");
  await stage("Write", "Position " + write.position + " · Committed " + write.committed);
  await stage(
    "Recover",
    "Committed " + final.committed + " · Volume " + candle.volume + " · VWAP " + candle.vwap,
  );
}

async function benchmarks(page) {
  assert.match(await page.locator("#results").innerText(), /Recorded local measurements/);
  assert((await page.locator("#evidence").innerText()).includes(native.speedup.toFixed(2) + "×"));
  const [file] = await Promise.all([page.waitForEvent("download"), page.locator("#saveResults").click()]);
  const saved = JSON.parse(await readFile(await file.path(), "utf8"));
  assert.deepEqual(saved.native, native);
  assert.deepEqual(saved.recovery, recovery);
}

async function compare(page) {
  await page.locator("#checkDemo").click();
  assert.equal(await page.locator("#auditHeadline").innerText(), "2 of 5 candles differ");
  await page.locator("#qualityLine button").click();
  assert.equal(await page.locator("#auditHeadline").innerText(), "5 of 5 candles match");
}

async function deadline(page) {
  assert.equal(await page.locator("#deadlineOrigin").innerText(), "Synthetic example");
  assert.match(await page.locator("#deadlineReason").innerText(), /exactly at the deadline/i);
  await page.locator("#previewGrace").click();
  assert.match((await page.locator("#graceResult").innerText()).replaceAll(",", ""), /90006.*90012/s);
}

const routes = [
  ["/pipeline.html", pipeline],
  ["/lab.html#pipeline", crash],
  ["/lab.html#results", benchmarks],
  ["/lab.html#audit", compare],
  ["/lab.html#deadline", deadline],
];

async function walkthrough(browser, origin, width) {
  const errors = [];
  const context = await browser.newContext({ serviceWorkers: "block", viewport: { width, height: 870 } });
  context.setDefaultTimeout(8000);
  await context.routeWebSocket(/.*/, (socket) => {
    errors.push("Unexpected socket " + socket.url());
    return socket.close();
  });
  await context.route("**/*", (route) => {
    const request = route.request();
    const url = new URL(request.url());
    if (url.origin === origin && request.method() === "GET" && !url.pathname.startsWith("/api/"))
      return route.continue();
    errors.push("Unexpected request " + request.url());
    return route.abort();
  });
  try {
    for (const [path, check] of routes) {
      // Every deep link must work without a preceding navigation or capture.
      const page = await context.newPage();
      page.on("pageerror", (error) => errors.push(error.message));
      const response = await page.goto(origin + path);
      assert.equal(response.status(), 200, path);
      await check(page);
      assert(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth), path);
      await page.close();
      assert.deepEqual(errors, []);
    }
    console.log(width + "px passed five direct links, recorded counters and downloadable evidence");
  } finally {
    await context.close();
  }
}

(async () => {
  const url = new URL(process.argv[2]);
  assert(
    url.origin === "https://flux-markets.vercel.app" ||
      (url.protocol === "http:" && ["127.0.0.1", "localhost", "[::1]"].includes(url.hostname)),
    "Use a local preview or Flux Markets",
  );
  const browser = await chromium.launch({ channel: "chrome", headless: true });
  try {
    for (const width of [1440, 390, 320]) await walkthrough(browser, url.origin, width);
  } finally {
    await browser.close();
  }
})().catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
