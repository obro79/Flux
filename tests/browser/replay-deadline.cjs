// node tests/browser/replay-deadline.cjs report.html (or a loopback lab.html URL)
"use strict";
const assert = require("node:assert/strict");
const path = require("node:path");
const { pathToFileURL } = require("node:url");
const { chromium } = require("playwright-core");

async function checkSharedClock(page, url) {
  const text = [
    "exchange,product_id,trade_id,time,price,size,side,received_at",
    "coinbase,BTC-USD,a,2026-02-01T23:59:15Z,90,1,BUY,",
    "kraken,ETH-USD,x,2026-02-02T00:00:02Z,30,1,BUY,2026-02-02T00:00:05.000001Z",
    "coinbase,BTC-USD,a,2026-02-01T23:59:15Z,99,2,BUY,2026-02-02T00:00:01Z",
  ].join("\n");
  await page.locator("#own").click();
  await page.locator("#tradesFile").setInputFiles({
    name: "midnight.csv",
    mimeType: "text/csv",
    buffer: Buffer.from(text),
  });
  await page.locator("#importRun").click();
  await page.locator("#csv").waitFor({ state: "hidden" });
  if (url.protocol === "http:") {
    await page.evaluate(() => {
      location.hash = "deadline";
    });
    await page.waitForFunction(() => location.hash === "#deadline");
    assert.equal(await page.locator("#source").textContent(), "midnight.csv");
  }
  await page.locator("#inspectDeadline").click();
  assert.match(await page.locator("#deadlineReason").innerText(), /1 µs past the deadline/);
  assert.match(await page.locator("#watermarkSource").innerText(), /Line 3 .*kraken.*ETH-USD/);
  assert.match(await page.locator("#watermarkTime").textContent(), /2026-02-02 00:00:05.000001/);
  assert.match(await page.locator("#deadlineIdentity").innerText(), /Line 2/);
  await page.locator("#previewGrace").click();
  const body = page.locator("#graceResult tbody");
  assert.match(await body.innerText(), /late\s+duplicate/i);
  assert.deepEqual(await body.locator("tr").nth(1).locator("td").allTextContents(), ["1", "1"]);
  await page.locator("#closeDeadline").click();
}

async function exercise(browser, url, width) {
  const page = await browser.newPage({
    viewport: { width, height: 900 },
    offline: url.protocol === "file:",
    serviceWorkers: "block",
  });
  page.setDefaultTimeout(5000);
  const errors = [];
  page.on("pageerror", (error) => errors.push(error.message));
  await page.route(/^https?:/, (route) => {
    const request = new URL(route.request().url());
    if (request.origin === url.origin) return route.continue();
    errors.push("Unexpected request " + request.href);
    return route.abort();
  });

  await page.goto(url.href);
  await page.locator("[data-page=audit]").click();
  await page.locator("#checkDemo").click();
  await page.getByRole("button", { name: "Inspect line 7 in Replay", exact: true }).click();
  assert.match(await page.locator("#market option:checked").textContent(), /BTC/);
  const selection = () =>
    page.evaluate(() => ({
      status: document.querySelector("#status").innerText,
      seek: document.querySelector("#seek").value,
    }));
  const before = await selection();
  assert.match(before.status, /^late$/i);

  const opener = page.locator("#inspectDeadline");
  const dialog = page.locator("#deadlineDialog");
  await opener.click();
  await dialog.waitFor();
  assert.match(await dialog.innerText(), /line\s+7\b/i);
  for (const field of ["#deadlineTime", "#watermarkTime"]) {
    assert.match(await dialog.locator(field).innerText(), /12:01:05(?:\.0+)?(?![.\d])/);
  }
  assert.match(await dialog.locator("#deadlineReason").innerText(), /exactly at the deadline/i);
  await page.keyboard.press("ArrowLeft");
  assert.deepEqual(await selection(), before, "Replay shortcuts should pause inside the dialog");

  const preview = dialog.locator("#previewGrace");
  assert.match(await preview.innerText(), /\b6\s*s\b/i);
  const result = dialog.locator("#graceResult");
  const buttonFits = () => preview.evaluate((button) => button.scrollWidth <= button.clientWidth + 1);
  assert(await buttonFits(), "Preview action clips its label");
  await preview.click();
  await result.waitFor();
  assert(await buttonFits(), "Hide action clips its label");
  const comparison = (await result.innerText()).replaceAll(",", "");
  assert.match(comparison, /\b5\s*s(?:econds?)?\b/i);
  assert.match(comparison, /\b6\s*s(?:econds?)?\b/i);
  assert.match(comparison, /\b90006\b.*\b90012\b/s);
  assert(
    await dialog.evaluate((el) => {
      const box = el.getBoundingClientRect();
      return box.left >= 0 && box.right <= innerWidth && el.scrollWidth <= el.clientWidth + 1;
    }),
    width + "px deadline dialog overflow",
  );
  if (process.env.FLUX_SCREENSHOTS) {
    await page.screenshot({ path: path.join(process.env.FLUX_SCREENSHOTS, "deadline-" + width + ".png") });
  }

  await page.keyboard.press("Escape");
  await dialog.waitFor({ state: "hidden" });
  assert(await opener.evaluate((el) => el === document.activeElement), "Restore focus after Escape");
  assert.deepEqual(await selection(), before, "Preview must preserve the original replay");
  assert(
    await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth),
    width + "px overflow",
  );
  if (width === 390) await checkSharedClock(page, url);
  if (url.protocol === "http:") {
    // The standalone report has no router. A fresh public demo link must be
    // usable without a capture in session storage or a running exchange.
    await page.goto(url.href + "?demo=1#deadline");
    await dialog.waitFor();
    assert.equal(await page.locator("#deadlineOrigin").innerText(), "Synthetic example");
    assert.match(await page.locator("#deadlineContext").innerText(), /BTC-USD .*Line 7/);
    await preview.click();
    assert.match((await result.innerText()).replaceAll(",", ""), /90006.*90012/s);
    await page.locator("#closeDeadline").click();
    await page.locator("[data-page=audit]").click();
    assert.equal(await page.locator("#auditHeadline").innerText(), "2 of 5 candles differ");
    assert.equal(await page.locator("#actualGrace").inputValue(), "5");
  }
  assert.deepEqual(errors, []);
  await page.close();
  console.log(width, "px late-trade preview preserved the original replay");
}

(async () => {
  const target = process.argv[2];
  assert(target, "Supply a standalone report or a loopback lab.html URL");
  const url = new URL(target, pathToFileURL(process.cwd() + "/"));
  assert(
    (url.protocol === "file:" && !url.hostname) ||
      (url.protocol === "http:" && ["127.0.0.1", "localhost", "[::1]"].includes(url.hostname)),
    "Use a local report",
  );
  const browser = await chromium.launch({ channel: "chrome", headless: true });
  try {
    for (const width of [1440, 390, 320]) await exercise(browser, url, width);
  } finally {
    await browser.close();
  }
})().catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
