// Run against a generated standalone report with Chrome and playwright-core.
const assert = require("node:assert/strict");
const fs = require("node:fs/promises");
const path = require("node:path");
const { pathToFileURL } = require("node:url");
const { chromium } = require("playwright-core");

async function exercise(browser, width) {
  const page = await browser.newPage({ viewport: { width, height: 960 } });
  page.setDefaultTimeout(4000);
  const errors = [];
  page.on("pageerror", (error) => errors.push(error.message));
  page.on("request", (req) => {
    if (/^https?:/.test(req.url())) errors.push("Unexpected network request " + req.url());
  });
  const click = (selector) => page.locator(selector).click();
  const text = (selector) => page.locator(selector).innerText();
  const fits = async () =>
    assert(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth));
  const shot = async (name) => {
    if (process.env.FLUX_SCREENSHOTS) {
      await page.screenshot({
        path: path.join(process.env.FLUX_SCREENSHOTS, name + width + ".png"),
        fullPage: true,
      });
    }
  };
  await page.goto(pathToFileURL(path.resolve(process.argv[2] || "flux-replay.html")).href);
  assert.deepEqual(errors, []);
  await fits();
  await shot("replay");
  const pos = () => page.locator("#seek").inputValue();
  const initialPosition = await pos();
  const initialPrice = await text("#price");
  for (const interval of [5, 15, 60, 1]) {
    await click(`#intervals [data-minutes="${interval}"]`);
    assert.equal(await pos(), initialPosition);
    assert.equal(await text("#price"), initialPrice);
    assert.match(
      await page.locator("#chart").getAttribute("aria-label"),
      new RegExp("^" + interval + " minute"),
    );
  }
  await page.locator("#chart").focus();
  await page.keyboard.press("ArrowRight");
  await page.locator("#tip").waitFor({ state: "visible" });
  await page.keyboard.press("Enter");
  assert(Number(await pos()) < Number(initialPosition));
  await click("#jump");
  await click("#signals");
  assert.equal(await page.locator("#values strong").count(), 10);
  await click("#signals");
  await click("[data-page=audit]");
  await fits();
  await shot("comparison");
  await click("#checkDemo");
  assert.equal(await text("#auditHeadline"), "2 of 5 candles differ");
  assert.equal(await page.locator("#inspector .delta").count(), 5);
  await shot("example");
  const download = page.waitForEvent("download");
  await click("#saveAudit");
  const report = JSON.parse(await fs.readFile(await (await download).path(), "utf8"));
  assert.deepEqual(report.counts, { match: 3, changed: 1, missing: 1, extra: 0 });
  assert.equal(report.quality.grace100, 6);
  await click("#inspector button");
  assert.equal(await text("#status").then((s) => s.toLowerCase()), "late");
  assert.match(await page.locator("#tradeID").getAttribute("title"), /line 7/);
  await click("[data-page=audit]");
  await click("#qualityLine button");
  assert.equal(await text("#auditHeadline"), "5 of 5 candles match");
  await fits();
  await click("#own");
  await page.locator("#tradesFile").setInputFiles({
    name: "bad.csv",
    mimeType: "text/csv",
    buffer: Buffer.from("broken\nrow"),
  });
  await click("#importRun");
  await page.locator("#importError:not(:empty)").waitFor();
  assert.match(await text("#importError"), /column/);
  await page.locator("#tradesFile").setInputFiles("examples/check/trades.csv");
  await page.locator("#candlesFile").setInputFiles("examples/check/reference.csv");
  await shot("import");
  await click("#importRun");
  await page.locator("#csv").waitFor({ state: "hidden" });
  assert.equal(await text("#auditHeadline"), "2 of 5 candles differ");
  await click("#detach");
  await page.locator("#refGrace").fill("5");
  await click("#applyAudit");
  assert.equal(await text("#auditHeadline"), "4 of 4 candles match");
  await click("#own");
  await click("#restoreReport");
  await page.locator("#csv").waitFor({ state: "hidden" });
  assert.equal(await page.locator("#market option").count(), 4);
  // A replay with matching candles can still contain a conflicting trade ID.
  await click("#own");
  const header = "exchange,product_id,trade_id,time,price,size,side,received_at";
  const trade = "coinbase,BTC-USD,42,2026-01-01T10:00:00Z,100,1,BUY,2026-01-01T10:00:00.000010Z";
  const conflict = trade.replace(",100,", ",105,");
  await page.locator("#tradesFile").setInputFiles({
    name: "recording-".repeat(15) + "conflict.csv",
    mimeType: "text/csv",
    buffer: Buffer.from([header, trade, conflict].join("\n")),
  });
  await click("#importRun");
  await page.locator("#csv").waitFor({ state: "hidden" });
  await fits();
  assert.equal(await text("#lag"), "10 µs");
  assert.match(await text("#why"), /price 100 .* 105/);
  assert.equal(await text("#tape button:first-child span:last-child"), "Conflict");
  await click("#originalTrade");
  assert.equal(await pos(), "0");
  await click("[data-page=audit]");
  assert.match(await text("#qualityWarning"), /conflicting/);
  assert(await page.locator("#checkDemo").isHidden());
  await click("#own");
  await click("#restoreReport");
  for (const name of ["pipeline", "results", "replay"]) {
    await click("[data-page=" + name + "]");
    await fits();
    if (name !== "replay") await shot(name);
  }
  assert.deepEqual(errors, []);
  await page.close();
  console.log(width, "px: import, comparison, CSV error, recovery, export and navigation passed");
}

(async () => {
  const browser = await chromium.launch({ channel: "chrome", headless: true });
  try {
    for (const width of [1440, 390, 820, 320]) await exercise(browser, width);
  } finally {
    await browser.close();
  }
})().catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
