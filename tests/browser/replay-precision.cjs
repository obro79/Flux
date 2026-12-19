// node tests/browser/replay-precision.cjs path/to/standalone-report.html
"use strict";
const assert = require("node:assert/strict");
const { pathToFileURL } = require("node:url");
const { readFile } = require("node:fs/promises");
const path = require("node:path");
const { chromium } = require("playwright-core");

const prices = [0.12345678, 0.12345679];
const sizes = [1e-8, 2e-8];
// One fill per minute makes volume equal to size and VWAP equal to price.
const csv = [
  "exchange,product_id,trade_id,time,price,size,side",
  "coinbase,DOGE-USD,101,2026-01-01T12:00:15Z,0.12345678,0.00000001,BUY",
  "coinbase,DOGE-USD,102,2026-01-01T12:01:15Z,0.12345679,0.00000002,SELL",
].join("\n");

// Compare displayed numbers, allowing decimal or scientific notation and currency symbols.
function numbers(text) {
  return [...text.replaceAll("−", "-").matchAll(/(?:\d+\.?\d*|\.\d+)(?:e[+-]?\d+)?/gi)].map(([n]) =>
    Number(n),
  );
}

function includesNumber(text, value, where) {
  assert(numbers(text).includes(value), where + " should show " + value + ", got " + text);
}

const reference = [
  "exchange,product_id,timestamp,open,high,low,close,volume",
  "coinbase,DOGE-USD,2026-01-01T12:00:00Z,0.12345678,0.12345678,0.12345678,0.12345678000001,1.00001e-8",
  "coinbase,DOGE-USD,2026-01-01T12:01:00Z,0.12345679,0.12345679,0.12345679,0.12345679,2e-8",
].join("\n");

async function compare(page) {
  await page.locator("[data-page=audit]").click();
  await page.locator("#attachFile").setInputFiles({
    name: "doge-candles.csv",
    mimeType: "text/csv",
    buffer: Buffer.from(reference),
  });
  await page.locator("#fileTarget").filter({ hasText: "doge-candles.csv" }).waitFor();
  assert.equal(await page.locator("#auditHeadline").innerText(), "2 of 2 candles match");
  assert.match(await page.locator("#inspector").innerText(), /Within tolerance .*close, volume/);
  await page.locator("#tolerance").fill("0.5");
  await page.locator("#exact").check();
  assert(await page.locator("#tolerance").isDisabled());
  await page.locator("#applyAudit").click();
  assert.equal(await page.locator("#auditHeadline").innerText(), "1 of 2 candles differ");
  assert.match(await page.locator("#scope").innerText(), /Exact values/);
  const fields = page.locator(".detailTable tr.delta");
  assert.equal(await fields.count(), 2);
  assert.equal(await fields.first().locator("td").nth(1).textContent(), "0.12345678");
  assert.equal(
    await fields
      .first()
      .locator("td")
      .nth(2)
      .evaluate((cell) => cell.firstChild.textContent),
    "0.12345678000001",
  );

  assert(
    await page.locator(".detailTable").evaluate((table) => table.scrollWidth <= table.clientWidth + 1),
    "Clipped precision comparison",
  );
  const difference = fields.first().locator("td").last();
  const displayed = (await difference.isVisible()) ? difference : fields.first().locator(".inline-change");
  assert(await displayed.isVisible());
  assert.match(await displayed.innerText(), /-9.992007e-15/);
  // A draft setting must never overwrite the policy of a completed report.
  await page.locator("#exact").uncheck();
  assert.equal(await page.locator("#tolerance").inputValue(), "0.5");
  const downloading = page.waitForEvent("download");
  await page.locator("#saveAudit").click();
  const download = await downloading;
  const report = JSON.parse(await readFile(await download.path(), "utf8"));
  assert.equal(report.exact, true);
  assert.equal(report.tolerance_bps, 0);
  assert.deepEqual(
    report.differences.map((r) => r.fields),
    [["close", "volume"]],
  );
  await page.locator("#applyAudit").click();
  assert.equal(await page.locator("#auditHeadline").innerText(), "2 of 2 candles match");
  assert.match(await page.locator("#scope").innerText(), /0.5 bps/);
}

async function exercise(browser, file, width) {
  const page = await browser.newPage({ viewport: { width, height: 960 }, offline: file.startsWith("file:") });
  page.setDefaultTimeout(5000);
  const errors = [];
  page.on("pageerror", (error) => errors.push(error.message));
  page.on("request", (req) => {
    if (/^https?:/.test(req.url()) && new URL(req.url()).origin !== new URL(file).origin)
      errors.push("Unexpected network request " + req.url());
  });
  await page.goto(file);
  await page.locator("#own").click();
  await page.locator("#tradesFile").setInputFiles({
    name: "tiny-fills.csv",
    mimeType: "text/csv",
    buffer: Buffer.from(csv),
  });
  await page.locator("#importRun").click();
  await page.locator("#csv").waitFor({ state: "hidden" });
  await page.locator('#intervals [data-minutes="1"]').click();

  const rows = page.locator("#tape button");
  assert.equal(await rows.count(), 2);
  for (const i of [0, 1]) {
    const row = rows.nth(1 - i); // Newest arrival first.
    includesNumber(await row.locator("span").nth(1).innerText(), prices[i], "Tape price");
    includesNumber(await row.locator("span").nth(2).innerText(), sizes[i], "Tape size");
  }
  includesNumber(await page.locator("#price").innerText(), prices[1], "Latest quote");

  assert.equal(await page.locator("#change").innerText(), "+<0.01%");
  const capture = async (name) => {
    if (process.env.FLUX_SCREENSHOTS) {
      await page.screenshot({
        path: path.join(process.env.FLUX_SCREENSHOTS, name + "-" + width + ".png"),
        fullPage: true,
      });
    }
  };
  await capture("replay");
  const clipped = await rows
    .first()
    .locator("span")
    .evaluateAll((cells) => cells.filter((c) => c.scrollWidth > c.clientWidth + 1).map((c) => c.textContent));
  assert.deepEqual(clipped, [], "Clipped tape at " + width);
  const chart = page.locator("#chart");
  await chart.press("Escape");
  for (const i of [0, 1]) {
    await chart.press("ArrowRight");
    await page.locator("#tip").waitFor({ state: "visible" });
    const label = await chart.getAttribute("aria-label");
    includesNumber(label, prices[i], "Accessible price");
    includesNumber(label, sizes[i], "Accessible volume");
    const readout = await page.locator("#readout").innerText();
    includesNumber(readout, prices[i], "Candle price");
    includesNumber(readout, sizes[i], "Candle volume");
    includesNumber(await page.locator("#tip").innerText(), prices[i], "Inspected VWAP");
  }

  await chart.press("ArrowLeft");
  await chart.press("Enter");
  assert.equal(await page.locator("#seek").inputValue(), "0");
  includesNumber(await page.locator("#price").innerText(), prices[0], "Earlier quote");
  includesNumber(await page.locator("#why").innerText(), prices[0], "Trade explanation");
  assert(
    await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth),
    width + "px overflow",
  );
  await compare(page);
  await capture("comparison");
  assert(
    await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth),
    width + "px comparison overflow",
  );
  assert.deepEqual(errors, []);
  await page.close();
  console.log(width, "px replay preserved adjacent DOGE ticks and tiny fills");
}

(async () => {
  if (!process.argv[2]) throw new Error("Supply a generated replay HTML file");
  const file = process.argv[2].startsWith("http:") ? process.argv[2] : pathToFileURL(process.argv[2]).href;
  const url = new URL(file);
  assert(url.protocol === "file:" || ["127.0.0.1", "localhost"].includes(url.hostname), "Use a local report");
  const browser = await chromium.launch({ channel: "chrome", headless: true });
  try {
    for (const width of [1440, 390, 320]) await exercise(browser, file, width);
  } finally {
    await browser.close();
  }
})().catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
