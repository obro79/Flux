// Opt in with node tests/browser/impact-live.cjs https://flux-markets.vercel.app/
// Set FLUX_IMPACT_DIR to retain the four raw exports. This check needs live public feeds.
"use strict";
const assert = require("node:assert/strict");
const { mkdir, readFile, writeFile } = require("node:fs/promises");
const { join } = require("node:path");
const { chromium } = require("playwright-core");

const markets = [
  ["coinbase", "BTC", 1],
  ["kraken", "DOGE", 10000],
  ["bitstamp", "ETH", 10],
  ["bitfinex", "SOL", 100],
];

async function download(page, selector) {
  const [file] = await Promise.all([page.waitForEvent("download"), page.locator(selector).click()]);
  return readFile(await file.path());
}

function close(value, expected, scale = expected) {
  // Allow for summation over 25 levels and cancellation at the last fill.
  assert.match(value, /^\d+(?:\.\d+)?$/);
  assert.ok(
    Number.isFinite(expected) && Math.abs(Number(value) - expected) <= 1e-13 * scale,
    `expected ${expected}, got ${value}`,
  );
}

function verify(rows, side, size) {
  assert.ok(rows.length > 0 && rows.length <= 25);
  const best = Number(rows[0].price_usd);
  let filled = 0,
    notional = 0,
    previous;
  for (const [i, row] of rows.entries()) {
    assert.equal(row.book_side, side === "buy" ? "asks" : "bids");
    assert.equal(Number(row.level), i + 1);
    const price = Number(row.price_usd),
      available = Number(row.available_base);
    assert.ok(Number.isFinite(price) && price > 0 && Number.isFinite(available) && available > 0);
    if (i) assert.ok(side === "buy" ? price > previous : price < previous);
    previous = price;
    const taken = Math.min(available, size - filled);
    assert.ok(taken > 0 && Number(row.taken_base) > 0);
    filled += taken;
    notional += price * taken;
    close(row.taken_base, taken, size);
    close(row.cumulative_base, filled);
    close(row.subtotal_usd, price * taken, price * size);
  }
  const vwap = notional / filled;
  const bps = (side === "buy" ? 1 : -1) * (vwap / best - 1) * 10000;
  for (const row of rows) {
    close(row.best_usd, best);
    close(row.filled_base, filled);
    close(row.remaining_base, size - filled, size);
    assert.equal(row.status, Number(row.remaining_base) === 0 ? "complete" : "partial");
    close(row.notional_usd, notional);
    close(row.vwap_usd, vwap);
    close(row.impact_bps, bps, 10000);
  }
  return `${side} ${rows[0].status} (${rows.length} levels)`;
}

async function exercise(page, origin, venue, asset, size) {
  const query = new URLSearchParams({ view: "impact", asset, venue, size });
  await page.goto(origin + "/?" + query, { waitUntil: "domcontentloaded" });
  await page.locator('#impactState[data-state="open"]').waitFor();
  await page.locator("#impactCSV:enabled").waitFor();
  await page.locator("#impactFreeze").click();
  await page.locator('#impactState[data-state="held"]').waitFor();
  const stamp = await page.locator("#impactTime").getAttribute("datetime");
  assert.ok(Number.isFinite(Date.parse(stamp)));
  const bytes = await download(page, "#impactCSV");

  // The export contains only unquoted identifiers, UTC timestamps and decimals.
  const [header, ...lines] = bytes.toString("utf8").trimEnd().split(/\r?\n/);
  const keys = header.split(",");
  const rows = lines.map((line) => {
    const cells = line.split(",");
    assert.equal(cells.length, keys.length);
    const row = Object.fromEntries(keys.map((key, i) => [key, cells[i]]));
    assert.equal(row.kind, "simulated");
    assert.equal(row.exchange, venue);
    assert.equal(row.product_id, asset + "-USD");
    assert.equal(row.received_at_utc, stamp);
    assert.equal(Number(row.requested_base), size);
    assert.ok(["buy", "sell"].includes(row.side));
    return row;
  });

  await page.locator("#impactInspect").click();
  const receipt = [];
  for (const side of ["buy", "sell"]) {
    const fills = rows.filter((row) => row.side === side);
    receipt.push(verify(fills, side, size));
    await page.locator(`[data-fill-side="${side}"]`).click();
    assert.equal(await page.locator("#impactLevels tbody tr").count(), fills.length);
  }
  await page.waitForTimeout(1000); // Allow newer depth deliveries while frozen.
  assert.deepEqual(await download(page, "#snapshotCSV"), bytes);
  const dir = process.env.FLUX_IMPACT_DIR;
  if (dir) {
    await mkdir(dir, { recursive: true });
    await writeFile(join(dir, `${venue}-${asset}-${Date.parse(stamp)}.csv`), bytes, { flag: "wx" });
  }
  console.log(venue, asset, stamp, receipt.join(", "), "CSV matched");
}

(async () => {
  const url = new URL(process.argv[2]);
  const local = url.protocol === "http:" && ["localhost", "127.0.0.1", "[::1]"].includes(url.hostname);
  assert.ok(
    url.href === url.origin + "/" && (local || url.origin === "https://flux-markets.vercel.app"),
    "Provide the production Flux origin or a loopback HTTP origin",
  );
  const browser = await chromium.launch({ channel: "chrome", headless: true });
  try {
    const page = await browser.newPage({ serviceWorkers: "block", viewport: { width: 1440, height: 920 } });
    await page.route("**/api/pipeline*", (route) => route.abort());
    for (const market of markets) await exercise(page, url.origin, ...market);
  } finally {
    await browser.close();
  }
})().catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
