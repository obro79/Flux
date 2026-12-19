// Opt in with node tests/browser/router-live.cjs https://flux-markets.vercel.app/
// Set FLUX_ROUTER_DIR to retain raw exports from the frozen public books.
"use strict";
const assert = require("node:assert/strict");
const { mkdir, readFile, writeFile } = require("node:fs/promises");
const { join } = require("node:path");
const { chromium } = require("playwright-core");

async function download(page, selector) {
  const [file] = await Promise.all([page.waitForEvent("download"), page.locator(selector).click()]);
  return readFile(await file.path());
}

function close(value, expected, scale = expected) {
  assert.match(value, /^\d+(?:\.\d+)?$/);
  assert.ok(
    Number.isFinite(expected) && Math.abs(Number(value) - expected) <= 1e-12 * Math.abs(scale),
    `expected ${expected}, got ${value}`,
  );
}

function verify(bytes, side, size) {
  // The export uses identifiers, ISO timestamps and plain decimals.
  const [header, ...lines] = bytes.toString("utf8").trimEnd().split(/\r?\n/);
  const keys = header.split(",");
  const rows = lines.map((line) => {
    const cells = line.split(",");
    assert.equal(cells.length, keys.length);
    return Object.fromEntries(keys.map((key, i) => [key, cells[i]]));
  });
  const [route] = rows,
    venues = rows.slice(1, 5),
    fills = rows.slice(5);
  assert.equal(route.row_type, "route");
  assert.ok(Number.isFinite(Date.parse(route.as_of_utc)));
  for (const row of rows) {
    assert.equal(row.kind, "simulated");
    assert.equal(row.product_id, "BTC-USD");
    assert.equal(row.side, side);
    assert.equal(Number(row.requested_base), size);
    for (const key of ["as_of_utc", "baseline_exchange", "savings_usd", "savings_bps"])
      assert.equal(row[key], route[key]);
  }
  const sign = side === "buy" ? 1 : -1;
  const books = new Map();
  for (const venue of venues) {
    assert.equal(venue.row_type, "venue");
    assert.equal(venue.state, "open");
    assert.ok(
      Number.isFinite(Date.parse(venue.changed_at_utc)) && Number.isFinite(Date.parse(venue.seen_at_utc)),
    );
    assert.match(venue.fee_bps, /^\d+(?:\.\d{1,2})?$/);
    books.set(venue.exchange, { venue, level: 0, allocated: 0 });
  }
  assert.deepEqual([...books.keys()].sort(), ["bitfinex", "bitstamp", "coinbase", "kraken"]);
  assert.ok(fills.length && fills.length <= 100);
  let last = -Infinity,
    filled = 0,
    notional = 0,
    fees = 0;
  for (const [i, row] of fills.entries()) {
    const book = books.get(row.exchange);
    assert.equal(row.row_type, "fill");
    assert.equal(Number(row.step), i + 1);
    assert.equal(Number(row.level), ++book.level);
    assert.ok(book.level <= 25);
    for (const key of ["state", "changed_at_utc", "seen_at_utc", "fee_bps", "allocated_base"])
      assert.equal(row[key], book.venue[key]);
    const price = Number(row.price_usd),
      available = Number(row.available_base);
    assert.ok(price > 0 && available > 0 && Number.isFinite(available) && Number(row.taken_base) > 0);
    const rate = Number(row.fee_bps) / 10000;
    const rank = price * (sign + rate);
    assert.ok(rank >= last - 1e-12 * price, "out of order after fees");
    last = rank;
    const taken = Math.min(available, size - filled),
      subtotal = taken * price;
    close(row.taken_base, taken, size);
    filled += taken;
    book.allocated += taken;
    notional += subtotal;
    fees += subtotal * rate;
    close(row.cumulative_base, filled, size);
    close(row.subtotal_usd, subtotal, price * size);
    close(row.level_fee_usd, subtotal * rate, price * size);
    close(row.level_net_usd, subtotal * (1 + sign * rate), price * size);
  }
  for (const { venue, allocated } of books.values()) close(venue.allocated_base, allocated, size);
  close(route.filled_base, filled, size);
  close(route.notional_usd, notional);
  close(route.fee_usd, fees, notional);
  const net = notional + sign * fees;
  close(route.net_usd, net);
  close(route.net_vwap_usd, net / filled);
  for (const row of [route, ...venues]) {
    close(row.remaining_base, size - Number(row.filled_base), size);
    assert.equal(row.status, Number(row.remaining_base) === 0 ? "complete" : "partial");
    close(row.net_usd, Number(row.notional_usd) + sign * Number(row.fee_usd));
  }
  const complete = venues.filter((v) => v.status === "complete");
  if (complete.length) {
    assert.equal(route.status, "complete");
    const best = complete.sort((a, b) => sign * (a.net_usd - b.net_usd))[0];
    const baseline = books.get(route.baseline_exchange).venue;
    assert.equal(baseline.status, "complete");
    close(baseline.net_usd, Number(best.net_usd));
    const savings = sign * (best.net_usd - net);
    close(route.savings_usd, savings, net);
    close(route.savings_bps, (savings * 10000) / best.net_usd, 10000);
  } else {
    assert.deepEqual([route.baseline_exchange, route.savings_usd, route.savings_bps], ["", "", ""]);
  }
  return { route, venues, fills };
}

async function exercise(page, origin) {
  await page.goto(origin + "/?asset=BTC&view=router&side=buy&size=1", { waitUntil: "domcontentloaded" });
  await page
    .locator("#routeState")
    .filter({ hasText: /4\s*\/\s*4/ })
    .waitFor({ timeout: 60000 });
  await page.locator("#routeFreeze").click();
  let frozen;
  async function sample(side, size) {
    assert.equal(await page.locator("#routeFreeze").getAttribute("aria-pressed"), "true");
    const bytes = await download(page, "#routeCSV");
    const { route, venues, fills } = verify(bytes, side, size);
    const stamps = [route.as_of_utc, ...venues.map((v) => [v.exchange, v.changed_at_utc, v.seen_at_utc])];
    frozen ??= stamps;
    assert.deepEqual(stamps, frozen);
    await page.locator("#routeInspect").click();
    assert.equal(await page.locator("#routeLevels tbody tr").count(), fills.length);
    assert.deepEqual(await download(page, "#routeSnapshotCSV"), bytes);
    await page.keyboard.press("Escape");
    const dir = process.env.FLUX_ROUTER_DIR;
    if (dir) {
      await mkdir(dir, { recursive: true });
      await writeFile(join(dir, `BTC-${Date.parse(route.as_of_utc)}-${side}-${size}.csv`), bytes, {
        flag: "wx",
      });
    }
    const count = venues.filter((v) => Number(v.allocated_base) > 0).length;
    const comparison = route.baseline_exchange
      ? `$${Number(route.savings_usd).toFixed(4)} saved vs ${route.baseline_exchange}`
      : "no full baseline";
    console.log(
      route.as_of_utc,
      side,
      size,
      "BTC",
      route.status,
      count,
      "venues",
      fills.length,
      "fills",
      comparison,
    );
    return venues;
  }
  await sample("buy", 1);
  // Probe visible capacity, then try a size within the deepest single book.
  const input = page.locator("#routeSize");
  await input.fill("100000");
  const venues = await sample("buy", 100000);
  const size = Number((0.95 * Math.max(...venues.map((v) => Number(v.filled_base)))).toFixed(8)) || 1;
  await input.fill(String(size));
  if (size !== 1) await sample("buy", size);
  await page.locator('[data-route-side="sell"]').click();
  await sample("sell", size);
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
    await exercise(page, url.origin);
  } finally {
    await browser.close();
  }
})().catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
