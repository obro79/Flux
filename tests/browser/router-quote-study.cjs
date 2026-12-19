// Opt in: node tests/browser/router-quote-study.cjs http://127.0.0.1:4397/ 45 output.json [BTC,ETH]
// Public depth only. No terminal UI, authenticated APIs or orders.
"use strict";
const assert = require("node:assert/strict");
const { existsSync } = require("node:fs");
const { writeFile } = require("node:fs/promises");
const { chromium } = require("playwright-core");
const { headers } = require("../../web/vercel.json");

async function collect({ asset, seconds, cadenceMs, usd, volumeUsd }) {
  const [{ DepthPool }, { priceBooks }, { ids, perVenue }, { takerBps }, { validBook }] = await Promise.all([
    import("/depth-pool.mjs"),
    import("/router-quote.mjs"),
    import("/router-settings.mjs"),
    import("/router-fees.mjs"),
    import("/impact.mjs"),
  ]);
  const fees = perVenue((id) => takerBps(id, volumeUsd));
  const counters = () => ({ full: 0, cold: 0, hits: 0, misses: 0, oppositeOnly: 0, oppositeOnlyHits: 0 });
  const stats = {
    startedAt: new Date().toISOString(),
    quantity: null,
    ticks: 0,
    skips: 0,
    missingByVenue: perVenue(() => 0),
    unchangedBoth: 0,
    unchangedWithNewReceipt: 0,
    buy: counters(),
    sell: counters(),
  };
  const pool = new DepthPool();
  // Match the live router's watched pool, including updates ahead of chart delivery.
  const unwatch = pool.watch(() => {});
  let previous = {};

  // Include the curve's optional boundaryPrice Map in the value comparison.
  const serialize = (value) => JSON.stringify(value, (_, v) => (v instanceof Map ? [...v] : v));
  function sample() {
    stats.ticks++;
    const asOf = Date.now();
    const snapshot = pool.latest(asOf);
    const missing = ids.filter((id) => !validBook(snapshot[id]?.book));
    if (missing.length) {
      stats.skips++;
      for (const id of missing) stats.missingByVenue[id]++;
      previous = {};
      return;
    }
    if (stats.quantity === null) {
      const mids = ids
        .map((id) => {
          const { bids, asks } = snapshot[id].book;
          return (bids[0][0] + asks[0][0]) / 2;
        })
        .sort((a, b) => a - b);
      stats.quantity = Number((usd / ((mids[1] + mids[2]) / 2)).toFixed(8));
    }
    const last = previous.buy?.quoted.snapshot;
    const same = (key) =>
      last &&
      ids.every((id) => {
        const a = last[id].book[key],
          b = snapshot[id].book[key];
        return a.length === b.length && a.every(([price, size], i) => price === b[i][0] && size === b[i][1]);
      });
    const bids = same("bids"),
      asks = same("asks");
    if (bids && asks) {
      stats.unchangedBoth++;
      if (ids.some((id) => last[id].book.received !== snapshot[id].book.received))
        stats.unchangedWithNewReceipt++;
    }
    for (const side of ["buy", "sell"]) {
      const frame = { asset, asOf, quantity: stats.quantity, side, fees, snapshot };
      const prior = previous[side];
      const next = priceBooks(frame, prior?.quoted, prior?.curve);
      const fresh = priceBooks(frame);
      if (!fresh.quoted.result || !fresh.curve || serialize(next) !== serialize(fresh))
        throw Error(`Quote or curve mismatch for ${asset} ${side} at ${asOf}`);
      const row = stats[side];
      row.full++;
      if (!prior) row.cold++;
      const hit = next.quoted.result === prior?.quoted.result;
      if (hit) row.hits++;
      else row.misses++;
      if (side === "buy" ? asks && !bids : bids && !asks) {
        row.oppositeOnly++;
        if (hit) row.oppositeOnlyHits++;
      }
      previous[side] = next;
    }
  }

  let interval, timeout;
  try {
    pool.sync(asset, ids);
    await new Promise((resolve, reject) => {
      timeout = setTimeout(resolve, seconds * 1000);
      interval = setInterval(() => {
        try {
          sample();
        } catch (error) {
          reject(error);
        }
      }, cadenceMs);
    });
    stats.stoppedAt = new Date().toISOString();
    return stats;
  } finally {
    clearInterval(interval);
    clearTimeout(timeout);
    unwatch();
    pool.stop();
  }
}

async function runAsset(browser, url, settings) {
  const page = await browser.newPage({ serviceWorkers: "block" });
  const watchdog = setTimeout(() => page.close().catch(() => {}), (settings.seconds + 30) * 1000);
  try {
    const csp = headers[0].headers.find((h) => h.key === "Content-Security-Policy");
    await page.route("**/*", (route) => {
      const request = route.request();
      if (request.url() === url.href && request.isNavigationRequest())
        return route.fulfill({
          contentType: "text/html",
          headers: { [csp.key]: csp.value },
          body: `<!doctype html><meta http-equiv="Content-Security-Policy" content="script-src 'self'">`,
        });
      const target = new URL(request.url());
      return request.method() === "GET" &&
        target.origin === url.origin &&
        /^\/[\w-]+\.mjs$/.test(target.pathname)
        ? route.continue()
        : route.abort();
    });
    await page.goto(url.href);
    return await page.evaluate(collect, settings);
  } finally {
    clearTimeout(watchdog);
    await page.close();
  }
}

async function main() {
  const [site, duration, output, selection] = process.argv.slice(2);
  const seconds = Number(duration);
  assert.ok(
    site &&
      output &&
      Number.isInteger(seconds) &&
      seconds >= 2 &&
      seconds <= 7200 &&
      process.argv.length <= 6,
    "Usage: node tests/browser/router-quote-study.cjs <loopback_url> <seconds:2-7200> <new_file> [BTC,ETH,...]",
  );
  const url = new URL(site);
  assert.ok(
    url.protocol === "http:" &&
      ["localhost", "127.0.0.1", "[::1]"].includes(url.hostname) &&
      url.href === url.origin + "/",
    "Provide a loopback HTTP origin",
  );
  assert.ok(!existsSync(output), "Output already exists");
  const { symbols } = await import("../../web/catalog.mjs");
  const assets =
    selection === undefined
      ? symbols
      : selection
          .toUpperCase()
          .split(",")
          .map((s) => s.trim());
  assert.ok(
    new Set(assets).size === assets.length && assets.every((s) => symbols.includes(s)),
    "Invalid asset list",
  );
  // Follow the visible router's refresh interval. Faster sampling is useful
  // as a separate diagnostic, but should never be counted as terminal usage.
  const cadenceMs = Number(process.env.FLUX_SAMPLE_MS ?? 280);
  assert.ok([125, 280].includes(cadenceMs), "Use 125 or 280 ms sampling");
  const settings = { seconds, cadenceMs, usd: 10000, volumeUsd: 1e6 };
  const browser = await chromium.launch({ channel: "chrome", headless: true });
  try {
    const report = {
      version: 1,
      chrome: browser.version(),
      startedAt: new Date().toISOString(),
      ...settings,
      scope: "Four valid venues. Fixed size from first full tick. Misses include cold starts after skips.",
      assets: Object.fromEntries(assets.map((asset) => [asset, null])),
    };
    const queue = [...assets];
    async function worker() {
      while (queue.length) {
        const asset = queue.shift();
        const row = await runAsset(browser, url, { ...settings, asset });
        report.assets[asset] = row;
        console.log(asset, row.buy.full, "full ticks,", row.skips, "skips");
      }
    }
    await Promise.all(Array.from({ length: Math.min(2, assets.length) }, worker));
    report.stoppedAt = new Date().toISOString();
    await writeFile(output, JSON.stringify(report, null, 2) + "\n", { flag: "wx" });
  } finally {
    await browser.close();
  }
}

main().catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
