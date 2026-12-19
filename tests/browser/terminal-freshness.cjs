// Local preview only. All REST data is synthetic and WebSockets never connect upstream.
"use strict";
const assert = require("node:assert/strict");
const { chromium } = require("playwright-core");

async function exercise(page, origin) {
  const start = Date.parse("2026-05-20T12:00:00Z");
  const errors = [];
  const sockets = new Set();
  let now = start;
  let batches = 0;
  page.setDefaultTimeout(5000);
  page.on("pageerror", (error) => errors.push(error.message));
  await page.routeWebSocket(/.*/, (socket) => {
    sockets.add(new URL(socket.url()).hostname);
    socket.onMessage(() => {});
  });
  await page.route("**/*", (route) => {
    const url = new URL(route.request().url());
    if (url.origin !== origin || route.request().method() !== "GET") {
      errors.push("Unexpected request " + url.href);
      return route.abort();
    }
    if (url.pathname === "/api/quotes") {
      batches++;
      const quotes = [{ venue: "kraken", asset: "BTC", price: 61000 + batches, open: 60000 }];
      if (batches === 1 || batches === 4) {
        quotes.push({ venue: "coinbase", asset: "BTC", price: batches === 1 ? 60010 : 60025, open: 60000 });
      }
      return route.fulfill({ json: { quotes, asOf: now } });
    }
    if (url.pathname === "/api/history") {
      const { venue, asset, minutes } = Object.fromEntries(url.searchParams);
      const step = Number(minutes) * 60000;
      const bars = [1, 0].map((i) => ({
        time: now - (now % step) - i * step,
        open: 59000,
        high: 59001,
        low: 59000,
        close: 59001,
        volume: 1,
      }));
      return route.fulfill({ json: { venue, asset, minutes: Number(minutes), bars, asOf: now } });
    }
    if (url.pathname.startsWith("/api/")) return route.abort();
    return route.continue();
  });

  // Change wall time only, leaving the silent sockets' inactivity watchdogs on real time.
  await page.clock.setFixedTime(new Date(start));
  await page.goto(origin + "/?venue=coinbase&asset=BTC");
  async function check(seconds, batch, price, mode) {
    if (seconds) {
      now = start + seconds * 1000;
      await page.clock.setFixedTime(new Date(now));
      // The production foreground handler repaints and refreshes quotes older than 30s.
      await page.evaluate(() => document.dispatchEvent(new Event("visibilitychange")));
    }
    // Wait for the new partial response to render before inspecting the omitted venue.
    await page
      .locator('#venueRows [data-venue="kraken"] td:nth-child(2)')
      .filter({ hasText: "61,00" + batch })
      .waitFor();
    assert.equal(batches, batch);
    const cached = mode === "Cached";
    for (const selector of ["#price", '#venueRows [data-venue="coinbase"] td:nth-child(2)']) {
      const cell = page.locator(selector);
      assert.equal(await cell.evaluate((element) => element.hasAttribute("data-cached")), cached);
      assert.equal(!!(await cell.getAttribute("aria-description")), cached);
    }
    const gap = await page.locator("#gapTitle").textContent();
    if (batch === 2 || batch === 3) assert.equal(gap, "One current price");
    else assert.match(gap, /price gap$/);
    assert.equal(await page.locator("#price").textContent(), price, "Selected price at " + seconds + "s");
    assert.equal(await page.locator("#mode").textContent(), mode, "Mode at " + seconds + "s");
    assert(await page.locator("#candleClock").isHidden(), "A snapshot should have no live countdown");
  }

  await check(0, 1, "$60,010.00", "Snapshot");
  await check(31, 2, "$60,010.00", "Cached");
  await check(62, 3, "$60,010.00", "Cached");
  await page.locator("#health").click();
  assert.equal(await page.locator("#quoteAge").textContent(), "62s ago");
  await page.keyboard.press("Escape");
  await check(89, 3, "$60,010.00", "Cached");
  await check(91, 3, "—", "Waiting");
  await check(94, 4, "$60,025.00", "Snapshot");
  assert.equal(sockets.size, 4);
  assert.equal(await page.locator("#prints .print").count(), 0);
  assert.deepEqual(errors, []);
  console.log("Partial quote retention, original 90s expiry and recovery passed");
}

(async () => {
  const url = new URL(process.argv[2]);
  assert(
    url.protocol === "http:" && ["127.0.0.1", "localhost"].includes(url.hostname),
    "Use a local preview URL",
  );
  const browser = await chromium.launch({ channel: "chrome", headless: true });
  try {
    const page = await browser.newPage({ serviceWorkers: "block", viewport: { width: 1440, height: 920 } });
    await exercise(page, url.origin);
  } finally {
    await browser.close();
  }
})().catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
