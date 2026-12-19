// node tests/browser/terminal-history.cjs http://127.0.0.1:PORT
"use strict";
const assert = require("node:assert/strict");
const { chromium } = require("playwright-core");

const start = Date.parse("2026-05-20T12:01:00Z");

function history(params, now, attempt) {
  const { venue, asset } = Object.fromEntries(params);
  const minutes = Number(params.get("minutes"));
  const step = minutes * 60000;
  const bars = [3, 1, 0].map((offset) => ({
    time: Math.floor(now / step) * step - offset * step,
    open: 60000,
    high: 60020,
    low: 59990,
    close: 60010,
    volume: 10,
  }));
  // The close looks valid, but a high below the close makes this response unusable.
  if (minutes === 60) bars.splice(0, 2);
  if (attempt === 2) bars.at(-1).close = 60030;
  if (attempt === 4) Object.assign(bars.at(-1), { high: 60045, close: 60035, volume: 14 });
  return { venue, asset, minutes, bars, asOf: now - 10000 };
}

async function exercise(page, origin) {
  let now = start;
  let attempts = 0;
  let resume;
  const pending = new Promise((resolve) => {
    resume = resolve;
  });
  const charts = [];
  const errors = [];
  page.setDefaultTimeout(5000);
  page.on("pageerror", (error) => errors.push(error.message));
  await page.routeWebSocket(/.*/, (socket) => {
    if (new URL(socket.url()).hostname !== "advanced-trade-ws.coinbase.com") return;
    socket.onMessage((raw) => {
      if (JSON.parse(raw).channel !== "market_trades") return;
      // This print belongs after the first snapshot and inside the recovered snapshot.
      const trade = {
        product_id: "BTC-USD",
        trade_id: "901",
        time: new Date(start - 5000).toISOString(),
        price: "60025",
        size: "2",
        side: "BUY",
      };
      const events = [{ type: "update", trades: [trade] }];
      socket.send(JSON.stringify({ channel: "market_trades", events }));
    });
  });
  await page.route("**/*", async (route) => {
    const url = new URL(route.request().url());
    if (url.origin !== origin || route.request().method() !== "GET") {
      errors.push("Unexpected request " + url.href);
      return route.abort();
    }
    if (url.pathname === "/api/quotes") {
      const quotes = [{ venue: "coinbase", asset: "BTC", price: 60010, open: 60000 }];
      return route.fulfill({ json: { quotes, asOf: now } });
    }
    if (url.pathname === "/api/history") {
      const params = url.searchParams;
      const selected = params.get("minutes") === "5" && params.get("asset") === "BTC";
      charts.push(url.search);
      const attempt = selected ? ++attempts : 0;
      if (attempt === 3) await pending;
      return route.fulfill({ json: history(params, now, attempt) });
    }
    if (url.pathname.startsWith("/api/")) return route.abort();
    return route.continue();
  });

  async function refresh() {
    now += 31000;
    await page.clock.setFixedTime(new Date(now));
    await page.evaluate(() => document.dispatchEvent(new Event("visibilitychange")));
  }

  await page.clock.setFixedTime(new Date(now));
  await page.goto(origin + "/?venue=coinbase&asset=BTC&minutes=5");
  const values = page.locator("#readout b");
  const notice = page.locator("#chartNotice");
  const current = async () => (await values.allTextContents()).slice(0, 5);
  await page.locator("#placeholder").waitFor({ state: "hidden" });
  await values.nth(3).filter({ hasText: "60,025.00" }).waitFor();
  const previous = await current();
  assert.deepEqual(previous, ["60,000.00", "60,025.00", "59,990.00", "60,025.00", "12"]);
  assert.equal(await notice.textContent(), "");

  await refresh();
  await notice.filter({ hasText: "History refresh delayed" }).waitFor();
  assert.deepEqual(await current(), previous, "Keep the last good snapshot and its live tail");
  assert(await page.locator("#placeholder").isHidden());

  const retry = page.getByRole("button", { name: "Retry price history" });
  await retry.waitFor();
  assert.match(await retry.getAttribute("title"), /12:00:50 UTC/);
  for (const width of [320, 390, 768, 1024, 1440]) {
    await page.setViewportSize({ width, height: 900 });
    const fits = await page.locator(".chart-foot").evaluate(async (foot) => {
      await new Promise(requestAnimationFrame);
      const rect = foot.getBoundingClientRect();
      return (
        foot.scrollWidth <= foot.clientWidth + 1 &&
        ["#retryHistory", "#chartNotice", "#help"].every((selector) => {
          const node = document.querySelector(selector);
          const box = node.getBoundingClientRect();
          return (
            box.width > 0 &&
            box.right <= rect.right + 1 &&
            box.left >= rect.left - 1 &&
            box.bottom <= rect.bottom + 1
          );
        })
      );
    });
    assert(fits, "history recovery controls at " + width);
  }
  const before = charts.length;
  await retry.focus();
  await page.keyboard.press("Enter");
  await notice.filter({ hasText: "Refreshing history" }).waitFor();
  assert.equal(await retry.getAttribute("aria-disabled"), "true");
  await page.keyboard.press("Enter");
  resume();
  await retry.waitFor({ state: "hidden" });
  assert.equal(await page.evaluate(() => document.activeElement.id), "chart");
  assert.equal(charts.length, before + 1, "retry should request only the visible chart once");
  assert.equal(await notice.textContent(), "");
  assert.deepEqual(
    await current(),
    previous,
    "A newer timestamp on unchanged history must retain the live trade",
  );

  await refresh();
  await values.nth(3).filter({ hasText: "60,035.00" }).waitFor();
  assert.deepEqual(await current(), ["60,000.00", "60,045.00", "59,990.00", "60,035.00", "14"]);
  assert.equal(await notice.textContent(), "");
  assert.equal(attempts, 4);
  await page.locator('#intervals [data-minutes="60"]').click();
  await notice.filter({ hasText: "One candle available" }).waitFor();
  assert(await page.locator("#placeholder").isHidden());
  await values.nth(3).filter({ hasText: "60,010.00" }).waitFor();
  assert.deepEqual(errors, []);
  console.log("Invalid history preserved the chart and live tail. The next snapshot recovered cleanly.");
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
