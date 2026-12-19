// Run against scripts/serve_site.mjs. Only local static assets reach the preview server.
"use strict";
const assert = require("node:assert/strict");
const { chromium } = require("playwright-core");

const minute = Date.parse("2026-05-20T12:00:00Z");
const cutoff = minute + 1000;

function history(params, asOf) {
  const minutes = Number(params.get("minutes"));
  const bars = Array.from({ length: 60 }, (_, i) => ({
    time: minute - (59 - i) * minutes * 60000,
    open: 60000,
    high: 60020,
    low: 59990,
    close: 60010,
    volume: 10,
  }));
  // The refresh also owns ticks 1 through 101, including the high.
  if (asOf > cutoff) Object.assign(bars.at(-1), { high: 60123, close: 60015, volume: 10 + 101 * 0.125 });
  return { venue: params.get("venue"), asset: params.get("asset"), minutes, asOf, bars };
}

function burst(socket, from, end) {
  // Tick zero is already in REST. Tick one sets a high that falls off the 4,096-trade tape.
  for (let i = from; i < end; i += 500) {
    const trades = Array.from({ length: Math.min(500, end - i) }, (_, j) => {
      const n = i + j;
      return {
        product_id: "BTC-USD",
        trade_id: String(100000 + n),
        time: new Date(n === 0 ? cutoff : cutoff + 1000 + Math.floor(n / 2)).toISOString(),
        price: n === 0 ? "60010" : n === 1 ? "60123" : "60015",
        size: "0.125",
        side: "SELL",
      };
    });
    socket.send(JSON.stringify({ channel: "market_trades", events: [{ type: "update", trades }] }));
  }
}

async function exercise(browser, origin) {
  const context = await browser.newContext({
    serviceWorkers: "block",
    viewport: { width: 1440, height: 920 },
  });
  const errors = [];
  let trades, releaseHistory;
  const initialHistory = new Promise((resolve) => {
    releaseHistory = resolve;
  });
  let requests = 0;
  try {
    await context.routeWebSocket(/.*/, (socket) => {
      socket.onMessage((raw) => {
        if (new URL(socket.url()).hostname !== "advanced-trade-ws.coinbase.com") return;
        if (JSON.parse(raw).channel !== "market_trades") return;
        trades = socket;
        burst(socket, 0, 5001);
      });
    });
    await context.route("**/*", async (route) => {
      const url = new URL(route.request().url());
      if (url.origin !== origin || route.request().method() !== "GET") {
        errors.push("Unexpected request " + url.href);
        return route.abort();
      }
      if (url.pathname === "/api/quotes") {
        const quotes = [{ venue: "coinbase", asset: "BTC", price: 60010, open: 60000 }];
        return route.fulfill({ json: { quotes, asOf: minute + 45000 } });
      }
      if (url.pathname === "/api/history") {
        const params = url.searchParams;
        const selected = params.get("minutes") === "1" && params.get("asset") === "BTC";
        if (selected && ++requests === 1) await initialHistory;
        return route.fulfill({ json: history(params, requests > 1 ? cutoff + 1050 : cutoff) });
      }
      if (url.pathname.startsWith("/api/")) return route.abort();
      return route.continue();
    });

    const page = await context.newPage();
    page.setDefaultTimeout(10000);
    page.on("pageerror", (error) => errors.push(error.message));
    await page.clock.setFixedTime(new Date(minute + 45000));
    await page.goto(origin + "/?venue=coinbase&asset=BTC&minutes=1", { waitUntil: "domcontentloaded" });
    await page.locator("#total").filter({ hasText: "5,001 trades" }).waitFor();
    assert.equal(requests, 1, "The initial chart request should still be pending");
    releaseHistory();
    await page.locator("#placeholder").waitFor({ state: "hidden" });
    await page.locator("#readout b").first().waitFor();
    const values = await page.locator("#readout b").allTextContents();
    // REST owns the open and includes tick zero. Only 5,000 later sizes contribute.
    assert.deepEqual(values.slice(0, 5), ["60,000.00", "60,123.00", "59,990.00", "60,015.00", "635"]);
    assert.equal(await page.locator("#chartNotice").textContent(), "");

    // A fresh cutoff now splits a minute whose earliest uncovered ticks have
    // fallen out of both retention windows. Re-selecting 1m refreshes stale REST.
    burst(trades, 5001, 66000);
    await page.locator("#total").filter({ hasText: "66,000 trades" }).waitFor();
    await page.locator('#intervals [data-minutes="1"]').click();
    await page
      .locator("#chartNotice")
      .filter({ hasText: /Partial candle/i })
      .waitFor();
    assert.equal(requests, 2);
    assert.deepEqual(errors, []);
    console.log("Late history preserved high and volume, and flagged missing trades");
  } finally {
    releaseHistory();
    await context.close();
  }
}

(async () => {
  const url = new URL(process.argv[2]);
  assert(
    url.protocol === "http:" && ["127.0.0.1", "localhost"].includes(url.hostname),
    "Use a local preview URL",
  );
  const browser = await chromium.launch({ channel: "chrome", headless: true });
  try {
    await exercise(browser, url.origin);
  } finally {
    await browser.close();
  }
})().catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
