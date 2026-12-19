// node tests/browser/terminal-rolling.cjs http://127.0.0.1:PORT
"use strict";
const assert = require("node:assert/strict");
const { chromium } = require("playwright-core");

function history(params, asOf) {
  const { venue, asset } = Object.fromEntries(params);
  const minutes = Number(params.get("minutes"));
  const step = minutes * 60000;
  const end = Math.floor(asOf / step) * step;
  // At 12:07, the rolling boundary falls inside yesterday's 12:00 candle.
  // Neither the preceding candle nor the first one after the boundary is correct.
  const bars = Array.from({ length: 98 }, (_, i) => ({
    time: end - (97 - i) * step,
    open: i === 1 && minutes === 15 ? 100 : i === 0 ? 80 : 105,
    high: 111,
    low: 79,
    close: 110,
    volume: 1,
  }));
  return { venue, asset, minutes, asOf, bars };
}

async function exercise(page, origin) {
  let now = Date.parse("2026-05-20T12:07:00Z");
  const requests = [];
  const errors = [];
  const channels = new Map();
  page.setDefaultTimeout(5000);
  page.on("pageerror", (error) => errors.push(error.message));
  await page.routeWebSocket(/.*/, (socket) => {
    if (new URL(socket.url()).hostname !== "ws.kraken.com") return;
    socket.onMessage((message) => {
      const { method, params } = JSON.parse(message);
      if (method === "subscribe") channels.set(params.channel, socket);
    });
  });
  await page.route("**/*", (route) => {
    const url = new URL(route.request().url());
    if (url.origin !== origin || route.request().method() !== "GET") {
      errors.push("Unexpected request " + url.href);
      return route.abort();
    }
    if (url.pathname === "/api/quotes") {
      const quotes = [
        { venue: "kraken", asset: "BTC", price: 110 },
        { venue: "kraken", asset: "DOT", price: 8 },
      ];
      return route.fulfill({ json: { quotes, asOf: now } });
    }
    if (url.pathname === "/api/history") {
      requests.push(url.search);
      return route.fulfill({ json: history(url.searchParams, now) });
    }
    if (url.pathname.startsWith("/api/")) return route.abort();
    return route.continue();
  });

  // Let the watchlist finish its two-worker queue before counting picker requests.
  const watchlistLoaded = () =>
    page.waitForResponse((response) => {
      const url = new URL(response.url());
      return url.pathname === "/api/history" && url.searchParams.get("asset") === "XRP";
    });

  async function check(btc, dot) {
    await page.locator("#change").filter({ hasText: btc }).waitFor();
    await page.locator("#mode").filter({ hasText: "Snapshot" }).waitFor();
    const hint = btc.startsWith("≈") ? /Estimated.*2026-05-19 12:00 UTC/ : /Kraken rolling ticker/;
    assert.equal(await page.locator("#change").innerText(), btc);
    assert.match(await page.locator("#change").getAttribute("aria-description"), hint);
    assert.match(await page.locator('.watch-button[data-asset="BTC"] output').getAttribute("title"), hint);
    assert.equal(await page.locator('.watch-button[data-asset="BTC"] output').innerText(), btc);
    assert.equal(await page.locator("#prints .print").count(), 0);
    const count = requests.length;
    await page.locator("#pair").click();
    for (const [asset, value] of [
      ["BTC", btc],
      ["DOT", dot],
    ]) {
      const cell = page.locator(`.choice[data-asset="${asset}"] .market-change`);
      await cell.scrollIntoViewIfNeeded();
      if (asset === "BTC") assert.match(await cell.getAttribute("aria-description"), hint);
      assert.equal(await cell.locator("span:last-child").innerText(), value, asset + " picker");
    }
    await page.keyboard.press("Escape");
    assert.equal(requests.length, count, "Opening the picker should reuse existing history");
    assert(!requests.some((query) => query.includes("asset=DOT")), "DOT should have no history");
  }

  await page.clock.setFixedTime(new Date(now));
  await Promise.all([watchlistLoaded(), page.goto(origin + "/?venue=kraken&asset=BTC")]);
  await check("≈+10.00%", "—");
  const socket = channels.get("trade");
  assert(socket && channels.get("ticker") === socket, "Kraken trades and tickers should share a socket");
  const timestamp = new Date(now).toISOString();
  socket.send(
    JSON.stringify({
      channel: "ticker",
      type: "snapshot",
      data: [
        { symbol: "BTC/USD", last: 110, change: 22, timestamp },
        { symbol: "DOT/USD", last: 8, change: -2, timestamp },
      ],
    }),
  );
  await check("+25.00%", "−20.00%");

  // Refresh both REST sources, leaving the socket silent past the ticker's expiry.
  now += 181000;
  await page.clock.setFixedTime(new Date(now));
  await Promise.all([
    watchlistLoaded(),
    page.evaluate(() => document.dispatchEvent(new Event("visibilitychange"))),
  ]);
  await check("≈+10.00%", "—");
  for (const width of [320, 355, 390]) {
    await page.setViewportSize({ width, height: 760 });
    const summary = await page.locator("#change").boundingBox();
    assert(summary && summary.x >= 0 && summary.x + summary.width <= width, "visible change at " + width);
    await page.locator("#pair").click();
    const cell = page.locator('.choice[data-asset="BTC"] .market-change');
    const rect = await cell.boundingBox();
    assert(rect && rect.x >= 0 && rect.x + rect.width <= width, "visible picker at " + width);
    assert.equal(await cell.locator("span:last-child").innerText(), "≈+10.00%");
    assert(
      await cell.evaluate((node) => node.scrollWidth <= node.clientWidth + 1),
      "change fits at " + width,
    );
    await page.keyboard.press("Escape");
  }
  assert.deepEqual(errors, []);
  console.log(
    "Kraken rolling changes agree across quote, watchlist and picker before and after ticker expiry",
  );
}

(async () => {
  const url = new URL(process.argv[2]);
  assert(
    url.protocol === "http:" && ["127.0.0.1", "localhost"].includes(url.hostname),
    "Use a local preview",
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
