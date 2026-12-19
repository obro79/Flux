// node tests/browser/terminal-ticks.cjs http://127.0.0.1:PORT
"use strict";
const assert = require("node:assert/strict");
const { chromium } = require("playwright-core");

const asOf = Date.parse("2026-05-20T12:07:00Z");
const bid = 0.0459178;
const ask = 0.0459179;
const quotes = [
  { venue: "kraken", asset: "DOGE", price: bid, bid, ask, low: bid, high: ask },
  { venue: "coinbase", asset: "DOGE", price: ask },
];

async function exercise(page, origin) {
  const errors = [];
  page.setDefaultTimeout(5000);
  page.on("pageerror", (error) => errors.push(error.message));
  await page.routeWebSocket(/.*/, (socket) => {
    if (new URL(socket.url()).hostname !== "ws.kraken.com") return;
    socket.onMessage((message) => {
      const { method, params } = JSON.parse(message);
      if (method !== "subscribe" || params.channel !== "trade") return;
      const data = [ask, bid].map((price, i) => ({
        symbol: "DOGE/USD",
        trade_id: 101 + i,
        timestamp: new Date(asOf - 1 + i).toISOString(),
        price,
        qty: 20,
        side: i ? "sell" : "buy",
      }));
      socket.send(JSON.stringify({ channel: "trade", type: "update", data }));
    });
  });
  await page.route("**/*", (route) => {
    const url = new URL(route.request().url());
    if (url.origin !== origin || route.request().method() !== "GET") {
      errors.push("Unexpected request " + url.href);
      return route.abort();
    }
    if (url.pathname === "/api/quotes") return route.fulfill({ json: { quotes, asOf } });
    if (url.pathname === "/api/history") {
      const { asset, venue, minutes } = Object.fromEntries(url.searchParams);
      const step = Number(minutes) * 60000;
      const bars = [1, 0].map((i) => ({
        time: asOf - (asOf % step) - i * step,
        open: bid,
        high: ask,
        low: bid,
        close: bid,
        volume: 20,
      }));
      return route.fulfill({ json: { asset, venue, minutes: Number(minutes), bars, asOf } });
    }
    if (url.pathname.startsWith("/api/")) return route.abort();
    return route.continue();
  });

  await page.clock.setFixedTime(new Date(asOf));
  await page.goto(origin + "/?venue=kraken&asset=DOGE");
  await page.locator("#gapTitle").filter({ hasText: "price gap" }).waitFor();
  await page.locator("#prints .print").nth(1).waitFor();

  await page.locator("#readout b").first().waitFor();
  const chart = page.locator("#chart");
  await chart.focus();
  await chart.press("ArrowLeft");
  await page.waitForFunction(() =>
    document.querySelector("#chart").getAttribute("aria-label")?.includes("12:00 UTC"),
  );
  assert.deepEqual(
    (await page.locator("#readout b").allTextContents()).slice(0, 4),
    [bid, ask, bid, bid].map(String),
    "OHLC readout should distinguish the high from the low",
  );
  assert((await chart.getAttribute("aria-label")).includes("H " + ask + ", L " + bid + ", C " + bid));
  await chart.press("Escape");

  // Inspect visible decimal text, not titles or the raw socket payload.
  async function price(selector, expected) {
    const cell = page.locator(selector);
    await cell.scrollIntoViewIfNeeded();
    assert(await cell.isVisible(), selector + " hidden");
    const text = await cell.innerText();
    assert.equal(Number(text.match(/\d+\.\d+/)?.[0]), expected, selector + " displayed " + text);
    assert(
      await cell.evaluate((node) => node.scrollWidth <= node.clientWidth + 1),
      selector + " clipped at " + page.viewportSize().width,
    );
  }

  for (const width of [1440, 390, 320]) {
    await page.setViewportSize({ width, height: 900 });
    await price("#price", bid);
    await page.locator("#pair").click();
    await price('.choice[data-asset="DOGE"] strong', bid);
    await page.locator('.market-venues [data-venue="coinbase"]').click();
    await price('.choice[data-asset="DOGE"] strong', ask);
    await page.keyboard.press("Escape");

    if (width < 556) await page.locator('button[data-panel="tape"]').click();
    await price("#prints .print:first-child > span:nth-child(2)", bid);
    await price("#prints .print:nth-child(2) > span:nth-child(2)", ask);
    if (width < 556) await page.locator('button[data-panel="watch"]').click();
    await price('.watch-button[data-asset="DOGE"] .quote b', bid);
    if (width < 556) await page.locator('button[data-panel="venues"]').click();
    const kraken = '#venueRows [data-venue="kraken"]';
    await price(kraken + " td:nth-child(2)", bid);
    await price('#venueRows [data-venue="coinbase"] td:nth-child(2)', ask);
    if (width >= 556) {
      await price(kraken + " td:nth-child(3)", bid);
      await price(kraken + " td:nth-child(4)", ask);
    }
    await price(kraken + " td:nth-child(5)", 0.0000001);
    await price("#gapTitle", 0.0000001);
    assert(
      await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth),
      width + "px overflow",
    );
  }
  assert.deepEqual(errors, []);
  console.log("DOGE ticks, spread and cross-venue gap preserved at desktop and phone widths");
}

(async () => {
  const url = new URL(process.argv[2]);
  assert(
    url.protocol === "http:" && ["127.0.0.1", "localhost"].includes(url.hostname),
    "Use a local preview",
  );
  const browser = await chromium.launch({ channel: "chrome", headless: true });
  try {
    const page = await browser.newPage({ serviceWorkers: "block", viewport: { width: 1440, height: 900 } });
    await exercise(page, url.origin);
  } finally {
    await browser.close();
  }
})().catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
