// node tests/browser/terminal-tape.cjs http://127.0.0.1:PORT
"use strict";
const assert = require("node:assert/strict");
const { chromium } = require("playwright-core");

const now = Date.parse("2026-05-20T12:01:00Z");

function send(socket, first, count) {
  const trades = Array.from({ length: count }, (_, i) => ({
    product_id: "BTC-USD",
    trade_id: String(first + i),
    time: new Date(now - 1000 + first + i).toISOString(),
    price: String(60000 + first + i),
    size: first + i === 1 ? "4" : first + i === 82 ? "8" : "1",
    side: "BUY",
  }));
  socket.send(JSON.stringify({ channel: "market_trades", events: [{ type: "update", trades }] }));
}

async function exercise(page, origin) {
  let feed, kraken;
  const errors = [];
  page.setDefaultTimeout(5000);
  page.on("pageerror", (error) => errors.push(error.message));
  await page.routeWebSocket(/.*/, (socket) => {
    const host = new URL(socket.url()).hostname;
    if (host === "ws.kraken.com") {
      socket.onMessage((raw) => {
        if (JSON.parse(raw).params.channel === "trade") kraken = socket;
      });
      return;
    }
    if (host !== "advanced-trade-ws.coinbase.com") return;
    socket.onMessage((raw) => {
      if (JSON.parse(raw).channel !== "market_trades") return;
      feed = socket;
      send(feed, 1, 80);
    });
  });
  await page.route("**/*", (route) => {
    const url = new URL(route.request().url());
    if (url.origin !== origin || route.request().method() !== "GET") {
      errors.push("Unexpected request " + url.href);
      return route.abort();
    }
    if (url.pathname === "/api/quotes") {
      const quotes = [{ venue: "coinbase", asset: "BTC", price: 60000 }];
      return route.fulfill({ json: { quotes, asOf: now } });
    }
    if (url.pathname === "/api/history") {
      const { venue, asset, minutes } = Object.fromEntries(url.searchParams);
      const step = Number(minutes) * 60000;
      const bars = [2, 1].map((i) => ({
        time: now - (now % step) - i * step,
        open: 60000,
        high: 60000,
        low: 60000,
        close: 60000,
        volume: 1,
      }));
      return route.fulfill({ json: { venue, asset, minutes: Number(minutes), bars, asOf: now - 2000 } });
    }
    if (url.pathname.startsWith("/api/")) return route.abort();
    return route.continue();
  });

  await page.clock.setFixedTime(new Date(now));
  await page.goto(origin + "/?venue=coinbase&asset=BTC");
  const prices = page.locator("#prints .print > span:nth-child(2)");
  async function check(newest) {
    const latest = (60000 + newest).toLocaleString("en-US", { minimumFractionDigits: 2 });
    await prices.first().filter({ hasText: latest }).waitFor();
    const displayed = (await prices.allTextContents()).map((price) => Number(price.replace(",", "")));
    assert.deepEqual(
      displayed,
      Array.from({ length: 80 }, (_, i) => 60000 + newest - i),
    );
  }
  await check(80);
  const clock = page.locator("#candleClock");
  await clock.filter({ hasText: "04:00" }).waitFor();
  assert.equal(await clock.getAttribute("datetime"), "PT240S");
  const tape = page.locator("#prints");
  const ratio = (index) =>
    tape
      .locator(".print")
      .nth(index)
      .evaluate((el) => parseFloat(el.style.getPropertyValue("--ratio")));
  assert.equal(await ratio(0), 25);
  await tape.evaluate((el) => (el.scrollTop = 115));

  // Count nodes, not mutation records. A single replaceChildren can detach the whole tape.
  const measure = await page.locator("#prints").evaluateHandle((list) => {
    const before = [...list.children];
    let added = 0;
    let removed = 0;
    const observer = new MutationObserver((records) => {
      for (const record of records) {
        added += record.addedNodes.length;
        removed += record.removedNodes.length;
      }
    });
    observer.observe(list, { childList: true });
    return () => {
      observer.disconnect();
      const retained = before.filter((node, i) => list.children[i + 1] === node).length;
      return { added, removed, retained };
    };
  });
  send(feed, 81, 1);
  await check(81);
  const changes = await measure.evaluate((finish) => finish());
  await measure.dispose();
  assert.deepEqual(changes, { added: 1, removed: 1, retained: 79 });
  assert.equal(await ratio(1), 100, "leaving maximum must rescale retained rows");
  assert.equal(await tape.evaluate((el) => el.scrollTop), 115, "an update must preserve scroll position");

  const close = page.locator("#readout b").nth(3);
  await close.filter({ hasText: "60,081.00" }).waitFor();
  await page.locator('[data-view="depth"]').click();
  assert(await clock.isHidden());
  await page.locator("#pause").click();
  assert.equal(await tape.evaluate((el) => el.scrollTop), 0);
  send(feed, 82, 3);
  await page.locator("#total").filter({ hasText: "84 trades" }).waitFor();
  await check(81);
  await page.locator('[data-view="price"]').click();
  await close.filter({ hasText: "60,084.00" }).waitFor();
  await page.locator("#pause").click();
  await check(84);
  assert.equal(await ratio(3), 12.5, "a new maximum must rescale retained rows");
  await page.locator("#filter").selectOption("kraken");
  await page.locator("#prints .empty").waitFor();
  assert.equal(await prices.count(), 0);
  await page.locator("#filter").selectOption("coinbase");
  await check(84);
  // A print from the other exchange arrived between two Coinbase prints.
  // Give it an older event time to verify that the tape keeps arrival order.
  kraken.send(
    JSON.stringify({
      channel: "trade",
      type: "update",
      data: [
        {
          symbol: "BTC/USD",
          trade_id: 84,
          price: 60123,
          qty: 2,
          side: "buy",
          timestamp: new Date(now - 2000).toISOString(),
        },
      ],
    }),
  );
  await page.locator("#total").filter({ hasText: "85 trades" }).waitFor();
  send(feed, 85, 1);
  await check(85);
  const first = await tape.locator(".print").first().elementHandle();
  await page.locator("#filter").selectOption("all");
  assert.deepEqual((await prices.allTextContents()).slice(0, 3), ["60,085.00", "60,123.00", "60,084.00"]);
  // Coinbase sends maker side. Kraken sends taker side.
  assert.deepEqual(await prices.evaluateAll((cells) => cells.slice(0, 2).map((cell) => [
    cell.dataset.side, cell.getAttribute("aria-label"),
  ])), [["S", "Sell at 60085 USD"], ["B", "Buy at 60123 USD"]]);
  assert(await first.evaluate((el) => el === el.parentElement?.firstElementChild));
  await page.locator("#filter").selectOption("coinbase");
  await check(85);
  assert.deepEqual(errors, []);
  console.log("Trade tape DOM changes for a single print", changes);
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
