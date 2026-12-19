// node tests/browser/terminal-router.cjs http://127.0.0.1:PORT
"use strict";
const assert = require("node:assert/strict");
const { readFile } = require("node:fs/promises");
const { crc32 } = require("node:zlib");
const { chromium } = require("playwright-core");

const now = Date.parse("2026-05-20T12:01:00Z");
const venues = ["coinbase", "kraken", "bitstamp", "bitfinex"];

function snapshot(request) {
  if (request.channel === "level2" && request.product_ids[0] === "BTC-USD") {
    const updates = [
      { side: "bid", price_level: "9999", new_quantity: "4" },
      { side: "offer", price_level: "10000", new_quantity: "1" },
      { side: "offer", price_level: "10030", new_quantity: "3" },
    ];
    const events = [{ type: "snapshot", product_id: "BTC-USD", updates }];
    return ["coinbase", { channel: "l2_data", sequence_num: 0, events }];
  }
  if (request.params?.channel === "book" && request.params.symbol[0] === "BTC/USD") {
    const asks = [{ price: 10003, qty: 4 }];
    const bids = [{ price: 9998, qty: 4 }];
    const data = [{ symbol: "BTC/USD", asks, bids, checksum: crc32("10003499984") }];
    return ["kraken", { channel: "book", type: "snapshot", data }];
  }
  if (request.data?.channel === "order_book_btcusd") {
    const data = { microtimestamp: String(now * 1000), asks: [["10009", "4"]], bids: [["9997", "4"]] };
    return ["bitstamp", { event: "data", channel: request.data.channel, data }];
  }
  if (request.channel === "book" && request.symbol === "tBTCUSD") {
    return [
      "bitfinex",
      { event: "subscribed", channel: "book", symbol: "tBTCUSD", chanId: 7 },
      [
        7,
        [
          [9996, 1, 4],
          [10010, 1, -4],
        ],
        1,
      ],
    ];
  }
}

async function mockMarkets(page, origin, timestamp = now) {
  const errors = [];
  const depth = new Map();
  page.setDefaultTimeout(7000);
  page.on("pageerror", (error) => errors.push(error.message));
  await page.routeWebSocket(/.*/, (socket) => {
    socket.onMessage((raw) => {
      const frames = snapshot(JSON.parse(raw));
      if (!frames) return;
      const [venue, ...messages] = frames;
      if (depth.has(venue)) errors.push("Duplicate depth subscription for " + venue);
      depth.set(venue, socket);
      socket.onClose(() => depth.delete(venue));
      for (const message of messages) socket.send(JSON.stringify(message));
    });
  });
  await page.route("**/*", (route) => {
    const url = new URL(route.request().url());
    if (url.origin !== origin || route.request().method() !== "GET") {
      errors.push("Unexpected request " + url.href);
      return route.abort();
    }
    if (url.pathname === "/api/quotes") {
      const quotes = venues.map((venue) => ({ venue, asset: "BTC", price: 10000 }));
      return route.fulfill({ json: { quotes, asOf: timestamp } });
    }
    if (url.pathname === "/api/history") {
      const { venue, asset, minutes } = Object.fromEntries(url.searchParams);
      const step = Number(minutes) * 60000;
      const bars = [2, 1].map((i) => ({
        time: timestamp - (timestamp % step) - i * step,
        open: 10000,
        high: 10000,
        low: 10000,
        close: 10000,
        volume: 1,
      }));
      return route.fulfill({ json: { venue, asset, minutes: Number(minutes), bars, asOf: timestamp } });
    }
    if (url.pathname.startsWith("/api/")) return route.abort();
    return route.continue();
  });

  return { errors, depth };
}

async function exercise(page, origin) {
  const { errors, depth } = await mockMarkets(page, origin);
  await page.clock.setFixedTime(new Date(now));
  await page.goto(origin + "/?view=router&side=buy&asset=BTC&size=3&fees=0,0,0,0");
  const find = (selector) => page.locator(selector);
  const row = (venue) => '#routeRows tr[data-route-venue="' + venue + '"]';
  const size = find("#routeSize");
  const freeze = find("#routeFreeze");
  const save = find("#routeCSV");
  async function number(selector, expected) {
    await page.waitForFunction(
      ([selector, expected]) => {
        const label = document.querySelector(selector)?.textContent.replaceAll(",", "");
        return Number(label?.match(/[-+]?\d+(?:\.\d+)?/)?.[0]) === expected;
      },
      [selector, expected],
    );
  }
  async function csv() {
    const [file] = await Promise.all([page.waitForEvent("download"), save.click()]);
    return readFile(await file.path());
  }

  await find("#router").waitFor();
  await find("#routeState")
    .filter({ hasText: /4\s*\/\s*4/ })
    .waitFor();
  assert.equal(depth.size, 4);
  assert.equal(await size.inputValue(), "3");
  assert.equal(await find('#routeRows tr[data-route-venue][data-status="full"]').count(), 4);
  // Kraken alone costs 30,009. One BTC on Coinbase plus two on Kraken costs 30,006.
  await find("#routeBaseline")
    .filter({ hasText: /Kraken/i })
    .waitFor();
  await number("#routeSavings", 3);
  await number("#routeAverage", 10002);
  await number("#routeFilled", 3);
  for (const [i, price] of [10020, 10003, 10009, 10010].entries()) {
    await number(row(venues[i]) + ' [data-field="vwap"]', price);
  }
  await number(row("coinbase") + ' [data-field="allocation"]', 1);
  await number(row("kraken") + ' [data-field="allocation"]', 2);
  await find("#routeInspect").click();
  await find("#sheet #routeLevels tbody tr").first().waitFor();
  assert.equal(await find("#routeLevels tbody tr").count(), 2);
  await page.keyboard.press("Escape");
  await find("#sheet").waitFor({ state: "hidden" });

  await find('[data-route-side="sell"]').click();
  await number("#routeAverage", 9999);
  await number("#routeSavings", 0);
  await find("#routeBaseline")
    .filter({ hasText: /Coinbase/i })
    .waitFor();
  assert.equal(new URL(page.url()).searchParams.get("side"), "sell");
  await find('[data-route-side="buy"]').click();
  await number("#routeSavings", 3);

  // A combined fill can be complete even when no single venue is comparable.
  await size.fill("5");
  await number("#routeFilled", 5);
  assert.equal(await find('#routeRows tr[data-status="partial"]').count(), 4);
  assert.equal(await find("#routeSavings").innerText(), "—");
  await size.fill("17");
  await number("#routeFilled", 16);
  assert.equal(await find("#routeSavings").innerText(), "—");
  await size.fill("3");
  await number("#routeSavings", 3);

  for (const fee of [10, 0]) {
    await find("#routeFees").click();
    await find('[data-route-fee="coinbase"]').fill(String(fee));
    await find("#applyFees").click();
    await number("#routeAverage", fee ? 10003 : 10002);
    await number("#routeSavings", fee ? 0 : 3);
  }
  // Compare the largest complete single-venue size, then move the
  // selection on the curve without changing the captured books.
  await find("#routeLimit").click();
  assert.equal(await size.inputValue(), "4");
  assert.equal(await freeze.getAttribute("aria-pressed"), "true");
  await find("#routePlot").press("ArrowLeft");
  assert.equal(await size.inputValue(), "3.96");
  await find("#routePlot").press("End");
  assert.equal(await size.inputValue(), "4");
  await freeze.click();
  await size.fill("3");
  for (const width of [320, 390, 545, 768, 1100, 1440]) {
    await page.setViewportSize({ width, height: width === 320 ? 568 : 800 });
    await find("#router").waitFor();
    assert(
      await page.evaluate(() => {
        const panel = document.getElementById("router");
        return (
          document.documentElement.scrollWidth <= innerWidth &&
          panel.scrollHeight <= panel.clientHeight + 1 &&
          panel.scrollWidth <= panel.clientWidth + 1
        );
      }),
      "Router layout overflow at " + width,
    );
  }
  await page.setViewportSize({ width: 1440, height: 920 });

  await freeze.click();
  assert.equal(await freeze.getAttribute("aria-pressed"), "true");
  const held = await csv();
  const [header, ...lines] = held.toString("utf8").trim().split(/\r?\n/);
  const keys = header.split(",");
  const rows = lines.map((line) => {
    const values = line.split(",");
    return Object.fromEntries(keys.map((key, i) => [key, values[i]]));
  });
  assert.deepEqual(
    rows.map((r) => r.row_type),
    ["route", "venue", "venue", "venue", "venue", "fill", "fill"],
  );
  assert.equal(rows[0].baseline_exchange, "kraken");
  assert.equal(Number(rows[0].savings_usd), 3);
  assert.deepEqual(
    rows.slice(-2).map((r) => [r.exchange, Number(r.taken_base)]),
    [
      ["coinbase", 1],
      ["kraken", 2],
    ],
  );

  await page.clock.setFixedTime(new Date(now + 11000));
  assert.deepEqual(await csv(), held);
  await freeze.click();
  for (const venue of venues) await find(row(venue) + '[data-status="stale"]').waitFor();
  assert(await save.isDisabled());
  await find('[data-view="price"]').click();
  await find("#router").waitFor({ state: "hidden" });
  const deadline = Date.now() + 3000;
  while (depth.size > 1 && Date.now() < deadline) await new Promise((resolve) => setTimeout(resolve, 25));
  assert.deepEqual([...depth.keys()], ["coinbase"]);
  async function reopen(query) {
    await page.goto("about:blank");
    const timeout = Date.now() + 3000;
    while (depth.size && Date.now() < timeout) await new Promise((resolve) => setTimeout(resolve, 25));
    assert.equal(depth.size, 0);
    await page.goto(origin + "/?view=router&size=3" + query);
    await find("#routeState").filter({ hasText: "4/4" }).waitFor();
  }
  const profile = () => new URL(page.url()).searchParams.get("fees");
  const fees = () => find("[data-route-fee]").evaluateAll((inputs) => inputs.map((el) => Number(el.value)));
  const entry = [60, 80, 40, 0];
  await reopen("");
  await number("#routeAverage", 10010);
  await find("#routeFees").click();
  assert.deepEqual(await fees(), entry);
  await find("#resetFees").click();
  assert.deepEqual(await fees(), [0, 0, 0, 0]);
  await find("#applyFees").click();
  await number("#routeSavings", 3);
  assert.equal(profile(), "0,0,0,0");
  await find("#routeFees").click();
  await find('[data-route-fee="coinbase"]').fill("0.001");
  assert(await find("#applyFees").isDisabled());
  await find('[data-route-fee="coinbase"]').fill("0.01");
  await find("#applyFees").click();
  assert.equal(profile(), "0.01,0,0,0");
  await reopen("&fees=" + profile());
  await number("#routeSavings", 2.99);
  await find("#routeFees").click();
  assert.deepEqual(await fees(), [0.01, 0, 0, 0]);
  await find("#entryFees").click();
  assert.deepEqual(await fees(), entry);
  await find("#applyFees").click();
  assert.equal(profile(), entry.join(","));
  await number("#routeAverage", 10010);
  await find("#routeFees").click();
  const enabled = find('[data-enabled="bitfinex"]');
  assert(await enabled.isChecked());
  await enabled.uncheck();
  await find("#applyFees").click();
  await find(row("bitfinex") + '[data-status="excluded"]').waitFor();
  await find("#routeBaseline").filter({ hasText: /Bitstamp/i }).waitFor();
  await number("#routeAverage", 10049.04);

  await reopen("&fees=10,20,30,");
  await find("#routeMessage").filter({ hasText: "Invalid fees" }).waitFor();
  assert.equal(await find("#routeSavings").innerText(), "—");
  assert(await save.isDisabled());
  await find("#routeFees").click();
  assert.deepEqual(await fees(), [0, 0, 0, 0]);
  await find('[data-route-fee="coinbase"]').fill("1001");
  assert(await find("#applyFees").isDisabled());
  await find("#resetFees").click();
  await find("#applyFees").click();
  await number("#routeSavings", 3);
  assert.equal(profile(), "0,0,0,0");
  await find("#routeFees").click();
  await find('[data-route-fee="coinbase"]').fill("10");
  await find("#applyFees").click();
  await number("#routeSavings", 0);
  assert.equal(profile(), "10,0,0,0");
  assert.deepEqual(errors, []);
  console.log(
    "Four depth feeds, split savings, fees, partial routes, frozen export, stale books and teardown passed",
  );
}

async function run(test) {
  const url = new URL(process.argv[2]);
  assert(
    url.protocol === "http:" && ["127.0.0.1", "localhost"].includes(url.hostname),
    "Use a local preview URL",
  );
  const browser = await chromium.launch({ channel: "chrome", headless: true });
  try {
    const page = await browser.newPage({ serviceWorkers: "block", viewport: { width: 1440, height: 920 } });
    await test(page, url.origin);
  } finally {
    await browser.close();
  }
}

module.exports = { mockMarkets, run };
if (require.main === module)
  run(exercise).catch((error) => {
    console.error(error);
    process.exitCode = 1;
  });
