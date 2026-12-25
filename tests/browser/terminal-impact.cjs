// node tests/browser/terminal-impact.cjs http://127.0.0.1:PORT
"use strict";
const assert = require("node:assert/strict");
const { readFile } = require("node:fs/promises");
const { chromium } = require("playwright-core");

const now = Date.parse("2026-05-20T12:01:00Z");

function book(socket, sequence, rows) {
  const updates = rows.map(([side, price, size]) => ({
    side,
    price_level: String(price),
    new_quantity: String(size),
  }));
  const type = sequence === 0 ? "snapshot" : "update";
  socket.send(
    JSON.stringify({
      channel: "l2_data",
      sequence_num: sequence,
      events: [{ type, product_id: "BTC-USD", updates }],
    }),
  );
}

async function exercise(page, origin) {
  let feed;
  let sendSnapshot = true;
  const errors = [];
  page.setDefaultTimeout(6000);
  page.on("pageerror", (error) => errors.push(error.message));
  await page.routeWebSocket(/.*/, (socket) => {
    if (new URL(socket.url()).hostname !== "advanced-trade-ws.coinbase.com") return;
    socket.onMessage((raw) => {
      const request = JSON.parse(raw);
      if (!sendSnapshot || request.channel !== "level2" || request.product_ids[0] !== "BTC-USD") return;
      feed = socket;
      book(feed, 0, [
        ["offer", 10001, 1],
        ["offer", 10004, 3],
        ["bid", 9990, 2],
        ["bid", 9975, 3],
      ]);
    });
  });
  await page.route("**/*", (route) => {
    const url = new URL(route.request().url());
    if (url.origin !== origin || route.request().method() !== "GET") {
      errors.push("Unexpected request " + url.href);
      return route.abort();
    }
    if (url.pathname === "/api/quotes") {
      const quotes = [{ venue: "coinbase", asset: "BTC", price: 10000 }];
      return route.fulfill({ json: { quotes, asOf: now } });
    }
    if (url.pathname === "/api/history") {
      const { venue, asset, minutes } = Object.fromEntries(url.searchParams);
      const step = Number(minutes) * 60000;
      const bars = [2, 1].map((i) => ({
        time: now - (now % step) - i * step,
        open: 10000,
        high: 10000,
        low: 10000,
        close: 10000,
        volume: 1,
      }));
      return route.fulfill({ json: { venue, asset, minutes: Number(minutes), bars, asOf: now } });
    }
    if (url.pathname.startsWith("/api/")) return route.abort();
    return route.continue();
  });

  await page.clock.setFixedTime(new Date(now));
  await page.goto(origin + "/?asset=BTC&venue=coinbase&view=impact&size=3");
  const panel = page.locator("#impact");
  const size = page.locator("#impactSize");
  const freeze = page.locator("#impactFreeze");
  const save = page.locator("#impactCSV");
  const time = page.locator("#impactTime");
  async function csv(button = save) {
    const [file] = await Promise.all([page.waitForEvent("download"), button.click()]);
    return readFile(await file.path());
  }
  async function summary(side, status, fields) {
    const card = page.locator("#impact" + side + '[data-status="' + status + '"]');
    await card.waitFor();
    for (const [key, expected] of Object.entries(fields)) {
      const label = await card.locator('[data-field="' + key + '"]').innerText();
      const value = label.replaceAll(",", "").match(/[-+]?\d+(?:\.\d+)?/);
      assert.equal(Number(value?.[0]), expected, side + " " + key + " displayed " + label);
    }
  }

  await panel.waitFor();
  assert.equal(await size.inputValue(), "3");
  await summary("Buy", "full", { vwap: 10003, filled: 3, bps: 2 });
  await summary("Sell", "full", { vwap: 9985, filled: 3, bps: 5.01 });
  assert.match(await time.innerText(), /12:01:00/);

  // Ten seconds without an update: the levels stay, but no longer as "Live".
  const state = page.locator("#impactState");
  const title = page.locator("#book h2");
  assert.equal(await state.innerText(), "Live");
  assert.equal(await title.innerText(), "Order book");
  await page.clock.setFixedTime(new Date(now + 10_000));
  await state.filter({ hasText: "Stale" }).waitFor();
  assert.equal(await title.innerText(), "Stale book");
  assert.equal(await state.getAttribute("data-state"), "waiting");
  await page.clock.setFixedTime(new Date(now));
  await state.filter({ hasText: "Live" }).waitFor();
  assert.equal(await title.innerText(), "Order book");

  const sheet = page.locator("#sheet");
  await page.locator("#impactInspect").click();
  await sheet.waitFor();
  async function checkLevels(side, expected) {
    await sheet.locator('[data-fill-side="' + side + '"]').click();
    const levels = sheet.locator("#impactLevels tbody tr");
    await levels.first().waitFor();
    const actual = await levels.evaluateAll((rows) =>
      rows.map((row) =>
        ["price", "taken", "cumulative", "subtotal"].map((key) => {
          const label = row.querySelector('[data-cell="' + key + '"]').innerText;
          return Number(label.replaceAll(",", "").match(/[-+]?\d+(?:\.\d+)?/)?.[0]);
        }),
      ),
    );
    assert.deepEqual(actual, expected, side + " fill breakdown");
  }
  await checkLevels("buy", [
    [10001, 1, 1, 10001],
    [10004, 2, 3, 20008],
  ]);
  await checkLevels("sell", [
    [9990, 2, 2, 19980],
    [9975, 1, 3, 9975],
  ]);
  const inspected = await csv(sheet.locator("#snapshotCSV"));
  await page.keyboard.press("Escape");
  await sheet.waitFor({ state: "hidden" });

  const plot = page.locator("#impactPlot");
  await plot.press("End");
  assert.equal(await size.inputValue(), "5");
  await summary("Buy", "partial", { filled: 4 });
  await summary("Sell", "full", { filled: 5 });
  await plot.press("ArrowLeft");
  assert.equal(await size.inputValue(), "4.95");
  assert.equal(new URL(await page.evaluate(() => location.href)).searchParams.get("size"), "4.95");
  await size.fill("4.5");
  await summary("Buy", "partial", { filled: 4 });
  await summary("Sell", "full", { filled: 4.5 });
  for (const value of ["0", "0.000000001", "1e3", "999999999.99999999", "-3", "1 BTC"]) {
    await size.fill(value);
    await page.locator("#impactMessage").filter({ hasText: /\S/ }).waitFor();
    assert(await save.isDisabled());
    assert(await page.locator("#impactInspect").isDisabled());
    assert.equal(new URL(await page.evaluate(() => location.href)).searchParams.has("size"), false);
  }
  await size.fill(".00000001");
  assert.equal(new URL(await page.evaluate(() => location.href)).searchParams.get("size"), "0.00000001");
  await summary("Buy", "full", { filled: 1e-8, bps: 0 });
  await size.fill("3");
  await summary("Buy", "full", { vwap: 10003 });
  await freeze.click();
  assert.equal(await freeze.getAttribute("aria-pressed"), "true");
  const held = await csv();
  assert.deepEqual(inspected, held, "Inspection and main panel must export identical bytes");
  const [header, ...rows] = held.toString("utf8").trim().split(/\r?\n/);
  const columns = header.split(",");
  const fills = rows.map((row) => {
    const values = row.split(",");
    assert.deepEqual(values.slice(0, 4), ["simulated", "coinbase", "BTC-USD", new Date(now).toISOString()]);
    return ["side", "price_usd", "taken_base"].map((field) => values[columns.indexOf(field)]);
  });
  assert.deepEqual(fills, [
    ["buy", "10001", "1"],
    ["buy", "10004", "2"],
    ["sell", "9990", "2"],
    ["sell", "9975", "1"],
  ]);

  const firstAsk = page.locator(".book-asks .book-level").first();
  await firstAsk.filter({ hasText: "10,001" }).waitFor();
  await page.clock.setFixedTime(new Date(now + 2000));
  book(feed, 1, [["offer", 10001, 0]]);
  await firstAsk.filter({ hasText: "10,004" }).waitFor();
  await summary("Buy", "full", { vwap: 10003 });
  assert.match(await time.innerText(), /12:01:00/);
  assert.deepEqual(await csv(), held);
  await freeze.click();
  await time.filter({ hasText: "12:01:02" }).waitFor();
  await summary("Buy", "full", { vwap: 10004, bps: 0 });
  assert.equal(await freeze.getAttribute("aria-pressed"), "false");

  for (const [width, height] of [[1440, 840], [390, 840], [545, 360], [412, 568], [320, 568]]) {
    await page.setViewportSize({ width, height });
    await panel.waitFor();
    assert(
      await panel.evaluate((el) => el.scrollWidth <= el.clientWidth && el.scrollHeight <= el.clientHeight),
      "Impact panel overflows at " + width,
    );
    await page.locator("#impactInspect").click();
    await sheet.waitFor();
    assert(await sheet.evaluate((el) => el.scrollWidth <= el.clientWidth), "Inspector overflow at " + width);
    await page.keyboard.press("Escape");
    await sheet.waitFor({ state: "hidden" });
    assert(
      await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth),
      "Overflow at " + width,
    );
  }
  await page.locator('[data-view="price"]').click();
  await panel.waitFor({ state: "hidden" });
  await page.locator('[data-view="impact"]').click();
  await panel.waitFor();
  await page.setViewportSize({ width: 1440, height: 920 });

  async function emptyBook() {
    await page
      .locator("#impactMessage")
      .filter({ hasText: /waiting for the order book/i })
      .waitFor();
    assert.equal(await freeze.getAttribute("aria-pressed"), "false");
    assert(await freeze.isDisabled());
    assert(await save.isDisabled());
    assert.equal(await time.getAttribute("datetime"), null);
    for (const side of ["Buy", "Sell"]) {
      await summary(side, "waiting", {});
      assert.equal(await page.locator("#impact" + side + ' [data-field="vwap"]').innerText(), "—");
    }
  }

  // Ignore retries until the next navigation so resume cannot race a fresh snapshot.
  await freeze.click();
  const beforeDrop = await csv();
  sendSnapshot = false;
  await feed.close();
  await page.locator(".book-empty").waitFor();
  assert.equal(await freeze.getAttribute("aria-pressed"), "true");
  await summary("Buy", "full", { vwap: 10004 });
  assert.deepEqual(await csv(), beforeDrop);
  await freeze.click();
  await emptyBook();

  await page.locator('#impactPresets [value="0.1"]').click();
  const link = new URL(await page.evaluate(() => location.href));
  assert.equal(link.searchParams.get("view"), "impact");
  assert.equal(link.searchParams.get("size"), "0.1");
  sendSnapshot = true;
  await page.reload();
  await summary("Buy", "full", { filled: 0.1, vwap: 10001 });
  assert.equal(await size.inputValue(), "0.1");
  await freeze.click();
  assert.equal(await freeze.getAttribute("aria-pressed"), "true");
  await page.locator('.watch-button[data-asset="ETH"]').click();
  await emptyBook();
  assert.equal(await page.locator("#impactUnit").innerText(), "ETH");
  assert.equal(await size.inputValue(), "10");
  assert.equal(new URL(await page.evaluate(() => location.href)).searchParams.get("size"), "10");
  assert.deepEqual(errors, []);
  console.log("Impact estimates, responsive tabs, held CSV, disconnect, deep link and asset reset passed");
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
