// node tests/browser/terminal-router-catalog.cjs http://127.0.0.1:PORT
"use strict";
const assert = require("node:assert/strict");
const { readFile } = require("node:fs/promises");
const { crc32 } = require("node:zlib");
const { run } = require("./terminal-router.cjs");

const now = Date.parse("2026-05-20T12:01:00Z");
const venues = ["coinbase", "kraken", "bitstamp", "bitfinex"];

// Coinbase can fill half at the best price. Kraken is two ticks worse on
// either side and can fill the whole order. Work in ticks until serialization.
function market(asset, index) {
  const doge = asset === "DOGE";
  const scale = doge ? 1e7 : 100;
  const bid = doge ? 459178 : asset === "BTC" ? 10000001 : 10001 + index * 100;
  const size = doge ? 1e9 : 2;
  const price = (side, offset) => (side === "buy" ? bid + 1 + offset : bid - offset) / scale;
  return { asset, size, price, savings: size / scale, subscriptions: [] };
}

function respond(socket, request, { asset, size, price, subscriptions }) {
  const send = (frame) => socket.send(JSON.stringify(frame));
  const ask = (offset) => price("buy", offset);
  const bid = (offset) => price("sell", offset);
  if (request.channel === "level2") {
    subscriptions.push(["coinbase", ...request.product_ids]);
    const updates = [
      { side: "bid", price_level: String(bid(0)), new_quantity: String(size / 2) },
      { side: "offer", price_level: String(ask(0)), new_quantity: String(size / 2) },
    ];
    const events = [{ type: "snapshot", product_id: asset + "-USD", updates }];
    send({ channel: "l2_data", sequence_num: 0, events });
  } else if (request.params?.channel === "book") {
    subscriptions.push(["kraken", ...request.params.symbol]);
    const asks = [{ price: ask(2), qty: size }];
    const bids = [{ price: bid(2), qty: size }];
    const digits = (n) => String(n).replace(".", "").replace(/^0+/, "");
    const checksum = crc32([ask(2), size, bid(2), size].map(digits).join(""));
    send({ channel: "book", type: "snapshot", data: [{ symbol: asset + "/USD", asks, bids, checksum }] });
  } else if (request.data?.channel?.startsWith("order_book_")) {
    const channel = request.data.channel;
    subscriptions.push(["bitstamp", channel]);
    const asks = [[String(ask(4)), String(size)]];
    const bids = [[String(bid(4)), String(size)]];
    send({ event: "data", channel, data: { microtimestamp: String(now * 1000), asks, bids } });
  } else if (request.channel === "book") {
    subscriptions.push(["bitfinex", request.symbol]);
    send({ event: "subscribed", channel: "book", symbol: request.symbol, chanId: 7 });
    send([7, [[bid(6), 1, size], [ask(6), 1, -size]], 1]);
  }
}

async function checkCSV(page, asset, side, size, prices) {
  const [file] = await Promise.all([page.waitForEvent("download"), page.locator("#routeCSV").click()]);
  const [header, ...lines] = (await readFile(await file.path(), "utf8")).trim().split(/\r?\n/);
  const keys = header.split(",");
  const rows = lines.map((line) => {
    const fields = line.split(",");
    return Object.fromEntries(keys.map((key, i) => [key, fields[i]]));
  });
  assert.equal(rows[0].row_type, "route");
  for (const row of rows) {
    assert.equal(row.product_id, asset + "-USD");
    assert.equal(row.side, side);
    assert.equal(row.requested_base, size);
  }
  const fills = rows.filter((row) => row.row_type === "fill");
  assert.deepEqual(fills.map((r) => r.price_usd), prices.map(String));
  assert.deepEqual(fills.map((r) => r.exchange), venues.slice(0, prices.length));
  assert.equal(fills.reduce((sum, row) => sum + Number(row.taken_base), 0), Number(size));
}

async function exercise(page, origin) {
  const { symbols } = await import("../../web/catalog.mjs");
  assert.equal(symbols.length, 12);
  const errors = [];
  const find = (selector) => page.locator(selector);
  let current;
  page.setDefaultTimeout(7000);
  page.on("pageerror", (error) => errors.push(error.message));
  await page.routeWebSocket(/.*/, (socket) => {
    const fixture = current;
    socket.onMessage((raw) => respond(socket, JSON.parse(raw), fixture));
  });
  await page.route("**/*", (route) => {
    const url = new URL(route.request().url());
    if (url.origin !== origin || route.request().method() !== "GET") {
      errors.push("Unexpected request " + url.href);
      return route.abort();
    }
    if (url.pathname === "/api/quotes") {
      const quotes = venues.map((venue) => ({ venue, asset: current.asset, price: current.price("buy", 0) }));
      return route.fulfill({ json: { quotes, asOf: now } });
    }
    if (url.pathname === "/api/history") {
      const { asset, venue, minutes } = Object.fromEntries(url.searchParams);
      return route.fulfill({ json: { asset, venue, minutes: Number(minutes), bars: [], asOf: now } });
    }
    if (url.pathname.startsWith("/api/")) return route.abort();
    return route.continue();
  });
  await page.clock.setFixedTime(new Date(now));
  for (const [index, asset] of symbols.entries()) {
    current = market(asset, index);
    const { size, price, savings, subscriptions } = current;
    await page.goto(origin + "/?view=router&asset=" + asset + "&size=" + size + "&fees=0,0,0,0");
    await find("#routeState").filter({ hasText: "4/4" }).waitFor();
    for (const side of ["buy", "sell"]) {
      await find(`[data-route-side="${side}"]`).click();
      for (const policy of ["aware", "price"]) {
        await find(`[data-policy="${policy}"]`).click();
        const label = [asset, side, policy].join(" ");
        const params = new URL(page.url()).searchParams;
        assert.equal(params.get("policy"), policy, label);
        assert.equal(params.get("side"), side, label);
        assert.equal(params.get("asset"), asset, label);
        const report = new URL(await find("#routeBenchmark").getAttribute("href"), origin);
        assert.equal(report.pathname, "/policy.html");
        assert.equal(report.searchParams.get("asset"), asset);
        assert.equal(report.searchParams.get("side"), side);
        assert.equal(report.searchParams.get("fallback"), "fees");
        assert.match(await find("#routeReason").innerText(), policy === "aware" ? /history/i : /quoted split/i);
        assert.match(await find("#routeBaseline").innerText(), /Kraken/);
        assert.equal(await find("#routeFilled").innerText(), size.toLocaleString("en-US") + " " + asset + " filled");
        const dollars = async (id) => Number((await find(id).innerText()).replace(/[$,]/g, ""));
        assert.equal(await dollars("#routeAverage"), price(side, 1), label);
        assert.equal(await dollars("#routeSavings"), savings, label);
        const rows = await find("#routeRows [data-route-venue]").evaluateAll((rows) =>
          Object.fromEntries(rows.map((row) => {
            const allocation = row.querySelector('[data-field="allocation"]');
            const vwap = row.querySelector('[data-field="vwap"]').textContent;
            return [row.dataset.routeVenue, [Number(vwap.replace(/[$,]/g, "")), allocation.style.getPropertyValue("--share")]];
          })),
        );
        for (const [i, venue] of venues.entries())
          assert.deepEqual(rows[venue], [price(side, 2 * i), i < 2 ? "50%" : "0%"], label + " " + venue);
      }
      if (asset === "DOGE") await checkCSV(page, asset, side, String(size), [price(side, 0), price(side, 2)]);
    }
    if (asset === "BTC") {
      await find("#routeSize").fill("0.00000001");
      await checkCSV(page, asset, "sell", "0.00000001", [price("sell", 0)]);
    }
    assert.deepEqual(subscriptions.sort(), [
      ["coinbase", asset + "-USD"],
      ["kraken", asset + "/USD"],
      ["bitstamp", "order_book_" + asset.toLowerCase() + "usd"],
      ["bitfinex", "t" + asset + (["DOGE", "LINK", "AVAX"].includes(asset) ? ":" : "") + "USD"],
    ].sort(), asset + " must subscribe once per venue");
    assert.deepEqual(errors, []);
  }
  console.log("All 12 router markets, both sides and policies, depth symbols, allocations and CSV extremes passed.");
}

run(exercise).catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
