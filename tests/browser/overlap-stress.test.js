"use strict";
const test = require("node:test");
const assert = require("node:assert/strict");

// This reference deliberately keeps the full input, unlike the bounded live store.
function reference(trades, base, cutoff, width) {
  const expected = { ...base };
  let last;
  for (const trade of trades) {
    if (trade.time <= cutoff || trade.time >= base.time + width) continue;
    expected.high = Math.max(expected.high, trade.price);
    expected.low = Math.min(expected.low, trade.price);
    if (!last || trade.time > last.time || (trade.time === last.time && trade.id > last.id)) {
      expected.close = trade.price;
      last = trade;
    }
    expected.volume += trade.size;
  }
  return expected;
}

test("seeded overlap stress checks every unflagged bar against the full input", async (t) => {
  const { LiveStore } = await import("../../web/live-store.mjs");
  const { symbols } = await import("../../web/catalog.mjs");
  const store = new LiveStore();
  const venues = ["coinbase", "kraken", "bitstamp", "bitfinex"];
  const markets = venues.flatMap((venue) => symbols.map((asset) => ({ venue, asset, trades: [] })));
  const epoch = Date.UTC(2026, 11, 17);
  let seed = 42;
  function random() {
    seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0;
    return seed / 2 ** 32;
  }

  let checks = 0,
    partial = 0;
  for (let i = 1; i <= 200000; i++) {
    // Concentrate a quarter of arrivals in one market to overrun both windows.
    const market = i % 4 === 0 ? markets[0] : markets[Math.floor(random() * markets.length)];
    const trade = {
      venue: market.venue,
      asset: market.asset,
      time: epoch + Math.floor(random() * 120000),
      received: epoch + 120000 + i,
      id: String(i),
      size: Math.ceil(random() * 10) / 8,
      price: 10 + Math.ceil(random() * 200),
      side: "BUY",
    };
    assert.equal(store.add(trade), "new");
    market.trades.push(trade);
    if (i % 100 === 0) {
      assert.equal(store.add(trade), "duplicate");
      assert.equal(store.add({ ...trade, size: 128 }), "conflict");
    }
    if (i % 10000) continue;

    for (const { venue, asset, trades } of markets) {
      let asOf;
      for (const minutes of [1, 5, 15, 60, 1440]) {
        // Replay the same hourly cutoff through the additional day level.
        // Keep every arrival and intraday comparison in the original fixture.
        if (minutes !== 1440) asOf = epoch + Math.floor(random() * 110000);
        const width = minutes * 60000;
        const time = asOf - (asOf % width);
        const base = { time, open: 21, high: 22, low: 20, close: 21, volume: 15 };
        const expected = reference(trades, base, asOf, width);
        const bar = store
          .bars(venue, asset, minutes, { asOf, bars: [base] })
          .find((row) => row.time === time);
        if (bar.partial) {
          partial++;
          assert.equal(bar.close, expected.close);
          assert(
            bar.volume < expected.volume,
            "In this fixture every flagged window should have missing volume",
          );
          assert(bar.high <= expected.high && bar.low >= expected.low);
        } else {
          assert.deepEqual(bar, expected, venue + " " + asset + " at " + asOf + " (" + minutes + "m)");
        }
        checks++;
      }
    }
  }
  for (const { venue, asset, trades } of markets) {
    assert.equal(store.recent(venue, asset, Infinity).length, Math.min(trades.length, 4096));
  }
  assert.equal(checks, 4800);
  t.diagnostic(checks + " comparisons across 48 markets, " + partial + " marked partial");
});
