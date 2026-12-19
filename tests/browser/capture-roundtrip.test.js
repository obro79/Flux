"use strict";

const assert = require("node:assert/strict");
const test = require("node:test");
const csv = require("../../services/replay/csv.js");
const tape = require("../../services/replay/tape.js");
const series = require("../../services/replay/series.js");
const compare = require("../../services/replay/compare.js");

test("live arrivals retain order and full precision through Replay and Compare CSV", async () => {
  const [{ symbols, venues }, { LiveStore }, { tradesCSV }] = await Promise.all([
    import("../../web/catalog.mjs"),
    import("../../web/live-store.mjs"),
    import("../../web/capture.mjs"),
  ]);
  assert.equal(symbols.length, 12);
  const store = new LiveStore();
  const arrivals = [];
  const minute = Date.parse("2026-12-18T04:36:00Z");

  // Interleave the markets. The second arrival sets the open, not the close.
  for (const delayed of [false, true]) {
    for (const venue of Object.keys(venues)) {
      for (const asset of symbols) {
        const trade = {
          venue,
          asset,
          id: delayed ? "002" : "001",
          time: minute + (delayed ? 101 : 907),
          received: minute + 1000 + arrivals.length,
          side: delayed ? "BUY" : "SELL",
          price: delayed ? 0.0812345678901234 : 0.0812345678901235,
          size: delayed ? 1.23456789123e-13 : 2.34567891234e-13,
        };
        assert.equal(store.add(trade), "new");
        assert.equal(store.add(trade), "duplicate");
        arrivals.push(trade);
      }
    }
  }

  const markets = tape.read(tradesCSV(store.recent(null, null, arrivals.length)));
  assert.equal(markets.length, 48);
  const columns = [
    "exchange",
    "product_id",
    "timestamp",
    "open",
    "high",
    "low",
    "close",
    "volume",
    "trades",
    "vwap",
  ];
  const rows = [columns];
  for (const { exchange, product, events } of markets) {
    const asset = product.split("-")[0];
    const expected = arrivals.filter((trade) => trade.venue === exchange && trade.asset === asset);
    assert.equal(events.length, 2);
    events.forEach((event, i) => {
      const trade = expected[i];
      assert.equal(event.status, "accepted");
      assert.equal(event.row, arrivals.indexOf(trade) + 2);
      assert.equal(event.id, trade.id);
      assert.equal(event.time, new Date(trade.time).toISOString());
      assert.equal(event.arrival, new Date(trade.received).toISOString());
      assert.equal(event.price, trade.price);
      assert.equal(event.size, trade.size);
      assert.equal(event.side, trade.side);
    });

    const minutes = series.build(events, 1).all;
    assert.equal(minutes.length, 1);
    const candle = minutes[0];
    assert.equal(candle.open, expected[1].price);
    assert.equal(candle.close, expected[0].price);
    assert.equal(candle.volume, expected[0].size + expected[1].size);
    assert.equal(candle.trades, 2);
    rows.push([exchange, product, ...columns.slice(2).map((field) => candle[field])]);
  }

  const actual = compare.candles(markets);
  const reference = compare.read(csv.encode(rows));
  const results = compare.compare(actual, reference, 0);
  assert.equal(results.length, 48);
  for (const row of results) {
    assert.equal(row.status, "match");
    // Compare's tolerance floor exceeds these sizes and price changes.
    assert.deepEqual(row.actual, row.reference);
  }
});
