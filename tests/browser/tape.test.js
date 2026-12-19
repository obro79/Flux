"use strict";
const test = require("node:test");
const assert = require("node:assert/strict");
const tape = require("../../services/replay/tape.js");
const header = "exchange,product_id,trade_id,time,price,size,side,received_at\n";

test("one arrival clock across markets, inclusive deadline, no input mutation", () => {
  const markets = tape.read(
    header +
      "x,A,a,2026-01-01T00:00:05Z,1,1,SELL,2026-01-01T00:01:05Z\n" +
      "x,B,b,2026-01-01T00:01:10.000001Z,4,1,BUY,\n" +
      "x,A,c,2026-01-01T00:00:20Z,3,1,BUY,\n",
  );
  assert.equal(markets[0].events[0].status, "late");
  markets[0].events[0].indicators = { sma: 2 };
  const before = structuredClone(markets);
  const [market] = tape.replay(markets, 10);
  assert.deepEqual(markets, before);
  assert.deepEqual(market.events[0].indicators, { sma: 2 });
  assert.equal(market.events[0].status, "accepted");
  assert.equal(market.events[1].status, "late");
  assert.match(market.events[1].detail, /00:01:10\.000001\+00:00$/);
  assert.equal(tape.replay(markets, 11)[0].events[1].candle.vwap, 2);
});

test("snapshots, lexical ties and microseconds", () => {
  const [market] = tape.read(
    header +
      "x,A,2,2026-01-01T00:00:05.123001Z,1,1,SELL,\n" +
      "x,A,10,2026-01-01T00:00:05.123001Z,4,2,SELL,\n" +
      "x,A,9,2026-01-01T00:00:05.123Z,9,1,SELL,\n" +
      "x,A,9,2026-01-01T00:00:05.123Z,99,1,SELL,\n",
  );
  const [a, b, c, d] = market.events;
  assert.equal(a.candle.trades, 1);
  assert.equal(b.candle.open, 4);
  assert.equal(b.candle.vwap, 3);
  assert.equal(c.candle.open, 9);
  assert.equal(c.candle.close, 1);
  assert.equal(d.status, "duplicate");
  assert.equal(d.candle, null);
});

test("overflow, grace and row limit", () => {
  assert.throws(
    () =>
      tape.read(
        header + "x,A,1,2026-01-01T00:00:05Z,1e308,1,SELL,\n" + "x,A,2,2026-01-01T00:00:05Z,1e308,1,SELL,\n",
      ),
    /overflow/,
  );
  for (const grace of [-1, 86401, NaN]) assert.throws(() => tape.read(header, grace), /grace/);
  const text = header + "x,A,1,2026-01-01T00:00:05Z,1,1,SELL,\n".repeat(50000);
  const [market] = tape.read(text);
  assert.equal(market.events.length, 50000);
  assert.equal(market.events[49999].status, "duplicate");
  assert.throws(() => tape.read(text + "\n"), /50,000/);
});
