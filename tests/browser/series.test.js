"use strict";
const test = require("node:test");
const assert = require("node:assert/strict");
const { build } = require("../../services/replay/series.js");

function trade(minute, price, size = 1, patch = {}) {
  const timestamp = new Date(Date.UTC(2026, 0, 1, 0, minute)).toISOString();
  return {
    status: "accepted",
    time: timestamp,
    price,
    size,
    candle: {
      timestamp,
      open: price,
      high: price,
      low: price,
      close: price,
      volume: size,
      trades: 1,
      vwap: price,
      ...patch,
    },
  };
}

test("warmup, partial buckets, duplicates and backward seeks never expose future prices", () => {
  const events = [
    { status: "invalid", candle: null },
    trade(9, 30),
    trade(6, 20, 2),
    { status: "duplicate", candle: null },
    trade(6, 10, 1, { high: 20, close: 20, volume: 3, trades: 2, vwap: 50 / 3 }),
    trade(10, 100),
    trade(2, 5),
    { status: "late", candle: null },
  ];
  const before = structuredClone(events);
  const series = build(events, 5);
  assert.deepEqual(series.at(0), []);
  assert.equal(series.openAt(0), undefined);
  assert.deepEqual(series.at(7), series.all);
  assert.deepEqual(series.all[1], {
    timestamp: "2026-01-01T00:05:00.000Z",
    open: 10,
    high: 30,
    low: 10,
    close: 30,
    volume: 4,
    trades: 3,
    vwap: 20,
    i: 4,
  });
  assert.deepEqual(series.at(6, 2), series.all.slice(-2));
  assert.deepEqual(series.at(3), series.at(2));
  assert.equal(series.at(3)[0].volume, 3);
  assert.deepEqual(
    events.map((_, i) => series.openAt(i)),
    [undefined, 30, 20, 20, 10, 10, 5, 5],
  );
  assert.deepEqual(events, before);
});

test("lexical ties use the existing minute snapshot, including edits to the latest minute", () => {
  const events = [
    trade(1, 10),
    { ...trade(2, 25), id: "2" },
    { ...trade(2, 30, 1, { close: 25, low: 25, trades: 2, volume: 2, vwap: 27.5 }), id: "10" },
  ];
  assert.deepEqual(build(events, 1).all[1], { ...events[2].candle, i: 2 });
  for (const interval of [5, 15, 60]) {
    const [bar] = build(events, interval).all;
    assert.equal(bar.open, 10);
    assert.equal(bar.close, 25);
    assert.equal(bar.high, 30);
    assert.equal(bar.vwap, 65 / 3);
  }
});

test("UTC boundaries, gaps, empty input and invalid intervals", () => {
  const events = [trade(-1, 12), trade(0, 13), trade(14, 14), trade(15, 15), trade(120, 16)];
  assert.deepEqual(
    build(events, 15).all.map((c) => c.trades),
    [1, 2, 1, 1],
  );
  assert.deepEqual(
    build(events, 60).all.map((c) => c.trades),
    [1, 3, 1],
  );
  assert.equal(build(events, 60).all[0].timestamp, "2025-12-31T23:00:00.000Z");
  assert.deepEqual(build([], 1).at(0), []);
  assert.throws(() => build(events, 2), RangeError);
});

test("50,000 buckets, seeks select by UTC time rather than last update index", () => {
  const events = Array.from({ length: 50000 }, (_, i) => trade(49999 - i, i + 1));
  const series = build(events, 1);
  assert.equal(series.all.length, 50000);
  assert.equal(series.at(49999).length, 120);
  assert.deepEqual(
    series.at(49999, 3).map((c) => c.i),
    [2, 1, 0],
  );
  assert.deepEqual(
    series.at(1).map((c) => c.i),
    [1, 0],
  );
  assert.deepEqual(series.at(-1), []);
  assert.deepEqual(series.at(1, 0), []);
  assert.equal(series.openAt(1), 2);
});
