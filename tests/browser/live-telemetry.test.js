"use strict";
const test = require("node:test");
const assert = require("node:assert/strict");
const telemetry = import("../../web/telemetry.mjs");

test("rate meter shows the first print immediately, warms up, then ages idle buckets out", async () => {
  const { TradeMeter } = await telemetry;
  const meter = new TradeMeter(100);
  meter.add(100);
  assert.deepEqual(meter.read(200), { total: 1, rate: null });
  meter.add(1050);
  assert.deepEqual(meter.read(1100), { total: 2, rate: 2 });
  assert.deepEqual(meter.read(5000), { total: 2, rate: 1 / 4.75 });
  assert.deepEqual(meter.read(7000), { total: 2, rate: 0 });
  for (let i = 0; i < 100; i++) meter.add(20100);
  assert.deepEqual(meter.read(20200), { total: 102, rate: 100 / 4.95 });
});

test("feed health keeps scoped counts and signed nearest-rank lag over the last 256 trades", async () => {
  const { feedSnapshot } = await telemetry;
  const { LiveStore } = await import("../../web/live-store.mjs");
  const book = new LiveStore();
  const stats = () => feedSnapshot(book, "kraken", ["BTC", "ETH"]);
  assert.equal(stats().p95, null);
  const trade = {
    venue: "kraken",
    asset: "BTC",
    id: "1",
    time: 100000,
    received: 99900,
    price: 20,
    size: 1,
    side: "BUY",
  };
  book.add(trade);
  book.add(trade);
  book.add({ ...trade, price: 4 });
  book.add({ ...trade, size: -1 });
  book.add({ ...trade, venue: "coinbase", received: 600000 });
  assert.deepEqual(stats(), { new: 1, duplicate: 1, conflict: 1, invalid: 1, p95: -100 });
  for (let i = 0; i < 300; i++) book.add({ ...trade, asset: "ETH", id: String(i), received: 100000 + i });
  assert.deepEqual(stats(), { new: 301, duplicate: 1, conflict: 1, invalid: 1, p95: 287 });
});
