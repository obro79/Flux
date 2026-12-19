"use strict";
const test = require("node:test");
const assert = require("node:assert/strict");

const start = Date.UTC(2026, 0, 2, 12);
const market = ["coinbase", "SOL"];

function session(Store) {
  const store = new Store();
  const trades = [];
  let received = start;
  function add(ms, price, size = 0.125) {
    const time = start + ms;
    received = Math.max(time + 15, received + 1);
    const trade = {
      venue: market[0],
      asset: market[1],
      side: "BUY",
      id: String(trades.length + 1),
      received,
      time,
      price,
      size,
    };
    assert.equal(store.add(trade), "new");
    trades.push(trade);
  }

  // Rebuild from the complete input in event-time order, independent of tape retention.
  function check(minutes, cutoff, base) {
    const asOf = start + cutoff;
    const suffix = trades
      .filter((t) => t.time > asOf && t.time < start + minutes * 60_000)
      .sort((a, b) => a.time - b.time);
    const expected = {
      time: start,
      open: base.open,
      high: Math.max(base.high, ...suffix.map((t) => t.price)),
      low: Math.min(base.low, ...suffix.map((t) => t.price)),
      close: suffix.at(-1)?.price ?? base.close,
      volume: base.volume + suffix.reduce((sum, t) => sum + t.size, 0),
    };
    const bars = store.bars(...market, minutes, { asOf, bars: [{ time: start, ...base }] });
    assert.deepEqual(
      bars.find((bar) => bar.time === start),
      expected,
    );
  }
  return { add, check };
}

const first = { open: 100, high: 101, low: 99, close: 101, volume: 12 };

test("first chart read includes early extremes after the 4,096-trade tape wraps", async () => {
  const { LiveStore } = await import("../../web/live-store.mjs");
  const { add, check } = session(LiveStore);
  add(10_000, 101, 2);
  add(10_120, 104, 3);
  add(10_050, 97, 4);
  for (let i = 0; i < 5000; i++) add(11_000 + i * 8, 100 + (i % 3));
  add(10_000, 101, 1); // Exactly at the cutoff, even though received last.
  add(15_001, 99); // Contributes volume without changing the close.
  check(1, 10_000, first);
});

test("advancing the REST cutoff after an interval switch retains only uncovered trades", async () => {
  const { LiveStore } = await import("../../web/live-store.mjs");
  const { add, check } = session(LiveStore);
  add(10_000, 101, 2);
  check(5, 10_000, first);
  add(20_000, 102, 1);
  add(20_001, 103, 2);
  add(20_002, 98, 1);
  for (let i = 0; i < 5000; i++) add(21_000 + i * 8, 100 + (i % 3));
  check(5, 10_000, first);
  check(1, 59_000, { open: 100, high: 103, low: 98, close: 101, volume: 609.875 });
  const refreshed = { open: 100, high: 102, low: 99, close: 102, volume: 13 };
  check(5, 20_000, refreshed);
  add(20_003, 97, 3);
  check(5, 20_000, refreshed);
});

test("the market tape outlives the shared FIFO and the cached suffix survives a safe cutoff advance", async () => {
  const { LiveStore } = await import("../../web/live-store.mjs");
  const s = new LiveStore();
  const print = (asset, id, time) =>
    s.add({
      venue: "coinbase",
      asset,
      id: String(id),
      time,
      received: time,
      side: "BUY",
      price: 15,
      size: 1,
    });
  const history = (asOf) => ({ asOf, bars: [{ ...first, time: 0 }] });
  print("SOL", "old", 100);
  print("XLM", "old", 100);
  print("XLM", "link", 1100);
  for (let i = 0; i < 4200; i++) print("SOL", i, 1000);
  s.bars(...market, 1, history(100));
  for (let i = 0; i < 65536; i++) print("ETH", i, 2000);
  const quiet = s.bars("coinbase", "XLM", 1, history(500))[0];
  assert.equal(quiet.volume, first.volume + 1);
  assert(!quiet.partial);
  const active = s.bars(...market, 1, history(500))[0];
  assert.equal(active.volume, first.volume + 4200);
  assert(!active.partial);
  print("SOL", "delayed", 400);
  assert.deepEqual(s.bars(...market, 1, history(500))[0], active);
});

test("a genuinely lost split minute is marked partial, with the last price preserved", async () => {
  const { LiveStore } = await import("../../web/live-store.mjs");
  const s = new LiveStore();
  const add = (id, time, price) =>
    s.add({
      venue: market[0],
      asset: market[1],
      time,
      received: 59000,
      id: String(id),
      side: "SELL",
      size: 1,
      price,
    });
  add("covered", 100, 100);
  add("gone", 300, 100);
  add("close", 59000, 144);
  for (let i = 0; i < 65536; i++) add(i, 2000, 99);
  const base = { ...first, time: 0 };
  const [bar] = s.bars(...market, 1, { asOf: 100, bars: [base] });
  assert.equal(bar.partial, true);
  assert.equal(bar.close, 144);
  assert.equal(bar.high, 144);
  assert.equal(bar.volume, first.volume + 65536 + 1);
  // A later snapshot covers the discarded prefix. No partial marker persists.
  const fresh = { ...base, high: 144, close: 144, volume: 65539 };
  assert.deepEqual(s.bars(...market, 1, { asOf: 59000, bars: [fresh] }), [fresh]);
});

test("full minutes after the cutoff remain exact when both windows wrap", async () => {
  const { LiveStore } = await import("../../web/live-store.mjs");
  const { add, check } = session(LiveStore);
  add(1000, 100);
  add(60_000, 160, 2);
  add(60_001, 80, 3);
  for (let i = 0; i < 65536; i++) add(121_000 + (i % 3000), 99);
  check(5, 10_000, first);
  check(15, 10_000, first);
});

test("an old hourly candle can still be merged after one-minute aggregates are pruned", async () => {
  const { LiveStore } = await import("../../web/live-store.mjs");
  const { add, check } = session(LiveStore);
  add(1000, 100);
  add(2000, 900, 2);
  for (let minute = 1; minute <= 600; minute++) add(minute * 60000, 101 + minute);
  check(60, 1000, first);
});
