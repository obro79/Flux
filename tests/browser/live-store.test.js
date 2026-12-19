"use strict";
const test = require("node:test");
const assert = require("node:assert/strict");

let LiveStore;
test.before(async () => {
  ({ LiveStore } = await import("../../web/live-store.mjs"));
});

const market = ["coinbase", "BTC"];
const tick = (overrides = {}) => ({
  venue: "coinbase",
  asset: "BTC",
  time: 1000,
  received: 1010,
  id: "x",
  price: 10,
  size: 1,
  side: "BUY",
  ...overrides,
});
const bar = (time, price, volume = 1) => ({
  time,
  open: price,
  high: price,
  low: price,
  close: price,
  volume,
});

test("first version wins within a UTC market minute, receipt time excluded", () => {
  const s = new LiveStore();
  const first = tick();
  assert.equal(s.add(first), "new");
  first.price++;
  for (const patch of [{ price: 20 }, { time: 59999 }, { size: 2 }, { side: "SELL" }])
    assert.equal(s.add(tick(patch)), "conflict");
  assert.equal(s.add(tick({ received: 1200 })), "duplicate");
  assert.equal(s.add(tick({ time: 60000 })), "new");
  assert.equal(s.add(tick({ asset: "ETH" })), "new");
  assert.equal(s.add(tick({ venue: "kraken" })), "new");
  assert.deepEqual(s.stats(...market), { new: 2, duplicate: 1, conflict: 4, invalid: 0 });
  assert.deepEqual(s.bars(...market, 1), [bar(0, 10), bar(60000, 10)]);
  assert.equal(s.recent(null, "BTC").length, 3);
  assert.equal(s.recent("coinbase", null).length, 3);
  assert.deepEqual(s.recent(null, null, 2), [tick({ venue: "kraken" }), tick({ asset: "ETH" })]);
});

test("unsupported markets and invalid input never seed the tape", () => {
  const s = new LiveStore();
  for (const t of [null, tick({ asset: "UNKNOWN" }), tick({ venue: "demo" })])
    assert.equal(s.add(t), "invalid");
  for (const patch of [
    { id: "" },
    { time: NaN },
    { side: "buy" },
    { size: 0 },
    { price: Infinity },
    { received: null },
  ])
    assert.equal(s.add(tick(patch)), "invalid");
  assert.equal(s.stats(...market).invalid, 6);
  assert.deepEqual(s.recent(), []);
  assert.deepEqual(s.bars(...market, 1), []);
});

test("all 48 markets retain distinct trades and unrounded prices", async () => {
  const { symbols } = await import("../../web/catalog.mjs");
  const s = new LiveStore();
  for (const venue of ["coinbase", "kraken", "bitfinex", "bitstamp"]) {
    for (const asset of symbols) {
      const row = tick({ venue, asset, price: 0.123456 });
      assert.equal(s.add(row), "new");
      assert.equal(s.add(row), "duplicate");
      assert.deepEqual(s.bars(venue, asset, 1), [bar(0, row.price)]);
    }
  }
  assert.equal(s.recent().length, 48);
  assert.equal(s.recent(null, "DOGE").length, 4);
});

test("asOf is inclusive only for covered bars, delayed ticks preserve open and event-time close", () => {
  const s = new LiveStore();
  const history = { asOf: 130000, bars: [bar(60000, 11), bar(120000, 12, 10)] };
  const before = structuredClone(history);
  assert.deepEqual(s.bars(...market, 1, history), before.bars);
  for (const [time, price] of [
    [2000, 9],
    [66000, 100],
    [130000, 200],
    [140000, 15],
    [180000, 17],
  ])
    s.add(tick({ id: String(time), time, price }));
  const merged = [
    bar(0, 9),
    bar(60000, 11),
    { ...bar(120000, 12, 11), high: 15, close: 15 },
    bar(180000, 17),
  ];
  assert.deepEqual(s.bars(...market, 1, history), merged);
  s.add(tick({ time: 131000, price: 5 }));
  s.add(tick({ time: 125000, id: "old", price: 3 }));
  assert.deepEqual(s.bars(...market, 1, history)[2], { ...merged[2], low: 5, volume: 12 });
  assert.deepEqual(s.bars(...market, 1, { ...history, asOf: 140000 })[2], history.bars[1]);
  assert.equal(s.bars(...market, 1)[2].volume, 4);
  assert.deepEqual(history, before);
});

test("lexical ties, gaps and UTC interval boundaries", () => {
  for (const minutes of [1, 5, 15, 60]) {
    const s = new LiveStore();
    const width = minutes * 60000;
    s.add(tick({ time: width, price: 8 }));
    s.add(tick({ time: width - 1, id: "2", price: 15 }));
    s.add(tick({ time: width - 1, id: "10", price: 12 }));
    assert.deepEqual(s.bars(...market, minutes), [{ ...bar(0, 12, 2), high: 15, close: 15 }, bar(width, 8)]);
    assert.deepEqual(
      s.recent(...market).map((t) => t.id),
      ["10", "2", "x"],
    );
  }
});

test("bounded tape, shared FIFO eviction, and history independent of the tape", () => {
  const s = new LiveStore();
  for (let i = 0; i < 65536; i++) s.add(tick({ id: String(i) }));
  assert.equal(s.add(tick({ id: "0" })), "duplicate");
  s.add(tick({ venue: "kraken" }));
  assert.equal(s.add(tick({ id: "0" })), "new");
  const recent = s.recent(...market, Infinity);
  assert.equal(recent.length, 4096);
  assert.equal(recent.at(-1).id, "61441");
  assert.equal(s.bars(...market, 1)[0].volume, 65537);
  for (let i = 1; i <= 900; i++) s.add(tick({ time: i * 60000 }));
  const bars = s.bars(...market, 1);
  assert.equal(bars.length, 300);
  assert.equal(bars[0].time, 601 * 60000);
  assert.equal(bars.at(-1).time, 900 * 60000);
});

test("pruning an OHLC bucket cannot forget IDs or detach its replacement index", () => {
  const s = new LiveStore();
  const first = tick({ id: "same-market:old" });
  s.add(first);
  for (let i = 1; i < 65536; i++) s.add(tick({ time: i * 60000, id: "x" }));
  assert.equal(s.add(first), "duplicate");
  // Evict the only ID from minute zero while adding a different ID to it.
  assert.equal(s.add(tick({ id: "replacement" })), "new");
  assert.equal(s.add(tick({ id: "replacement" })), "duplicate");
  assert.equal(s.add(first), "new");
  assert.equal(s.add({ ...first, price: 11 }), "conflict");
  assert.equal(s.add(tick({ time: 60_000, id: "x" })), "new");
});

test("switching intervals retains a cached partial history suffix beyond the tape", () => {
  const s = new LiveStore();
  const history = { asOf: 100, bars: [bar(0, 9, 10)] };
  s.add(tick({ time: 100 }));
  s.bars(...market, 1, history);
  for (let i = 0; i < 4200; i++) s.add(tick({ id: String(i) }));
  s.bars(...market, 5, history);
  assert.deepEqual(s.bars(...market, 1, history), [{ ...bar(0, 9, 4210), high: 10, close: 10 }]);
});

const day = 1440 * 60000;
const hour = 60 * 60000;

test("UTC days split at midnight and late arrivals update only their own day", () => {
  const s = new LiveStore();
  const history = { asOf: day - 1, coveredThrough: day - 2000, bars: [bar(0, 10, 20)] };
  s.add(tick({ time: day - 2000, price: 90 }));
  s.add(tick({ time: day, price: 8 }));
  s.add(tick({ time: day - 1, id: "close", price: 12 }));
  assert.deepEqual(s.bars(...market, 1440, history), [
    { ...bar(0, 10, 21), high: 12, close: 12 },
    bar(day, 8),
  ]);
  s.add(tick({ time: day - 1000, id: "late", price: 6 }));
  assert.deepEqual(s.bars(...market, 1440, history), [
    { ...bar(0, 10, 22), high: 12, low: 6, close: 12 },
    bar(day, 8),
  ]);
  assert.deepEqual(s.bars(...market, 1440)[0], { ...bar(0, 90, 3), low: 6, close: 12 });
});

test("daily history uses full later hours after minutes and both trade windows expire", () => {
  const s = new LiveStore();
  const history = { asOf: 1000, bars: [bar(0, 9, 10)] };
  s.add(tick({ time: 100, id: "before", price: 8 }));
  s.add(tick({ time: 1000, price: 70 }));
  s.add(tick({ time: 2000, id: "early", price: 11 }));
  const hourly = s.bars(...market, 60, history)[0];
  for (let i = 60; i < 1440; i++) s.add(tick({ time: i * 60000, price: 12 }));
  for (let i = 0; i < 66000; i++) s.add(tick({ time: day - 1, id: "burst" + i, price: 14 }));
  s.add(tick({ time: 2 * hour, id: "late", price: 4 }));
  assert.equal(s.bars(...market, 1).length, 300);
  const expected = { ...bar(0, 9, 10 + 1 + 1380 + 66000 + 1), high: 14, low: 4, close: 14 };
  assert.deepEqual(s.bars(...market, 1440, history), [expected]);
  assert.deepEqual(s.bars(...market, 60, history)[0], hourly, "daily merge must not mutate hourly cache");
  const stale = s.bars(...market, 1440, { ...history, asOf: 1500 })[0];
  assert.deepEqual(stale, expected, "a cutoff moving through an empty gap keeps the known suffix");
  // A new split within the first hour cannot recover both missing prints.
  const gap = s.bars(...market, 1440, { ...history, asOf: 500 })[0];
  assert.deepEqual(gap, { ...expected, partial: true });
  const recovered = s.bars(...market, 1440, { ...history, asOf: hour - 1 })[0];
  assert.deepEqual(recovered, { ...expected, volume: expected.volume - 1 });
});

test("a daily split can replay a retained tape after the hourly index is pruned", () => {
  const s = new LiveStore();
  for (let i = 0; i < 650; i++) s.add(tick({ time: i * hour, price: i + 1 }));
  s.add(tick({ time: hour + 1, id: "late", price: 40 }));
  const history = { asOf: hour, bars: [bar(0, 5, 10)] };
  assert.deepEqual(s.bars(...market, 1440, history)[0], {
    ...bar(0, 5, 33),
    high: 40,
    low: 3,
    close: 24,
  });
});
