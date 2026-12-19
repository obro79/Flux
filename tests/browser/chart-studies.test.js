const { test, before } = require("node:test");
const assert = require("node:assert/strict");

let calculateStudies, heikinAshi, DEFAULT_PERIODS;
before(async () => {
  ({ calculateStudies, heikinAshi, DEFAULT_PERIODS } = await import("../../web/chart-studies.mjs"));
});

const all = new Set(["ema", "sma", "bands", "vwap", "rsi", "atr", "macd"]);
const candles = (prices) =>
  prices.map((close, i) => ({
    time: i * 60_000,
    open: close,
    high: close + 1,
    low: close - 1,
    close,
    volume: 1,
  }));
const near = (actual, expected) => assert.ok(Math.abs(actual - expected) < 1e-12, `${actual} vs ${expected}`);

test("default lookbacks omit unavailable fields and preserve Flux's flat RSI convention", () => {
  assert.ok(Object.isFrozen(DEFAULT_PERIODS));
  const rows = calculateStudies(candles(Array(40).fill(42)), all);
  const warmups = {
    ema: 1,
    vwap: 1,
    atr: 14,
    rsi: 15,
    sma: 20,
    middle: 20,
    upper: 20,
    lower: 20,
    macd: 26,
    signal: 34,
    histogram: 34,
  };
  for (const [key, nth] of Object.entries(warmups)) {
    assert.equal(
      rows.findIndex((row) => Object.hasOwn(row, key)),
      nth - 1,
      key,
    );
  }
  assert.deepEqual(rows.at(-1), {
    ema: 42,
    sma: 42,
    middle: 42,
    upper: 42,
    lower: 42,
    vwap: 42,
    atr: 2,
    rsi: 100,
    macd: 0,
    signal: 0,
    histogram: 0,
  });
});

test("EMA uses the first close while MACD and its signal start at full-window means", () => {
  const bars = candles([10, 12, 11, 15, 14]);
  const rows = calculateStudies(bars, new Set(["ema", "macd"]), {
    ema: 3,
    macdFast: 2,
    macdSlow: 3,
    macdSignal: 2,
  });
  assert.deepEqual(
    rows.map((r) => r.ema),
    [10, 11, 11, 13, 13.5],
  );
  assert.deepEqual(rows[2], { ema: 11, macd: 0 });
  near(rows[3].macd, 2 / 3);
  near(rows[3].signal, 1 / 3);
  near(rows[4].macd, 7 / 18);
  near(rows[4].signal, 10 / 27);
  near(rows[4].histogram, 1 / 54);
});

test("Wilder smoothing counts observed changes and true range spans time gaps", () => {
  const bars = candles([10, 12, 11, 15, 14]);
  for (const bar of bars.slice(3)) bar.time += 86_400_000;
  const rows = calculateStudies(bars, new Set(["atr", "rsi"]), { atr: 2, rsi: 2 });
  assert.deepEqual(
    rows.map((r) => r.atr),
    [undefined, 2.5, 2.25, 3.625, 2.8125],
  );
  near(rows[2].rsi, 200 / 3);
  near(rows[3].rsi, 1000 / 11);
  near(rows[4].rsi, 200 / 3);
  assert.equal(calculateStudies(candles([8, 7, 6]), new Set(["rsi"]), { rsi: 2 })[2].rsi, 0);
});

test("SMA and population bands can have different periods and discard an old outlier", () => {
  const rows = calculateStudies(candles([100, 1, 2, 3]), new Set(["sma", "bands"]), {
    sma: 2,
    bands: 3,
    deviation: 1.5,
  });
  assert.deepEqual(rows[1], { sma: 50.5 });
  assert.equal(rows[3].sma, 2.5);
  assert.equal(rows[3].middle, 2);
  near(rows[3].upper, 2 + 1.5 * Math.sqrt(2 / 3));
  near(rows[3].lower, 2 - 1.5 * Math.sqrt(2 / 3));
  const price = 2 ** 32;
  const tick = 2 ** -20;
  const tiny = calculateStudies(candles([price - tick, price + tick]), new Set(["bands"]), { bands: 2 });
  assert.deepEqual(tiny[1], { middle: price, upper: price + 2 * tick, lower: price - 2 * tick });
});

test("a half-tick midpoint does not shift either band or stall a smoothed price", () => {
  const price = 2 ** 32;
  const tick = 2 ** -20;
  const bars = candles([price, price + tick, price + tick]);
  const rows = calculateStudies(bars, new Set(["bands", "ema"]), { bands: 2, deviation: 1, ema: 3 });
  assert.equal(rows[1].upper, price + tick);
  assert.equal(rows[1].lower, price);
  assert.equal(rows[2].ema, price + tick);
});

test("VWAP weights typical price across loaded days and skips zero volume", () => {
  const bars = candles([7, 10, 50, 22]);
  bars[0].volume = bars[2].volume = 0;
  bars[1].high = 14; // (14 + 9 + 10) / 3 = 11
  bars[3].time += 86_400_000;
  bars[3].volume = 3;
  const rows = calculateStudies(bars, new Set(["vwap"]));
  assert.deepEqual(rows, [{}, { vwap: 11 }, { vwap: 11 }, { vwap: 19.25 }]);
});

test("missing observations keep alignment without poisoning later windows", () => {
  const bars = [{ close: 2 }, null, { close: NaN }, { close: 6, high: Infinity }];
  assert.deepEqual(calculateStudies([], all), []);
  assert.deepEqual(calculateStudies(bars, new Set()), [{}, {}, {}, {}]);
  assert.deepEqual(calculateStudies(bars, all, { sma: 2, ema: 3 }), [{ ema: 2 }, {}, {}, { ema: 4, sma: 4 }]);
});

test("Heikin-Ashi uses the previous synthetic body and preserves the raw input", () => {
  const bars = [
    { time: 1, open: 10, high: 17, low: 9, close: 12, volume: 4, source: "test" },
    { time: 2, open: 20, high: 22, low: 19, close: 21, volume: 5 },
    { time: 4, open: 5, high: 6, low: 4, close: 5, volume: 6 },
  ].map(Object.freeze);
  assert.deepEqual(heikinAshi(bars), [
    { ...bars[0], open: 11, close: 12 },
    { ...bars[1], open: 11.5, low: 11.5, close: 20.5 },
    { ...bars[2], open: 16, high: 16 },
  ]);
});

test("VWAP starts at the chosen candle without resetting other studies", () => {
  const bars = candles([100, 12, 16, 20]);
  bars[2].volume = 3;
  const enabled = new Set(["sma", "vwap"]);
  const rows = calculateStudies(bars, enabled, { sma: 2 }, bars[1].time);
  assert.deepEqual(rows, [{}, { sma: 56, vwap: 12 }, { sma: 14, vwap: 15 }, { sma: 18, vwap: 16 }]);
  bars[1].volume = 0;
  const anchored = calculateStudies(bars, enabled, {}, bars[1].time);
  assert.deepEqual(anchored, [{}, {}, { vwap: 16 }, { vwap: 17 }]);
  assert.deepEqual(calculateStudies(bars, all, {}, 0), calculateStudies(bars, all));
});

test("VWAP stays blank when replay, a history gap or expiration removes the anchor", () => {
  const bars = candles([5, 10, 15, 20]);
  const enabled = new Set(["vwap"]);
  for (const slice of [bars.slice(0, 1), [bars[0], bars[2]], bars.slice(2)]) {
    const rows = calculateStudies(slice, enabled, {}, bars[1].time);
    assert.deepEqual(
      rows,
      slice.map(() => ({})),
    );
  }
  assert.deepEqual(calculateStudies(bars.slice(1), enabled, {}, 0), [{}, {}, {}]);
});
