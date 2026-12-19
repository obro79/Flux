"use strict";
const { test, before } = require("node:test");
const assert = require("node:assert/strict");

let calculateStudies, heikinAshi, barTimeline, calculateSpreads;
before(async () => {
  ({ calculateStudies, heikinAshi } = await import("../../web/chart-studies.mjs"));
  ({ barTimeline } = await import("../../web/chart-replay.mjs"));
  ({ calculateSpreads } = await import("../../web/chart-spread.mjs"));
});

const all = new Set(["sma", "ema", "bands", "vwap", "atr", "rsi", "macd"]);
const sum = (xs) => xs.reduce((a, b) => a + b, 0);
const mean = (xs) => sum(xs) / xs.length;

// Evaluate the geometric series directly from each prefix, without carrying
// forward the previous output. The seed is the mean of the first n samples.
function weighted(xs, n, alpha) {
  const decay = 1 - alpha;
  let total = mean(xs.slice(0, n)) * decay ** (xs.length - n);
  for (let i = n; i < xs.length; i++) total += xs[i] * alpha * decay ** (xs.length - 1 - i);
  return total;
}

function history(base, tick) {
  let seed = 712363;
  const random = () => (seed = (seed * 48271) % 2147483647) / 2147483647;
  const price = (v) => Math.round(v / tick) * tick;
  let close = base;
  return Array.from({ length: 251 }, (_, i) => {
    const time = Date.UTC(2026, 0, 1, 23, 45 + i + 4 * Math.floor(i / 37));
    const open = price(close * (1 + (random() - 0.5) * 0.002));
    close = price(open * (1 + (random() - 0.5) * 0.006));
    const high = price(Math.max(open, close) + random() * base * 0.001);
    const low = price(Math.min(open, close) - random() * base * 0.001);
    const volume = i % 11 ? 10 ** (random() * 4 - 2) : 0;
    return { time, open, high, low, close, volume };
  });
}

function reference(bars, p) {
  const closes = [],
    ranges = [],
    changes = [],
    macd = [];
  const ema = (n) => weighted(closes, n, 2 / (n + 1));
  return bars.map(({ high, low, close }, i) => {
    const prev = closes.at(-1) ?? close;
    ranges.push(Math.max(high - low, Math.abs(high - prev), Math.abs(low - prev)));
    if (i) changes.push(close - prev);
    closes.push(close);
    const out = { ema: weighted(closes, 1, 2 / (p.ema + 1)) };
    const prefix = bars.slice(0, i + 1);
    const volume = sum(prefix.map((b) => b.volume));
    if (volume) out.vwap = sum(prefix.map((b) => b.volume * (b.high + b.low + b.close))) / (3 * volume);
    if (closes.length >= p.sma) out.sma = mean(closes.slice(-p.sma));
    if (closes.length >= p.bands) {
      const window = closes.slice(-p.bands);
      out.middle = mean(window);
      const width = p.deviation * Math.sqrt(mean(window.map((v) => (v - out.middle) ** 2)));
      out.upper = out.middle + width;
      out.lower = out.middle - width;
    }
    if (ranges.length >= p.atr) out.atr = weighted(ranges, p.atr, 1 / p.atr);
    if (changes.length >= p.rsi) {
      // RSI is the positive fraction of absolute movement, expressed as a percent.
      const movement = weighted(changes.map(Math.abs), p.rsi, 1 / p.rsi);
      const net = weighted(changes, p.rsi, 1 / p.rsi);
      out.rsi = movement ? 50 * (1 + net / movement) : 100;
    }
    if (closes.length >= p.macdSlow) {
      out.macd = ema(p.macdFast) - ema(p.macdSlow);
      macd.push(out.macd);
      if (macd.length >= p.macdSignal) {
        out.signal = weighted(macd, p.macdSignal, 2 / (p.macdSignal + 1));
        out.histogram = out.macd - out.signal;
      }
    }
    return out;
  });
}

const defaults = {
  ema: 12,
  sma: 20,
  bands: 20,
  deviation: 2,
  atr: 14,
  rsi: 14,
  macdFast: 12,
  macdSlow: 26,
  macdSignal: 9,
};
const short = {
  ema: 5,
  sma: 8,
  bands: 13,
  deviation: 1.4,
  atr: 3,
  rsi: 2,
  macdFast: 2,
  macdSlow: 7,
  macdSignal: 4,
};
const long = {
  ema: 200,
  sma: 157,
  bands: 200,
  deviation: 2.5,
  atr: 100,
  rsi: 80,
  macdFast: 87,
  macdSlow: 200,
  macdSignal: 41,
};

for (const [base, tick, periods] of [
  [96412.3, 0.01, defaults],
  [0.00008731, 1e-8, short],
  [3247.51, 0.01, long],
]) {
  test(`chart studies match direct prefix sums at ${base} with EMA ${periods.ema}`, () => {
    const bars = history(base, tick);
    const actual = calculateStudies(bars, all, periods);
    const expected = reference(bars, periods);
    for (const [i, row] of expected.entries()) {
      assert.deepEqual(Object.keys(actual[i]).sort(), Object.keys(row).sort(), `warmup at ${i}`);
      for (const [field, value] of Object.entries(row)) {
        const tolerance = field === "rsi" ? 1e-10 : base * 1e-13;
        assert.ok(
          Math.abs(actual[i][field] - value) <= tolerance,
          `bar ${i} ${field}: got ${actual[i][field]}, expected ${value}`,
        );
      }
    }
  });
}

test("replay prefixes agree with full history across skipped UTC minutes and peer-only gaps", () => {
  const bars = history(96412.3, 0.01);
  const kraken = bars.filter((_, i) => i % 5).map((b) => ({ ...b, close: b.close + 2.37 }));
  const snapshot = { venue: "coinbase", bars, otherBars: { kraken } };
  const timeline = barTimeline(snapshot);
  const full = calculateStudies(bars, all);
  const display = heikinAshi(bars);
  const bodies = bars.map(({ open, high, low, close }) => mean([open, high, low, close]));
  const initial = mean([bars[0].open, bars[0].close]);
  const spreads = calculateSpreads(bars, snapshot.venue, snapshot.otherBars);
  for (const n of [1, 14, 15, 33, 34, 37, 38, 96, 201, 251]) {
    const frame = timeline.through(n);
    assert.deepEqual(calculateStudies(frame.bars, all), full.slice(0, n));
    const candles = heikinAshi(frame.bars);
    assert.deepEqual(candles, display.slice(0, n));
    const open = weighted([initial, ...bodies.slice(0, n - 1)], 1, 0.5);
    assert.ok(Math.abs(candles.at(-1).open - open) < 1e-9);
    assert.equal(candles.at(-1).close, bodies[n - 1]);
    const visible = calculateSpreads(frame.bars, frame.venue, frame.otherBars);
    assert.deepEqual(visible, spreads.slice(0, n));
    const bar = bars[n - 1];
    const peer = kraken.find((b) => b.time === bar.time);
    if (peer) assert.ok(Math.abs(visible.at(-1).kraken - 23700 / bar.close) < 1e-10);
    else assert.equal(visible.at(-1).kraken, null);
  }
});
