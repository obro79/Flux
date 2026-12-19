const { before, test } = require("node:test");
const assert = require("node:assert/strict");

let rangeStats;
before(async () => {
  ({ rangeStats } = await import("../../web/chart-range.mjs"));
});

function candles(closes, minutes = 1) {
  return closes.map((close, i) => ({
    time: Date.UTC(2026, 0, 1) + i * minutes * 60_000,
    open: close,
    high: close,
    low: close,
    close,
    volume: i + 1,
  }));
}

test("empty and unfinished single candles have no close-to-close decline", () => {
  assert.equal(rangeStats([], 1), null);
  const [bar] = candles([95]);
  assert.deepEqual(rangeStats([{ ...bar, open: 100, high: 120, low: 80, partial: true }], 1), {
    count: 1,
    missing: 0,
    partial: 1,
    open: 100,
    close: 95,
    high: 120,
    low: 80,
    volume: 1,
    change: -5,
    drawdown: 0,
    peak: null,
    trough: null,
    recovery: null,
    points: [0],
  });
});

test("UTC gaps add no observations, prices or volume at any supported interval", () => {
  for (const minutes of [1, 5, 15, 60, 1440]) {
    const bars = candles([100, 80, 105], minutes);
    bars[0].partial = true;
    bars[1].time += 2 * minutes * 60_000;
    bars[1].low = 50;
    bars[2].time += 5 * minutes * 60_000;
    bars[2].high = 130;
    bars[2].partial = true;
    assert.deepEqual(rangeStats(bars.map(Object.freeze), minutes), {
      count: 3,
      missing: 5,
      partial: 2,
      open: 100,
      close: 105,
      high: 130,
      low: 50,
      volume: 6,
      change: 5,
      drawdown: -20,
      peak: 0,
      trough: 1,
      recovery: 2,
      points: [0, -20, 0],
    });
  }
});

test("flat and rising markets have no peak, trough or recovery", () => {
  for (const closes of [
    [5, 5, 5],
    [1, 2, 3],
  ]) {
    const { peak, trough, recovery, points } = rangeStats(candles(closes), 1);
    assert.deepEqual([peak, trough, recovery], [null, null, null]);
    assert.deepEqual(points, [0, 0, 0]);
  }
});

test("equal losses retain the first pair and first recovery, a worse loss replaces all three", () => {
  const bars = candles([100, 100, 75, 75, 99, 100, 200, 150, 200, 100]);
  const first = rangeStats(bars.slice(0, 9), 1);
  assert.deepEqual([first.peak, first.trough, first.recovery, first.drawdown], [0, 2, 5, -25]);
  const worst = rangeStats(bars, 1);
  assert.deepEqual([worst.peak, worst.trough, worst.recovery, worst.drawdown], [6, 9, null, -50]);
});

test("tiny price moves retain their sign without rounding to display ticks", () => {
  const stats = rangeStats(candles([0.000001, 0.00000099, 0.00000101]), 1);
  assert.ok(Math.abs(stats.change - 1) < 1e-12);
  assert.ok(Math.abs(stats.drawdown + 1) < 1e-12);
  assert.equal(stats.recovery, 2);
});

test("seeded paths agree with every earlier-close and later-close pairing", () => {
  let seed = 137;
  for (let n = 1; n <= 60; n++) {
    const closes = Array.from({ length: n }, () => {
      seed = (Math.imul(1664525, seed) + 1013904223) >>> 0;
      return 10 + (seed % 91);
    });
    const expected = Array(n).fill(0);
    let peak = null,
      trough = null,
      worst = 0;
    for (let j = 1; j < n; j++) {
      for (let i = 0; i < j; i++) {
        const drop = (100 * (closes[j] - closes[i])) / closes[i];
        expected[j] = Math.min(expected[j], drop);
        if (drop < worst) {
          peak = i;
          trough = j;
          worst = drop;
        }
      }
    }
    const recovered = closes.findIndex((price, i) => peak !== null && i > trough && price >= closes[peak]);
    const stats = rangeStats(candles(closes), 1);
    assert.deepEqual(
      [stats.peak, stats.trough, stats.recovery],
      [peak, trough, recovered < 0 ? null : recovered],
    );
    assert.ok(Math.abs(stats.drawdown - worst) < 1e-12);
    assert.equal(stats.points.length, n);
    expected.forEach((value, i) => assert.ok(Math.abs(stats.points[i] - value) < 1e-12));
  }
});
