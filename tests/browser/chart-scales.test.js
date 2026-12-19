const { before, test } = require("node:test");
const assert = require("node:assert/strict");

let priceAxis;
before(async () => {
  ({ priceAxis } = await import("../../web/chart-scales.mjs"));
});

const frame = { min: 90, max: 110, reference: 100, top: 20, floor: 340, compact: false, decimals: 2 };
const axis = (mode, options) => priceAxis({ ...frame, ...options, mode });
const near = (actual, expected, tolerance = 1e-9) =>
  assert.ok(Math.abs(actual - expected) <= tolerance, `${actual} vs ${expected}`);

test("linear and percent modes keep equal price differences equally spaced", () => {
  const linear = axis("price");
  const percent = axis("percent", { reference: 95 });
  near(linear.low, 88.4);
  near(linear.high, 111.6);
  near(linear.y(100), 180);
  near(linear.y(95) - linear.y(100), linear.y(100) - linear.y(105));
  near(percent.y(105), linear.y(105));
  assert.equal(linear.format(105), "105.00");
  assert.equal(percent.format(95), "0.00%");
  assert.equal(percent.format(105), "+10.53%");
  assert.ok(percent.ticks.every((tick) => tick.label.endsWith("%")));
});

test("percent tags distinguish exact half steps from tiny changes on either side of zero", () => {
  const { format } = axis("percent");
  assert.equal(format(100), "0.00%");
  assert.equal(format(100.00499), "+<0.01%");
  assert.equal(format(99.99501), "−<0.01%");
  assert.equal(format(100.005), "+0.01%");
  assert.equal(format(99.995), "-0.01%");
});

test("log mode maps equal ratios to equal pixel distances and inverts to raw prices", () => {
  const log = axis("log", { min: 25, max: 400 });
  near(log.y(50) - log.y(100), log.y(100) - log.y(200));
  near(log.y(100), 180);
  near(log.priceAt((log.y(50) + log.y(200)) / 2), 100);
  near(log.low * log.high, 25 * 400);
  assert.equal(log.format(50), "50.00");
});

test("short, flat and one-tick ranges have bounded grids and invertible axes", () => {
  for (const mode of ["price", "percent", "log"]) {
    for (const [min, max] of [
      [0.000001, 0.00000101],
      [0.12345678, 0.12345678],
      [0.01, 100],
      [100000, 100000.01],
    ]) {
      for (const floor of [21, 340]) {
        const scale = axis(mode, { min, max, reference: min, floor, compact: floor === 21, decimals: 8 });
        const { low, high, ticks, y, priceAt } = scale;
        assert.ok(low >= 0 && low < min && high > max && Number.isFinite(high));
        if (mode === "log") assert.ok(low > 0);
        near(y(high), frame.top);
        near(y(low), floor);
        for (const price of [min, (min + max) / 2, max]) {
          assert.ok(y(price) >= frame.top && y(price) <= floor);
          near(priceAt(y(price)), price, price * 1e-10);
        }
        assert.ok(ticks.length <= 64);
        if (floor === 340) assert.ok(ticks.length > 0);
        assert.equal(new Set(ticks.map((tick) => tick.label)).size, ticks.length, `${mode} ${min}–${max}`);
        for (const [i, tick] of ticks.entries()) {
          assert.ok(tick.y >= frame.top - 1e-9 && tick.y <= floor + 1e-9);
          near(priceAt(tick.y), tick.price, high * 1e-10);
          if (i) assert.ok(ticks[i - 1].y - tick.y >= 22);
        }
      }
    }
  }
});
