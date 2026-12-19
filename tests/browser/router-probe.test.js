"use strict";
const test = require("node:test");
const assert = require("node:assert/strict");
const { trials } = require("../../web/router-example.json");

let curveValue, savingsCurve, routeImpact;
test.before(async () => {
  ({ curveValue } = await import("../../web/router-probe.mjs"));
  ({ savingsCurve } = await import("../../web/router-curve.mjs"));
  ({ routeImpact } = await import("../../web/router.mjs"));
});

const fees = { coinbase: 0.29, kraken: 1.75, bitstamp: 2.01, bitfinex: 0.12 };
const books = {
  coinbase: { asks: [[101, 0.1]], bids: [[99, 0.1]] },
  kraken: { asks: [[103, 0.3]], bids: [[97, 0.3]] },
};

test("probe includes both endpoints and rejects unavailable sizes", () => {
  const curve = savingsCurve(books, "buy");
  assert.equal(curveValue(curve, 0), 0);
  assert.equal(curveValue(curve, curve.max), 0.2);
  for (const size of [-1e-8, curve.max + 1e-8, NaN, Infinity, null])
    assert.equal(curveValue(curve, size), null);
  assert.equal(curveValue({ points: [], max: 0 }, 0), null);
});

for (const side of ["buy", "sell"]) {
  test(`${side} probe jumps only after the last fill at the best venue`, () => {
    const curve = savingsCurve(books, side, fees);
    const [before, at, after] = [0.09999999, 0.1, 0.10000001].map((size) => {
      const value = curveValue(curve, size);
      assert.equal(value, routeImpact(books, size, side, fees).savings);
      return value;
    });
    assert.equal(before, 0);
    assert.equal(at, 0);
    assert.ok(after > 0.2);
  });

  test(`${side} probe matches direct routing across recorded depth with fractional fees`, () => {
    const depth = Object.fromEntries(Object.entries(trials[0].snapshot).map(([id, row]) => [id, row.book]));
    const curve = savingsCurve(depth, side, fees);
    const sizes = new Set([1e-8, curve.max]);
    for (let i = 1; i < 64; i++) sizes.add(Number(((curve.max * i) / 64).toFixed(8)));
    for (const { quantity } of curve.points) {
      const size = Number(quantity.toFixed(8));
      if (size > 0 && size <= curve.max) sizes.add(size);
    }
    for (const size of sizes) {
      const value = curveValue(curve, size);
      const expected = routeImpact(depth, size, side, fees).savings;
      assert.ok(
        value !== null && expected !== null && Math.abs(value - expected) < 1e-9,
        `${side} ${size}: probe ${value}, route ${expected}`,
      );
    }
  });
}

test("large venue capacities rounding to the same size retain the correct fill boundary", () => {
  const size = 999999999;
  for (const [last, baseline] of [[0.99999999, "kraken"], [1, "coinbase"], [1.00000001, "coinbase"]]) {
    const depth = {
      coinbase: { asks: [[100, size - 1], [101, last]], bids: [[99, 1]] },
      kraken: { asks: [[102, 1e9]], bids: [[98, 1]] },
    };
    const curve = savingsCurve(depth, "buy");
    assert.equal(routeImpact(depth, size, "buy").baseline, baseline);
    for (const q of [size - 1e-7, size, size + 1e-7, curve.max])
      assert.equal(curveValue(curve, q), routeImpact(depth, q, "buy").savings, `last ${last}, size ${q}`);
  }
});
