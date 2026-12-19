"use strict";
const { test } = require("node:test");
const assert = require("node:assert/strict");
const precision = require("../../services/replay/precision.js");

test("observed price precision increases only at the finer arrival and stays bounded", () => {
  const prices = [1.25, 1.23456, null, 1.1, 0.12345678, 1.1234567891011, 4];
  const history = [];
  for (const value of prices) history.push(precision.priceDigits(value, history.at(-1)));
  assert.deepEqual(history, [3, 5, 5, 5, 8, 8, 8]);
  assert.equal(precision.price(1.25, history[0]), "1.250");
  assert.equal(precision.price(1.23456, history[1]), "1.23456");
  assert.equal(precision.price(1.23457, history[1]), "1.23457");
  assert.equal(precision.price(0.12345678, history[4]), "0.12345678");
  assert.equal(precision.price(1e-13, 8), "1e-13");
  assert.equal(precision.price(null, 8), "—");
});

test("sub-tick candle grid labels remain distinct across a rounding boundary", () => {
  const step = 5e-9;
  const digits = precision.gridDigits(step, 8);
  const labels = Array.from({ length: 5 }, (_, i) => precision.format(0.12345678 + i * step, digits));
  assert.equal(new Set(labels).size, 5);
  assert.equal(precision.gridDigits(0.00015, 3), 5);
  assert.equal(precision.gridDigits(100, 2), 2);
});

test("nonzero size and volume labels stay nonzero and tape labels fit narrow rows", () => {
  for (const size of [1e-13, 1.23456789123e-8, 1e-8, 0.000001234567, 1234.567891, 1e10]) {
    const label = precision.tapeSize(size);
    assert(label.length <= 10, label);
    assert(Number(label.replaceAll(",", "")) > 0);
    assert(Number(precision.compact(size).replaceAll(",", "")) > 0);
  }
  assert.equal(precision.tapeSize(null), "—");
});

test("market and replay changes distinguish small gains and losses from a flat tick", async () => {
  const { formatChange } = await import("../../web/catalog.mjs");
  for (const label of [formatChange, precision.change]) {
    assert.equal(label(0), "0.00%");
    assert.equal(label(-0.00001), "−<0.01%");
    assert.equal(label(0.00001), "+<0.01%");
    assert.equal(label(-0.12), "−0.12%");
  }
});
