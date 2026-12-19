"use strict";
const test = require("node:test");
const assert = require("node:assert/strict");

let savingsCurve, routeImpact;
test.before(async () => {
  ({ savingsCurve } = await import("../../web/router-curve.mjs"));
  ({ routeImpact } = await import("../../web/router.mjs"));
});

const book = (ask, size) => ({ asks: [[ask, size]], bids: [[ask - 1, size]] });

test("an exhausted venue creates a jump immediately after the last full fill", () => {
  const books = { coinbase: book(100, 0.1), kraken: book(102, 0.3) };
  assert.deepEqual(savingsCurve(books, "buy"), {
    max: 0.3,
    points: [
      { quantity: 0, savings: 0 },
      { quantity: 0.1, savings: 0 },
      { quantity: 0.1, savings: 0.2 },
      { quantity: 0.3, savings: 0.2 },
    ],
  });
});

test("best single can change between level boundaries", () => {
  const books = {
    coinbase: {
      bids: [[99, 1]],
      asks: [
        [100, 1],
        [105, 2],
      ],
    },
    kraken: book(102, 3),
  };
  const { points } = savingsCurve(books, "buy");
  assert.ok(points.some(({ quantity, savings }) => quantity === 5 / 3 && savings === 2));
});

test("ties and tiny savings retain exact decimal differences", () => {
  const books = { coinbase: book(100, 1e-8), kraken: book(101, 2e-8) };
  assert.ok(savingsCurve(books, "buy", { coinbase: 100 }).points.every((p) => p.savings === 0));
  books.kraken = book(101.00000000000001, 2e-8);
  assert.equal(savingsCurve(books, "buy", { coinbase: 100 }).points.at(-1).savings, 1e-22);
});

test("limits reflect the largest single fill allowed by the input", () => {
  const books = { kraken: book(100, 0.123456789), bitfinex: book(101, 0.01) };
  assert.equal(savingsCurve(books, "buy").max, 0.12345678);
  assert.equal(savingsCurve({ ...books, bitstamp: book(102, 2e9) }, "sell").max, 1e9);
  const large = {
    ...books,
    bitstamp: {
      bids: [[90, 1]],
      asks: [
        [102, 999999999],
        [103, 0.99999999],
      ],
    },
  };
  const { max, points } = savingsCurve(large, "buy");
  assert.ok(max < 1e9);
  assert.equal(points.at(-1).quantity, max);
  assert.equal(routeImpact(large, max, "buy").baseline, "bitstamp");
  assert.equal(savingsCurve({ ...books, kraken: null }, "buy"), null);
  assert.equal(savingsCurve(books, "buy", { kraken: -1 }), null);
  assert.equal(savingsCurve(books, "invalid"), null);
});

test("linear interpolation matches direct routing for four 25-level books and both sides", () => {
  const books = {};
  const fees = { coinbase: 7.29, bitfinex: 11.01, kraken: 4.5 };
  for (const [v, id] of ["coinbase", "bitstamp", "kraken", "bitfinex"].entries()) {
    const side = (sign) =>
      Array.from({ length: 25 }, (_, i) => [
        65000 + sign * (i * (3 + v) + v + 1),
        (((i * 17 + 5 * v) % 13) + 1) / 100,
      ]);
    books[id] = { asks: side(1), bids: side(-1) };
  }
  const before = structuredClone(books);
  for (const side of ["buy", "sell"]) {
    const { max, points } = savingsCurve(books, side, fees);
    assert.equal(points.at(-1).quantity, max);
    assert.ok(points.every((p, i) => p.savings >= 0 && (!i || p.quantity >= points[i - 1].quantity)));
    for (let i = 1; i <= 100; i++) {
      const q = i === 100 ? max : Number(((max * i) / 100).toFixed(8));
      const j = points.findIndex((p) => p.quantity >= q);
      const a = points[j - 1],
        b = points[j];
      const estimate = a.savings + ((b.savings - a.savings) * (q - a.quantity)) / (b.quantity - a.quantity);
      const actual = routeImpact(books, q, side, fees).savings;
      assert.ok(Math.abs(actual - estimate) < 1e-9, `${side} ${q}: ${actual} vs ${estimate}`);
    }
  }
  assert.deepEqual(books, before);
});
