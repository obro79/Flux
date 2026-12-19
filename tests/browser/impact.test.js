"use strict";
const test = require("node:test");
const assert = require("node:assert/strict");

let marketImpact;
test.before(async () => {
  ({ marketImpact } = await import("../../web/impact.mjs"));
});

function close(actual, expected, tolerance = Math.abs(expected) * 1e-10) {
  assert.ok(
    Number.isFinite(actual) && Math.abs(actual - expected) <= tolerance,
    `expected ${expected} ± ${tolerance}, got ${actual}`,
  );
}

test("a sweep prices only visible fills and leaves the source snapshot intact", () => {
  const book = {
    bids: [
      [100, 1],
      [97, 1],
    ],
    asks: [
      [101, 2],
      [104, 4],
    ],
  };
  const before = structuredClone(book);
  const { buy, sell } = marketImpact(book, 3);
  assert.deepEqual(book, before);
  assert.equal(buy.complete, true);
  assert.equal(buy.vwap, 102);
  assert.equal(buy.notional, 306);
  close(buy.impactBps, 10000 / 101);
  assert.equal(sell.complete, false);
  assert.equal(sell.filled, 2);
  assert.equal(sell.remaining, 1);
  assert.equal(sell.vwap, 98.5);
  assert.equal(sell.notional, 197);
  close(sell.impactBps, 150);
});

test("decimal boundaries neither consume a phantom level nor hide a real shortfall", () => {
  const book = {
    bids: [
      [2, 0.1],
      [1, 0.2],
    ],
    asks: [
      [3, 0.1],
      [4, 0.2],
      [5, 1],
    ],
  };
  for (const side of Object.values(marketImpact(book, 0.3))) {
    assert.equal(side.complete, true);
    assert.equal(side.remaining, 0);
    assert.equal(side.levels.length, 2);
  }
  const { buy, sell } = marketImpact(book, 0.30000001);
  assert.equal(sell.complete, false);
  close(sell.remaining, 1e-8, 1e-16);
  close(buy.levels[2].taken, 1e-8, 1e-16);
});

test("tiny quantities and prices retain meaningful fills and zero best-level cost", () => {
  const book = { bids: [[1e-8, 1e-13]], asks: [[2e-8, 3e-13]] };
  const { buy, sell } = marketImpact(book, 2e-13);
  close(buy.notional, 4e-21);
  close(sell.notional, 1e-21);
  close(sell.remaining, 1e-13);
  assert.equal(sell.complete, false);
  for (const side of [buy, sell]) {
    close(side.vwap, side.best);
    assert.equal(side.impactBps, 0);
  }
});

test("invalid quantities, bad depth beyond the fill and arithmetic overflow fail closed", () => {
  const book = { bids: [[10, 2]], asks: [[11, 2]] };
  for (const q of [undefined, null, "1", true, 0, -1, NaN, Infinity])
    assert.equal(marketImpact(book, q), null);
  for (const missing of [null, {}, { bids: book.bids }, { asks: book.asks }])
    assert.equal(marketImpact(missing, 1), null);
  for (const bad of [
    { bids: [] },
    { asks: null },
    { bids: [[11, 1]] },
    { asks: [[9, 1]] },
    {
      bids: [
        [10, 2],
        [10.5, 1],
      ],
    },
    {
      asks: [
        [11, 2],
        [10.5, 1],
      ],
    },
    { asks: Array.from({ length: 26 }, (_, i) => [11 + i, 1]) },
    ...[null, [12], [11, 1], ["12", 1], [Infinity, 1], [12, NaN], [12, 0], [12, -1]].map((row) => ({
      asks: [[11, 2], row],
    })),
  ]) {
    assert.equal(marketImpact({ ...book, ...bad }, 1), null);
  }
  assert.equal(marketImpact({ ...book, asks: [[Number.MAX_VALUE, 2]] }, 2), null);
  assert.equal(
    marketImpact(
      {
        ...book,
        asks: [
          [9e307, 1],
          [1e308, 1],
        ],
      },
      2,
    ),
    null,
  );
});

// Intersect the requested lot interval with each level's interval. Prices, sizes,
// notionals and adverse price differences stay in safe integers until comparison.
function checkSide(side, rows, lots, ticks, units) {
  const best = rows[0][0];
  let capacity = 0,
    cost = 0,
    count = 0;
  for (const [price, size] of rows) {
    const start = capacity;
    capacity += size;
    const end = Math.min(capacity, lots);
    if (start >= end) continue;
    const taken = end - start;
    const level = side.levels[count++];
    assert.equal(level.price, price / ticks);
    assert.equal(level.available, size / units);
    close(level.taken, taken / units);
    close(level.cumulative, end / units);
    close(level.subtotal, (price * taken) / (ticks * units));
    cost += price * taken;
  }
  const filled = Math.min(capacity, lots);
  assert.equal(side.levels.length, count);
  assert.equal(side.best, best / ticks);
  assert.equal(side.complete, capacity >= lots);
  close(side.filled, filled / units);
  close(side.remaining, (lots - filled) / units);
  close(side.notional, cost / (ticks * units));
  close(side.vwap, cost / (ticks * filled));
  assert.ok(side.impactBps >= 0);
  close(side.impactBps, (Math.abs(cost - best * filled) * 10000) / (best * filled), 1e-10);
}

test("both sides match an integer oracle across 1–25 levels and different tick sizes", () => {
  for (const [mid, ticks, units] of [
    [6754321, 100, 10000],
    [45917, 1e8, 10],
  ]) {
    for (let depth = 1; depth <= 25; depth++) {
      const makeRows = (n, direction) =>
        Array.from({ length: n }, (_, i) => [
          mid + direction * (1 + i * 3 + Math.floor(i / 4)),
          2 + ((i * 73 + depth * 11 + direction * 5) % 251),
        ]);
      const asks = makeRows(depth, 1),
        bids = makeRows(26 - depth, -1);
      const scale = (rows) => rows.map(([p, q]) => [p / ticks, q / units]);
      const book = { asks: scale(asks), bids: scale(bids) };
      const total = (rows) => rows.reduce((sum, [, size]) => sum + size, 0);
      for (const lots of [1, asks[0][1], Math.ceil(total(asks) / 2), total(asks), total(bids), 7000]) {
        const { buy, sell } = marketImpact(book, lots / units);
        checkSide(buy, asks, lots, ticks, units);
        checkSide(sell, bids, lots, ticks, units);
      }
    }
  }
});
