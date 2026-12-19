const { test } = require("node:test");
const assert = require("node:assert/strict");

const book = (ask, received) => ({
  bids: [[99, 2]],
  asks: [
    [ask, 1],
    [ask + 20, 5],
  ],
  received,
});
const fees = { coinbase: 0, kraken: 0, bitstamp: 0, bitfinex: 0 };
function frame(asOf = 1000) {
  const snapshot = {
    coinbase: { state: "open", seen: asOf, book: book(100, asOf) },
    kraken: { state: "open", seen: asOf, book: book(102, asOf) },
    bitstamp: { state: "stale", book: null },
    bitfinex: { state: "excluded", book: null },
  };
  return { side: "buy", quantity: 2, fees, asOf, snapshot, asset: "BTC" };
}

test("new receipts with unchanged ladders refresh evidence without repricing", async () => {
  const { priceBooks } = await import("../../web/router-quote.mjs");
  const { curve, quoted } = priceBooks(frame());
  const next = priceBooks(frame(2000), quoted, curve);
  assert.equal(quoted.result.savings, 18);
  assert.equal(next.curve, curve);
  assert.equal(next.quoted.result, quoted.result);
  assert.equal(next.quoted.grossSavings, 18);
  assert.equal(next.quoted.asOf, 2000);
  assert.equal(quoted.snapshot.coinbase.book.received, 1000);
  assert.equal(next.quoted.snapshot.coinbase.book.received, 2000);
  const resized = priceBooks({ ...frame(), quantity: 1 }, quoted, curve);
  assert.equal(resized.curve, curve);
  assert.equal(resized.quoted.result.savings, 0);
});

test("a change to the opposite side refreshes the book but keeps the price calculation", async () => {
  const { priceBooks } = await import("../../web/router-quote.mjs");
  for (const side of ["buy", "sell"]) {
    const first = { ...frame(), side };
    const { curve, quoted } = priceBooks(first);
    const updated = { ...frame(2000), side };
    const opposite = side === "buy" ? "bids" : "asks";
    updated.snapshot.kraken.book[opposite][0][1] += 1;
    const next = priceBooks(updated, quoted, curve);
    assert.equal(next.curve, curve);
    assert.equal(next.quoted.result, quoted.result);
    assert.equal(next.quoted.snapshot, updated.snapshot);
    assert.deepEqual(next, priceBooks(updated));
  }
});

test("traded depth, crossed books, side, asset, fees and eligibility invalidate the curve", async () => {
  const { priceBooks } = await import("../../web/router-quote.mjs");
  const { curve, quoted } = priceBooks(frame());
  const changes = [
    (f) => {
      f.snapshot.kraken.book.asks[1][1] += 1;
    },
    (f) => {
      f.snapshot.kraken.book.bids[0][0] = 102;
    },
    (f) => {
      f.snapshot.coinbase.book.asks.pop();
    },
    (f) => {
      f.side = "sell";
    },
    (f) => {
      f.asset = "ETH";
    },
    (f) => {
      f.fees = { ...fees, coinbase: 20 };
    },
    (f) => {
      f.snapshot.kraken = { state: "stale", book: null };
    },
    (f) => {
      f.snapshot.bitstamp = { state: "open", book: book(101, 1000) };
    },
  ];
  for (const change of changes) {
    const updated = frame();
    change(updated);
    const next = priceBooks(updated, quoted, curve);
    assert.notEqual(next.curve, curve);
    assert.notEqual(next.quoted.result, quoted.result);
    assert.deepEqual(next, priceBooks(updated));
  }
});
