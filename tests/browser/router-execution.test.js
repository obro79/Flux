"use strict";
const test = require("node:test");
const assert = require("node:assert/strict");

let routeImpact, evaluateExecution;
test.before(async () => {
  ({ routeImpact } = await import("../../web/router.mjs"));
  ({ evaluateExecution } = await import("../../web/router-execution.mjs"));
});

function book(ask, size) {
  return { asks: [[ask, size]], bids: [[ask - 1, size]] };
}

function snapshot(books) {
  return Object.fromEntries(Object.entries(books).map(([id, book]) => [id, { book }]));
}

function frame(books, side = "buy", quantity = 2, fees = {}) {
  return {
    asset: "BTC",
    asOf: 123,
    snapshot: snapshot(books),
    quantity,
    side,
    fees,
    result: routeImpact(books, quantity, side, fees),
  };
}

const orders = { coinbase: book(100, 1), kraken: book(102, 2), bitstamp: book(104, 2) };

test("a worse buy fill keeps the planned split and baseline even when another venue improves", () => {
  const quote = frame(orders, "buy", 2, { coinbase: 100 });
  const arrivals = snapshot({ coinbase: book(105, 3), kraken: book(103, 3), bitstamp: book(95, 3) });
  const before = structuredClone({ quote, arrivals });
  const value = evaluateExecution(quote, arrivals);
  assert.deepEqual({ quote, arrivals }, before);
  assert.equal(value.status, "complete");
  assert.equal(value.baseline, "kraken");
  assert.equal(value.grossSavings, 2);
  assert.equal(value.quotedSavings, 1);
  assert.equal(value.route.fee, 1.05);
  assert.equal(value.route.net, 209.05);
  assert.equal(value.route.netVwap, 104.525);
  assert.equal(value.single.net, 206);
  assert.equal(value.savings, -3.05);
  assert.equal(value.slippage, 6.05);
  assert.equal(value.baselineSlippage, 2);
  assert.equal(value.change, -4.05);
  assert.equal(value.retainedPct, -305);
  assert.ok(Math.abs(value.savingsBps + 30500 / 206) < 1e-10);
  assert.equal(value.legs.coinbase.filled, 1);
  assert.equal(value.legs.coinbase.levels[0].available, 3);
  assert.equal(value.legs.bitstamp, undefined);
});

test("lower sell proceeds are adverse and the baseline is repriced separately", () => {
  const quote = frame({ coinbase: book(106, 1), kraken: book(101, 2) }, "sell", 2, { kraken: 100 });
  const value = evaluateExecution(quote, snapshot({ coinbase: book(104, 1), kraken: book(100, 2) }));
  assert.equal(value.status, "complete");
  assert.equal(value.grossSavings, 5);
  assert.equal(value.quotedSavings, 6);
  assert.equal(value.savings, 4.99);
  assert.equal(value.slippage, 2.99);
  assert.equal(value.baselineSlippage, 1.98);
  assert.equal(value.change, -1.01);
  assert.equal(value.route.net, 201.01);
  assert.equal(value.single.net, 196.02);
});

test("partial and absent legs leave unfilled size visible despite spare depth elsewhere", () => {
  const quote = frame(orders);
  for (const missing of [false, true]) {
    const value = evaluateExecution(quote, snapshot({ ...orders, coinbase: missing ? null : book(99, 0.3) }));
    assert.equal(value.status, missing ? "unavailable" : "partial");
    assert.equal(value.route.filled, missing ? 1 : 1.3);
    assert.equal(value.route.remaining, missing ? 1 : 0.7);
    assert.equal(value.route.complete, false);
    assert.equal(value.legs.kraken.filled, 1);
    if (missing) assert.equal(value.legs.coinbase, null);
    else assert.equal(value.legs.coinbase.remaining, 0.7);
    assert.equal(value.baselineSlippage, 0);
    for (const key of ["savings", "savingsBps", "change", "retainedPct", "slippage"])
      assert.equal(value[key], null);
  }
  const none = evaluateExecution(quote, {});
  assert.equal(none.status, "unavailable");
  assert.equal(none.route.filled, 0);
  assert.equal(none.route.netVwap, null);
  assert.equal(none.single, null);
});

test("an incomplete baseline never falls back to a different comparison", () => {
  const quote = frame(orders);
  const value = evaluateExecution(quote, snapshot({ ...orders, kraken: book(102, 1) }));
  assert.equal(value.status, "partial");
  assert.equal(value.route.complete, true);
  assert.equal(value.single.remaining, 1);
  assert.equal(value.slippage, 0);
  assert.equal(value.baselineSlippage, null);
  assert.equal(value.savings, null);
});

test("no full quote alternative or zero savings leaves retention undefined", () => {
  const quote = frame({ coinbase: book(100, 1), kraken: book(102, 1) });
  const absent = evaluateExecution(quote, snapshot(orders));
  assert.equal(absent.status, "no-baseline");
  assert.equal(absent.route.complete, true);
  assert.equal(absent.savings, null);
  const tie = frame({ coinbase: book(102, 1), kraken: book(102, 2) });
  const value = evaluateExecution(tie, snapshot(orders));
  assert.equal(value.status, "complete");
  assert.equal(value.quotedSavings, 0);
  assert.equal(value.savings, 2);
  assert.equal(value.retainedPct, null);
});

test("tiny price differences survive subtraction and unchanged arrivals preserve savings", () => {
  const quote = frame({ coinbase: book(100, 0.1), kraken: book(100.00000000000001, 0.3) }, "buy", 0.3);
  const value = evaluateExecution(quote, quote.snapshot);
  assert.equal(value.savings, 1e-15);
  assert.equal(value.retainedPct, 100);
  assert.equal(value.route.remaining, 0);
  assert.equal(value.legs.kraken.filled, 0.2);
  assert.equal(value.change, 0);
});

test("bad frames and inconsistent plans fail closed", () => {
  const quote = frame(orders);
  quote.result.allocations.coinbase = 2;
  for (const bad of [null, {}, quote, frame(orders, "invalid")]) {
    const value = evaluateExecution(bad, {});
    assert.equal(value.status, "invalid");
    assert.equal(value.route, null);
  }
});

test("the baseline can be missing even if all split legs still fill", () => {
  const books = { ...orders, bitstamp: book(101, 1) };
  const value = evaluateExecution(frame(books), snapshot({ ...books, kraken: null }));
  assert.equal(value.status, "unavailable");
  assert.equal(value.baseline, "kraken");
  assert.equal(value.single, null);
  assert.equal(value.route.complete, true);
  assert.equal(value.slippage, 0);
  assert.equal(value.savings, null);
});

test("a partial quote cannot fill beyond its original plan after liquidity returns", () => {
  const quote = frame({ coinbase: book(100, 0.5), kraken: book(102, 0.5) });
  const value = evaluateExecution(quote, snapshot(orders));
  assert.equal(value.status, "partial");
  assert.equal(value.route.filled, 1);
  assert.equal(value.route.remaining, 1);
  assert.equal(value.slippage, null);
  assert.equal(value.savings, null);
});
