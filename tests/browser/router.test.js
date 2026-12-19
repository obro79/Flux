"use strict";
const test = require("node:test");
const assert = require("node:assert/strict");

let routeImpact, validBps;
test.before(async () => {
  ({ routeImpact, validBps } = await import("../../web/router.mjs"));
});

const venues = ["coinbase", "kraken", "bitstamp", "bitfinex"];
const book = (bid, ask, size) => ({ bids: [[bid, size]], asks: [[ask, size]], received: Date.now() });

function close(actual, expected) {
  assert.ok(
    Number.isFinite(actual) && Math.abs(actual - expected) <= 1e-10 * Math.abs(expected),
    `expected ${expected}, got ${actual}`,
  );
}

test("catalog order breaks exact net ties even when raw prices and input order differ", () => {
  const books = { kraken: book(99, 101, 2), coinbase: book(100, 102, 2) };
  const sell = routeImpact(books, 1, "sell", { coinbase: 100 });
  assert.equal(sell.allocations.coinbase, 1);
  assert.equal(sell.baseline, "coinbase");
  assert.equal(sell.savings, 0);
  const buy = routeImpact({ ...books, coinbase: book(99, 100, 2) }, 1, "buy", { coinbase: 100 });
  assert.equal(buy.allocations.coinbase, 1);
  assert.equal(buy.baseline, "coinbase");
  assert.equal(buy.savingsBps, 0);
});

test("independent venues may cross and combining partial books creates no fictitious savings", () => {
  const books = { kraken: book(101, 102, 0.1), coinbase: book(99, 100, 0.2) };
  const before = structuredClone(books);
  for (const side of ["buy", "sell"]) {
    const result = routeImpact(books, 0.3, side);
    assert.equal(result.route.complete, true);
    assert.equal(result.route.remaining, 0);
    assert.equal(result.route.best, side === "buy" ? 100 : 101);
    close(result.route.notional, side === "buy" ? 30.2 : 29.9);
    assert.equal(result.baseline, null);
    assert.equal(result.savings, null);
    assert.equal(result.savingsBps, null);
    const { route } = routeImpact(books, 0.30000001, side);
    assert.equal(route.complete, false);
    close(route.remaining, 1e-8);
    close(route.filled, 0.3);
    close(route.vwap, result.route.vwap);
  }
  assert.deepEqual(books, before);
});

test("sub-cent net improvement survives realistic BTC tick and lot sizes", () => {
  const books = {
    coinbase: book(65000, 65000.01, 1e-8),
    kraken: book(64999.99, 65000.02, 2e-8),
  };
  const { route, savings, savingsBps, baseline } = routeImpact(books, 2e-8, "buy");
  assert.equal(baseline, "kraken");
  close(route.vwap, 65000.015);
  close(savings, 1e-10);
  close(savingsBps, (10000 * 0.01) / (2 * 65000.02));
});

test("invalid requests fail closed while invalid books are isolated", () => {
  const books = { coinbase: book(99, 100, 1) };
  for (const invalid of [null, [], "coinbase"]) {
    assert.equal(routeImpact(invalid, 1, "buy"), null);
    assert.equal(routeImpact(books, 1, "buy", invalid), null);
  }
  for (const size of [0, -1, "1", NaN, Infinity, null]) assert.equal(routeImpact(books, size, "buy"), null);
  for (const side of ["BUY", "bids", null, undefined]) assert.equal(routeImpact(books, 1, side), null);
  for (const fee of [-1, 0.005, 1001, NaN, Infinity, "10"])
    assert.equal(routeImpact(books, 1, "sell", { coinbase: fee }), null);
  for (const bad of [null, {}, book(101, 100, 1), book(99, 100, 0), book(99, Infinity, 1)]) {
    assert.equal(routeImpact({ kraken: bad }, 1, "buy"), null);
    const result = routeImpact({ ...books, kraken: bad }, 1, "buy");
    assert.deepEqual(Object.keys(result.singles), ["coinbase"]);
    assert.equal(result.savings, null);
    assert.equal(result.savingsBps, null);
  }
});

// Enumerate prefix lengths per venue, never merging or sorting across books.
// Integer quote ticks times lots times bps fit exactly in a safe integer.
function optimum(curves, target, direction) {
  let best;
  function visit(i, left, net, amounts) {
    if (i === curves.length) {
      if (!left && (!best || direction * (net - best.net) < 0)) best = { net, amounts };
      return;
    }
    const curve = curves[i];
    // Descending lengths give earlier venues priority for equal net totals.
    for (let n = Math.min(left, curve.length - 1); n >= 0; n--)
      visit(i + 1, left - n, net + curve[n].net, [...amounts, n]);
  }
  visit(0, target, 0, []);
  return best;
}

function checkFill(fill, requested, filled, gross, fees, net) {
  assert.equal(fill.complete, filled === requested);
  close(fill.filled, filled);
  close(fill.remaining, requested - filled);
  close(fill.notional, gross);
  close(fill.fee, fees / 10000);
  close(fill.net, net / 10000);
  close(fill.vwap, gross / filled);
  close(fill.netVwap, net / (10000 * filled));
}

test("seeded small books match exhaustive volume-first, fee-adjusted allocation", () => {
  let seed = 47021;
  function draw(n) {
    seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0;
    return Math.floor((seed / 2 ** 32) * n);
  }
  for (let trial = 0; trial < 100; trial++) {
    const books = {},
      fees = {};
    for (const venue of venues) {
      const mid = 100 + draw(7);
      const levels = (sign) =>
        Array.from({ length: 1 + draw(3) }, (_, i) => [mid + sign * (1 + 2 * i), 1 + draw(2)]);
      books[venue] = { bids: levels(-1), asks: levels(1), received: Date.now() };
      fees[venue] = [0, 1, 10, 65, 100, 1000][draw(6)];
    }
    const size = 1 + draw(16);
    for (const side of ["buy", "sell"]) {
      const direction = side === "buy" ? 1 : -1;
      const result = routeImpact(books, size, side, fees);
      const curves = venues.map((venue) => {
        const rows = books[venue][side === "buy" ? "asks" : "bids"];
        const curve = [{ gross: 0, fee: 0, net: 0 }];
        for (const [price, count] of rows) {
          for (let i = 0; i < count; i++) {
            const gross = curve.at(-1).gross + price;
            const fee = gross * fees[venue];
            curve.push({ gross, fee, net: gross * 10000 + direction * fee });
          }
        }
        const n = Math.min(size, curve.length - 1);
        const { gross, fee, net } = curve[n];
        const single = result.singles[venue];
        checkFill(single, size, n, gross, fee, net);
        assert.equal(single.best, rows[0][0]);
        close(single.impactBps, (10000 * Math.abs(gross - n * single.best)) / (n * single.best));
        return curve;
      });
      const filled = Math.min(
        size,
        curves.reduce((sum, curve) => sum + curve.length - 1, 0),
      );
      const { net, amounts } = optimum(curves, filled, direction);
      let gross = 0,
        fee = 0,
        baseline = null,
        reference;
      for (const [i, curve] of curves.entries()) {
        const venue = venues[i];
        close(result.allocations[venue] ?? 0, amounts[i]);
        gross += curve[amounts[i]].gross;
        fee += curve[amounts[i]].fee;
        if (curve[size] && (!baseline || direction * (curve[size].net - reference) < 0)) {
          baseline = venue;
          reference = curve[size].net;
        }
      }
      checkFill(result.route, size, filled, gross, fee, net);
      const best = (side === "buy" ? Math.min : Math.max)(...curves.map((curve) => curve[1].gross));
      assert.equal(result.route.best, best);
      close(result.route.impactBps, (10000 * Math.abs(gross - filled * best)) / (filled * best));
      let cumulative = 0;
      for (const row of result.route.levels) {
        const depth = books[row.venue][side === "buy" ? "asks" : "bids"];
        assert.deepEqual([row.price, row.available], depth[row.level - 1]);
        cumulative += row.taken;
        close(row.cumulative, cumulative);
        const value = row.price * row.taken;
        close(row.subtotal, value);
        close(row.fee, (value * fees[row.venue]) / 10000);
        close(row.net, value + direction * row.fee);
      }
      assert.equal(cumulative, filled);
      assert.equal(result.baseline, baseline);
      if (baseline) {
        const delta = direction * (reference - net);
        close(result.savings, delta / 10000);
        close(result.savingsBps, (10000 * delta) / reference);
      } else {
        assert.equal(result.savings, null);
        assert.equal(result.savingsBps, null);
      }
    }
  }
});

test("fees must round-trip through hundredths of a basis point", () => {
  for (const value of [0, 0.01, 0.29, 1.5, 12.34, 999.99, 1000]) assert.equal(validBps(value), true);
  for (const value of [-0.01, 0.001, 1.234, 1000.01, true, "1", null, NaN, Infinity, 1n])
    assert.equal(validBps(value), false);
});

test("a hundredth of a basis point can break or create an exact tie on both sides", () => {
  const books = { coinbase: book(99.9971, 100.0029, 2), kraken: book(100, 101, 2) };
  const sell = routeImpact(books, 2, "sell", { kraken: 0.29 });
  assert.equal(sell.baseline, "coinbase");
  assert.equal(sell.singles.kraken.net, 199.9942);
  assert.equal(sell.singles.kraken.fee, 0.0058);
  assert.equal(routeImpact(books, 2, "sell", { kraken: 0.28 }).baseline, "kraken");
  books.kraken = book(99, 100, 2);
  const buy = routeImpact(books, 2, "buy", { kraken: 0.29 });
  assert.equal(buy.baseline, "coinbase");
  assert.equal(buy.singles.kraken.netVwap, 100.0029);
  assert.equal(routeImpact(books, 2, "buy", { kraken: 0.28 }).baseline, "kraken");
});
