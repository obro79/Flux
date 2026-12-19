"use strict";
const test = require("node:test");
const assert = require("node:assert/strict");

let routeImpact, evaluateExecution;
test.before(async () => {
  ({ routeImpact } = await import("../../web/router.mjs"));
  ({ evaluateExecution } = await import("../../web/router-execution.mjs"));
});

const ids = ["coinbase", "kraken", "bitstamp"];
const pairs = (values) => Object.fromEntries(ids.map((id, i) => [id, values[i]]));
const sum = (values) => values.reduce((a, b) => a + b, 0);
const lots = 10;
const ticks = 100;
const usd = lots * ticks * 10000;

function check(actual, expected, label) {
  if (expected === null) return assert.equal(actual, null, label);
  assert.ok(
    Number.isFinite(actual) && Math.abs(actual - expected) <= Math.abs(expected) * 1e-11,
    `${label}: expected ${expected}, got ${actual}`,
  );
}

// Expand each book into one price per lot. Keep prices in cents and fees
// in basis points, so all comparisons and subtractions use exact integers.
function consume(prices, requested, fee, sign) {
  const fills = prices.slice(0, requested);
  const gross = sum(fills);
  return { filled: fills.length, fee: gross * fee, net: gross * (10000 + sign * fee) };
}

// Try every split at quote time. Descending lots resolve ties in catalog order.
function quote(prices, requested, fees, sign) {
  let winner,
    baseline = null,
    reference;
  const target = Math.min(requested, sum(prices.map((p) => p.length)));
  for (let a = Math.min(target, prices[0].length); a >= 0; a--) {
    for (let b = Math.min(target - a, prices[1].length); b >= 0; b--) {
      const c = target - a - b;
      if (c > prices[2].length) continue;
      const split = [a, b, c];
      const net = sum(split.map((n, i) => consume(prices[i], n, fees[i], sign).net));
      if (!winner || sign * (net - winner.net) < 0) winner = { split, net };
    }
  }
  for (const [i, depth] of prices.entries()) {
    if (depth.length < requested) continue;
    const { net } = consume(depth, requested, fees[i], sign);
    if (baseline === null || sign * (net - reference) < 0) {
      baseline = i;
      reference = net;
    }
  }
  const comparable = baseline !== null && prices.filter((p) => p.length).length >= 2;
  const delta = comparable ? sign * (reference - winner.net) : null;
  return { ...winner, baseline, reference, delta };
}

function checkFill(actual, expected, requested) {
  assert.equal(actual.complete, expected.filled === requested);
  check(actual.filled, expected.filled / lots, "filled");
  check(actual.remaining, (requested - expected.filled) / lots, "remaining");
  check(actual.fee, expected.fee / usd, "fee");
  check(actual.net, expected.net / usd, "net");
  check(actual.netVwap, expected.filled ? (expected.net * lots) / (usd * expected.filled) : null, "VWAP");
}

function verify(value, planned, moved, fees, requested, sign) {
  const { split, baseline, reference, delta } = planned;
  assert.equal(value.baseline, ids[baseline] ?? null);
  check(value.quotedSavings, delta === null ? null : delta / usd, "quoted");
  const fills = split.map((n, i) => consume(moved[i], n, fees[i], sign));
  const route = {};
  for (const key of ["filled", "fee", "net"]) route[key] = sum(fills.map((f) => f[key]));
  checkFill(value.route, route, requested);
  for (const [i, n] of split.entries()) {
    const leg = value.legs[ids[i]];
    if (!n) assert.equal(leg, undefined);
    else if (!moved[i].length) assert.equal(leg, null);
    else checkFill(leg, fills[i], n);
  }
  const single = moved[baseline]?.length ? consume(moved[baseline], requested, fees[baseline], sign) : null;
  if (single) checkFill(value.single, single, requested);
  else assert.equal(value.single, null);
  const full = route.filled === requested;
  const covered = single?.filled === requested;
  check(value.slippage, full ? (sign * (route.net - planned.net)) / usd : null, "route slippage");
  check(value.baselineSlippage, covered ? (sign * (single.net - reference)) / usd : null, "single slippage");

  const missing = split.some((n, i) => n && !moved[i].length) || (baseline !== null && !single);
  const status = missing
    ? "unavailable"
    : !full || (single && !covered)
      ? "partial"
      : delta === null
        ? "no-baseline"
        : "complete";
  assert.equal(value.status, status);
  if (status !== "complete") {
    for (const key of ["savings", "savingsBps", "change", "retainedPct"]) assert.equal(value[key], null);
    return;
  }
  const savings = sign * (single.net - route.net);
  check(value.savings, savings / usd, "arrival");
  check(value.savingsBps, (10000 * savings) / single.net, "bps");
  check(value.change, (savings - delta) / usd, "change");
  check(value.retainedPct, delta > 0 ? (100 * savings) / delta : null, "retention");
}

for (const side of ["buy", "sell"]) {
  test(`fixed ${side} legs and original baseline match exhaustive quotes on moved depth`, () => {
    const sign = side === "buy" ? 1 : -1;
    let seed = 832751;
    const draw = (n) => {
      seed = (Math.imul(1664525, seed) + 1013904223) >>> 0;
      return Math.floor((seed / 2 ** 32) * n);
    };
    function sample(time, missing) {
      const prices = [],
        entries = [];
      for (const i of ids.keys()) {
        const absent = missing(i);
        const mid = 10000 + draw(401);
        const rows = [1, 2].map((j) => [mid + sign * j * 50, 1 + draw(4)]);
        prices.push(absent ? [] : rows.flatMap(([p, n]) => Array(n).fill(p)));
        const book = { received: time, bids: [[90, 1]], asks: [[110, 1]] };
        book[sign === 1 ? "asks" : "bids"] = rows.map(([p, n]) => [p / ticks, n / lots]);
        entries.push(absent ? { state: "offline", book: null } : { state: "open", book, seen: time });
      }
      return { prices, snapshot: pairs(entries), books: pairs(entries.map((e) => e.book)) };
    }

    const outcomes = new Set();
    for (let trial = 0; trial < 240; trial++) {
      const start = sample(1000, (i) => i > 0 && draw(5) === 0);
      const end = sample(1250, () => draw(8) === 0);
      const requested = 1 + draw(8);
      const rates = ids.map(() => (trial % 2 ? [1, 25, 100, 1000][draw(4)] : 0));
      const fees = pairs(rates);
      const quantity = requested / lots;
      const result = routeImpact(start.books, quantity, side, fees);
      const frame = { asset: "SOL", asOf: 1000, side, quantity, fees, snapshot: start.snapshot, result };
      const value = evaluateExecution(frame, end.snapshot);
      const gross = quote(start.prices, requested, [0, 0, 0], sign);
      check(value.grossSavings, gross.delta === null ? null : gross.delta / usd, "zero fees");
      verify(value, quote(start.prices, requested, rates, sign), end.prices, rates, requested, sign);
      outcomes.add(value.status);
      if (value.savings > 0) outcomes.add("gain");
      if (value.savings < 0) outcomes.add("loss");
    }
    assert.deepEqual(
      outcomes,
      new Set(["complete", "partial", "unavailable", "no-baseline", "gain", "loss"]),
    );
  });
}

test("arrival liquidity cannot replace a missing decision quote", () => {
  const frame = {
    asset: "SOL",
    asOf: 1000,
    side: "buy",
    quantity: 1,
    fees: {},
    snapshot: { coinbase: { state: "offline", book: null } },
    result: null,
  };
  const book = { bids: [[99, 2]], asks: [[100, 2]], received: 1250 };
  const value = evaluateExecution(frame, { coinbase: { state: "open", book, seen: 1250 } });
  assert.equal(value.status, "invalid");
  assert.equal(value.route, null);
  assert.equal(value.savings, null);
});
