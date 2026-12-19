"use strict";
const test = require("node:test");
const assert = require("node:assert/strict");

let chooseRoute, scoreChoice, planBatch, gradeBatch, quoteFrame, evaluateExecution, perVenue;
test.before(async () => {
  ({ chooseRoute, scoreChoice } = await import("../../web/router-policy.mjs"));
  ({ planBatch, gradeBatch } = await import("../../web/policy-experiment.mjs"));
  ({ quoteFrame } = await import("../../web/router-experiment.mjs"));
  ({ evaluateExecution } = await import("../../web/router-execution.mjs"));
  ({ perVenue } = await import("../../web/router-settings.mjs"));
});

const asOf = 1_700_000_000_000;
const book = (bid, ask, size = 1000) => ({
  bids: [[bid, size]],
  asks: [[ask, size]],
  received: asOf,
});
const open = (book) => ({ state: "open", seen: asOf, book });
const missing = { state: "offline", seen: null, book: null };
const source = () => ({
  coinbase: open(book(100, 102, 1)),
  kraken: open(book(97, 105)),
  bitstamp: open(book(96, 106)),
  bitfinex: open(book(98, 104)),
});
const delays = (ms) => perVenue(() => ms);
function quote(side, quantity = 3, snapshot = source()) {
  return quoteFrame(
    { asset: "BTC", side, quantity, fees: perVenue(() => 0), enabled: Object.keys(snapshot) },
    snapshot,
    asOf,
  );
}

function history(move) {
  return Array.from({ length: 41 }, (_, i) => {
    const time = asOf - (40 - i) * 125;
    const snapshot = source();
    snapshot.coinbase = open(book(100 - move * i, 102 + move * i, 1));
    return { time, books: perVenue((id) => ({ ...snapshot[id].book, received: time })) };
  });
}

for (const side of ["buy", "sell"]) {
  test(`${side} switches on a decimal tie or loss and keeps even a tiny positive edge`, () => {
    // A float subtraction of adjacent prices can turn an eight-cent move
    // into 0.0799999999999983. A blanket tolerance would hide a real win.
    const buy = side === "buy";
    const ladder = (price, size) => (buy ? book(90, price, size) : book(price, 110, size));
    for (const [edge, expected] of [
      [0.07999999999998, "single"],
      [0.08, "single"],
      [0.08000000000001, "keep"],
    ]) {
      const baseline = ladder(buy ? 100 + edge : 100 - edge, 2);
      const snapshot = { coinbase: open(baseline), kraken: open(ladder(100, 1)) };
      const frame = quote(side, 2, snapshot);
      const past = Array.from({ length: 21 }, (_, i) => ({
        time: asOf + (i - 20) * 125,
        books: { coinbase: baseline, kraken: ladder((10000 + (i - 20) * (buy ? 8 : -8)) / 100, 1) },
      }));
      const decision = chooseRoute(frame, delays(125), past);
      assert.equal(frame.result.savings, edge);
      assert.equal(decision.riskUsd, 0.08);
      assert.equal(decision.choice, expected);
    }
  });

  test(`${side} compares the quoted edge with past downside and holds the choice through reversal`, () => {
    const frame = quote(side);
    assert.equal(frame.result.baseline, "bitfinex");
    assert.equal(frame.result.savings, 2);
    const adverse = chooseRoute(frame, delays(250), history(2));
    assert.deepEqual(adverse, { choice: "single", reason: "risk", riskUsd: 4, samples: 39, attempts: 39 });
    assert.equal(chooseRoute(frame, delays(250), history(1)).choice, "single");
    const flat = chooseRoute(frame, delays(250), history(0));
    assert.equal(flat.choice, "keep");
    assert.equal(flat.reason, "edge");
    assert.equal(flat.riskUsd, 0);

    // A beneficial move after choosing the single still earns zero relative
    // to that benchmark. A later loss cannot undo a keep decision either.
    const better = evaluateExecution(frame, { ...source(), coinbase: open(book(101, 101.5)) });
    const worse = evaluateExecution(frame, { ...source(), coinbase: open(book(90, 110)) });
    assert.ok(better.savings > 0);
    assert.equal(scoreChoice(adverse, better).awareSavings, 0);
    assert.equal(scoreChoice(flat, worse).awareSavings, side === "buy" ? -6 : -8);
  });
}

test("zero and mixed horizons use only involved venues and never borrow future observations", () => {
  const frame = quote("buy");
  const immediate = chooseRoute(frame, { ...delays(1000), coinbase: 0, bitfinex: 0 }, []);
  assert.deepEqual(immediate, { choice: "keep", reason: "edge", riskUsd: 0, samples: 0, attempts: 0 });
  const mixed = { ...delays(0), coinbase: 250 };
  const past = history(2);
  const decision = chooseRoute(frame, mixed, past);
  assert.equal(decision.riskUsd, 4);
  assert.equal(chooseRoute(frame, { ...delays(0), bitfinex: 250 }, past).riskUsd, 0);
  const future = history(0).map(({ time, books }) => ({ time: time + 6000, books }));
  assert.deepEqual(chooseRoute(frame, mixed, past.concat(future)), decision);
  const cold = chooseRoute(frame, mixed, past.slice(-10).concat(future));
  assert.deepEqual(cold, { choice: "keep", reason: "cold", riskUsd: null, samples: 8, attempts: 8 });
});

test("a single leg, capacity-only split and partial quote stay on the original route", () => {
  const snapshot = source();
  for (const entry of Object.values(snapshot)) {
    entry.book.bids[0][1] = 1;
    entry.book.asks[0][1] = 1;
  }
  for (const [quantity, reason] of [[1, "single"], [3, "capacity"], [5, "partial"]]) {
    const frame = quote("buy", quantity, snapshot);
    const decision = chooseRoute(frame, delays(250), history(2));
    assert.deepEqual(decision, { choice: "keep", reason, riskUsd: null, samples: 0, attempts: 0 });
  }
});

test("incomplete comparisons preserve separate fill flags without inventing savings", () => {
  const frame = quote("buy");
  const adverse = chooseRoute(frame, delays(250), history(2));
  const keep = chooseRoute(frame, delays(250), history(0));
  const gap = evaluateExecution(frame, { ...source(), coinbase: missing });
  assert.deepEqual(scoreChoice(adverse, gap), {
    currentFull: false, singleFull: true, awareFull: true, currentSavings: null, awareSavings: null,
  });
  assert.equal(scoreChoice(keep, gap).awareFull, false);
  const shallow = evaluateExecution(frame, { ...source(), bitfinex: open(book(98, 104, 2)) });
  assert.deepEqual(scoreChoice(adverse, shallow), {
    currentFull: true, singleFull: false, awareFull: false, currentSavings: null, awareSavings: null,
  });
  assert.equal(scoreChoice(keep, shallow).awareFull, true);
});

test("one median midpoint sizes the full 16-cell grid across both fee tiers and directions", () => {
  for (const [asset, scale] of [["BTC", 500], ["DOGE", 0.001]]) {
    const snapshot = source();
    for (const [id, mid] of Object.entries({ coinbase: 500, kraken: 106, bitstamp: 90, bitfinex: 100 }))
      snapshot[id] = open(book((mid - 1) * scale, (mid + 1) * scale, 1e7));
    const plans = planBatch(asset, snapshot, asOf, []);
    assert.equal(plans.length, 16);
    for (const usd of [10000, 50000]) {
      for (const side of ["buy", "sell"]) {
        for (const profile of ["entry", "active"]) {
          for (const delay of [250, 1000]) {
            const matches = plans.filter((plan) =>
              plan.usd === usd && plan.frame.side === side && plan.profile === profile && plan.delay === delay);
            assert.equal(matches.length, 1);
            const { frame } = matches[0];
            assert.equal(frame.asset, asset);
            assert.equal(frame.asOf, asOf);
            assert.equal(frame.quantity, Number((usd / (103 * scale)).toFixed(8)));
            assert.equal(frame.fees.coinbase, profile === "entry" ? 60 : 18);
          }
        }
      }
    }
  }
});

test("batch grading matches exact deadlines despite reversed delivery and an unavailable leg", () => {
  const plans = planBatch("BTC", source(), asOf, history(2));
  const before = structuredClone(plans);
  const early = { delays: delays(250), arrivals: { ...source(), coinbase: open(book(101, 101.5)) } };
  const late = { delays: delays(1000), arrivals: { ...source(), coinbase: missing } };
  const rows = gradeBatch(plans, [late, early]);
  assert.deepEqual(plans, before);
  assert.equal(rows.length, 16);
  for (const row of rows) {
    assert.equal(row.choice, "single");
    assert.equal(row.baseline, "bitfinex");
    assert.equal(row.singleFull, true);
    assert.equal(row.awareFull, true);
    if (row.delay === 250) {
      assert.equal(row.status, "complete");
      assert.ok(row.currentSavings > row.quote);
      assert.equal(row.awareSavings, 0);
    } else {
      assert.equal(row.status, "unavailable");
      assert.equal(row.currentFull, false);
      assert.equal(row.currentSavings, null);
      assert.equal(row.awareSavings, null);
    }
  }
  assert.throws(() => gradeBatch(plans, [early]), /Incomplete/);
  assert.throws(() => gradeBatch(plans, [early, { ...late, delays: { ...late.delays, kraken: 250 } }]), /Mismatched/);
});

test("batch grading rejects duplicate deadlines even when both required samples are present", () => {
  const plans = planBatch("BTC", source(), asOf, []);
  const early = { delays: delays(250), arrivals: source() };
  const late = { delays: delays(1000), arrivals: source() };
  const duplicate = { delays: delays(250), arrivals: { ...source(), coinbase: missing } };
  assert.throws(() => gradeBatch(plans, [early, late, duplicate]), /Duplicate/);
});
