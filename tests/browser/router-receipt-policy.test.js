"use strict";
const test = require("node:test");
const assert = require("node:assert/strict");
const { readFileSync } = require("node:fs");
const { join } = require("node:path");

let executionReceipt, verifyReceipt, quoteFrame, horizons, evaluateExecution, chooseRoute;
let trialCSV, policyCSV, trialComparison;
test.before(async () => {
  ({ executionReceipt, verifyReceipt } = await import("../../web/router-receipt.mjs"));
  ({ quoteFrame, horizons } = await import("../../web/router-experiment.mjs"));
  ({ evaluateExecution } = await import("../../web/router-execution.mjs"));
  ({ chooseRoute } = await import("../../web/router-policy.mjs"));
  ({ trialCSV } = await import("../../web/router-trials.mjs"));
  ({ policyCSV, trialComparison } = await import("../../web/router-policy-trials.mjs"));
});

const start = 1700000000000;
const map = (v) => ({ coinbase: v, kraken: v, bitstamp: v, bitfinex: v });

// The first unit saves $1 at Coinbase. Each 125 ms historical move costs
// that leg $2 relative to Kraken. Only Kraken can fill all three units.
function trial({ side = "buy", asOf = start, count = 40, delay = 125, elapsedMs = delay } = {}) {
  const sign = side === "buy" ? 1 : -1;
  const book = (price, qty, received) => ({
    received,
    bids: [[side === "buy" ? price - 1 : price, qty]],
    asks: [[side === "buy" ? price : price + 1, qty]],
  });
  const open = (book) => ({ state: "open", book, seen: book.received });
  const source = {
    coinbase: open(book(100, 1, asOf)),
    kraken: open(book(100 + sign, 3, asOf)),
    bitstamp: { state: "connecting", book: null, seen: null },
    bitfinex: open(book(100 - sign, 5, asOf)),
  };
  const enabled = ["coinbase", "kraken", "bitstamp"];
  const frame = quoteFrame({ asset: "ETH", side, quantity: 3, fees: map(0), enabled }, source, asOf);
  const history = Array.from({ length: count }, (_, i) => {
    const time = asOf - (count - i) * 125;
    const books = {
      coinbase: book(100 - sign * 2 * (count - i), 1, time),
      kraken: book(100 + sign, 3, time),
      bitstamp: null,
      bitfinex: book(100 - sign, 5, time),
    };
    return { time, books };
  });
  const delays = map(delay);
  const decision = chooseRoute(frame, delays, history);
  const arrivals = { ...frame.snapshot };
  if (delay) arrivals.coinbase = open(book(100 + 3 * sign, 1, asOf + delay));
  const outcome = evaluateExecution(frame, arrivals);
  return { frame, history, delays, decision, arrivals, elapsedMs, outcome };
}

function roundTrip(trials) {
  const text = executionReceipt(trials);
  const data = JSON.parse(text);
  assert.equal(data.format, "flux-execution-v2");
  assert.equal(data.expectedCSV, trialCSV(trials));
  assert.equal(data.expectedPolicyCSV, policyCSV(trials));
  const replay = verifyReceipt(text);
  assert.equal(trialCSV(replay), data.expectedCSV);
  assert.equal(policyCSV(replay), data.expectedPolicyCSV);
  assert.equal(replay.length, trials.length);
  for (const [i, row] of replay.entries()) {
    assert.deepEqual(row.decision, trials[i].decision);
    assert.deepEqual(row.history.map((s) => s.time), trials[i].history.map((s) => s.time));
    assert.deepEqual(chooseRoute(row.frame, row.delays, row.history), row.decision);
  }
  assert.equal(executionReceipt(replay), text);
  return replay;
}

test("the saved v1 example still re-encodes byte for byte without inventing a policy", () => {
  const text = readFileSync(join(__dirname, "../../web/router-example.json"), "utf8").trim();
  const replay = verifyReceipt(text);
  assert.equal(JSON.parse(text).format, "flux-execution-v1");
  assert.ok(replay.every((row) => row.history === undefined && row.decision === undefined));
  assert.equal(executionReceipt(replay), text);
});

for (const side of ["buy", "sell"]) {
  test(side + " replay distinguishes a risk switch from a cold start on the same prices", () => {
    const [warm, cold] = roundTrip([trial({ side }), trial({ side, count: 0, asOf: start + 30000 })]);
    assert.equal(warm.frame.snapshot.bitfinex.state, "excluded");
    assert.equal(warm.frame.result.baseline, "kraken");
    assert.equal(warm.frame.result.savings, 1);
    assert.equal(warm.outcome.savings, -2);
    assert.equal(warm.decision.reason, "risk");
    assert.equal(warm.decision.riskUsd, 2);
    assert.equal(cold.decision.reason, "cold");
    assert.equal(cold.outcome.savings, -2);
    const summary = trialComparison([warm, cold]);
    assert.equal(summary.avoided, 1);
    assert.equal(summary.deltaMean, 1);
  });
}

test("one decision history supports the full delay sweep and the zero-delay quote", () => {
  const rows = roundTrip(horizons.map((delay) => trial({ delay, elapsedMs: horizons.at(-1) })));
  assert.equal(rows[0].decision.reason, "edge");
  assert.equal(rows[0].outcome.savings, 1);
  assert.equal(rows.at(-1).decision.reason, "risk");
  // Even a leg with no delay must share the other horizons' evidence.
  rows[0].history = [];
  assert.throws(() => executionReceipt(rows));
});

test("a full batch preserves each trial's history and policy", () => {
  const rows = Array.from({ length: 30 }, (_, i) => trial({ asOf: start + i * 30000, count: i + 1 }));
  const replay = roundTrip(rows);
  assert.equal(trialComparison(replay).avoided, 14);
});

test("incomplete policy evidence cannot silently become a quote-only receipt", () => {
  const { history, decision, ...legacy } = trial();
  for (const rows of [[{ ...legacy, history }], [{ ...legacy, decision }], [legacy, trial()], [trial(), legacy]])
    assert.throws(() => executionReceipt(rows));
  assert.equal(executionReceipt([trial()], { quoteOnly: true }), executionReceipt([legacy]));
});

test("rejects impossible history even when a zero delay makes the risk estimate independent of it", () => {
  for (const alter of [
    (rows) => (rows.at(-1).time = start + 1),
    (rows) => (rows[0].time = start - 25001),
    (rows) => (rows[1].time = rows[0].time),
    (rows) => rows.reverse(),
    (rows) => rows.splice(0, rows.length, ...Array.from({ length: 206 }, (_, i) => ({
      time: start - 206 + i,
      books: map(null),
    }))),
    (rows) => (rows[0].books.coinbase.received = rows[0].time + 1),
    (rows) => (rows[0].books.coinbase.asks[0][1] = -1),
    (rows) => rows[0].books.coinbase.asks.push([1, 1]),
  ]) {
    const row = trial({ delay: 0 });
    alter(row.history);
    assert.throws(() => executionReceipt([row]), String(alter));
  }
});

test("neither edited policy results nor substituted valid history pass verification", () => {
  const row = trial();
  const text = executionReceipt([row]);
  const edited = JSON.parse(text);
  edited.expectedPolicyCSV = edited.expectedPolicyCSV.replace(",risk,", ",edge,");
  assert.notEqual(edited.expectedPolicyCSV, policyCSV([row]));
  assert.throws(() => verifyReceipt(JSON.stringify(edited)));

  const swapped = JSON.parse(text);
  swapped.histories = JSON.parse(executionReceipt([trial({ count: 0 })])).histories;
  assert.throws(() => verifyReceipt(JSON.stringify(swapped)));

  // Shift every historical ask by the same amount. All moves and both
  // CSVs stay identical, so only checking the evidence can detect this.
  const shifted = trial();
  for (const sample of shifted.history) sample.books.coinbase.asks[0][0]++;
  const altered = JSON.parse(executionReceipt([shifted]));
  const original = JSON.parse(text);
  assert.equal(altered.expectedCSV, original.expectedCSV);
  assert.equal(altered.expectedPolicyCSV, original.expectedPolicyCSV);
  assert.notDeepEqual(altered.histories, original.histories);
  altered.checksum = original.checksum;
  assert.throws(() => verifyReceipt(JSON.stringify(altered)));

  row.decision.riskUsd = 42;
  assert.throws(() => executionReceipt([row]));
});
