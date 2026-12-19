"use strict";
const test = require("node:test");
const assert = require("node:assert/strict");

let trialComparison, policyCSV, quoteFrame, evaluateExecution, chooseRoute;
test.before(async () => {
  ({ trialComparison, policyCSV } = await import("../../web/router-policy-trials.mjs"));
  ({ quoteFrame } = await import("../../web/router-experiment.mjs"));
  ({ evaluateExecution } = await import("../../web/router-execution.mjs"));
  ({ chooseRoute } = await import("../../web/router-policy.mjs"));
});

function pair(choice, savings) {
  return {
    decision: { choice },
    outcome: { status: "complete", route: { complete: true }, single: { complete: true }, savings },
  };
}

test("full pairs determine comparisons while all switches count toward overrides", () => {
  const trials = [
    pair("single", -5),
    pair("single", 2),
    pair("keep", -3),
    pair("keep", 1),
    pair("single", 0),
    { decision: { choice: "single" }, outcome: { status: "unavailable", single: { complete: true } } },
    { decision: { choice: "keep" }, outcome: { status: "partial", route: { complete: true } } },
    { decision: { choice: "keep" }, outcome: { status: "no-baseline" } },
    { outcome: pair("keep", 50).outcome },
  ];
  const original = structuredClone(trials);
  assert.deepEqual(trialComparison(trials), {
    matched: 5,
    overrides: 4,
    avoided: 1,
    missed: 1,
    currentLosses: 2,
    awareLosses: 1,
    currentMean: -1,
    awareMean: -0.4,
    deltaMean: 0.6,
  });
  assert.deepEqual(trials, original);
});

test("no matches leaves means empty and a tiny change survives large shared savings", () => {
  assert.deepEqual(trialComparison([]), {
    matched: 0,
    overrides: 0,
    avoided: 0,
    missed: 0,
    currentLosses: 0,
    awareLosses: 0,
    currentMean: null,
    awareMean: null,
    deltaMean: null,
  });
  const partial = pair("single", 5);
  partial.outcome.single.complete = false;
  assert.equal(trialComparison([partial]).matched, 0);
  const result = trialComparison([pair("keep", 1e8), pair("single", -1e-10)]);
  assert.equal(result.deltaMean, 5e-11);
});

function example() {
  const delays = { coinbase: 125, kraken: 250, bitstamp: 0, bitfinex: 0 };
  const open = (price, size, seen) => ({
    state: "open",
    seen,
    book: { received: seen, asks: [[price, size]], bids: [[98, 3]] },
  });
  const snapshot = { coinbase: open(100, 1, 5000), kraken: open(102, 2, 5000) };
  const settings = {
    asset: "BTC",
    quantity: 2,
    side: "buy",
    enabled: ["coinbase", "kraken"],
    fees: { coinbase: 2.55, kraken: 0, bitstamp: 0, bitfinex: 0 },
  };
  const frame = quoteFrame(settings, snapshot, 5000);
  const history = Array.from({ length: 30 }, (_, i) => ({
    time: 125 * i,
    books: { coinbase: open(100 + (i % 2) * 5, 1, 0).book, kraken: snapshot.kraken.book },
  }));
  const decision = chooseRoute(frame, delays, history);
  const arrivals = { ...frame.snapshot, coinbase: open(105, 1, 5125) };
  return { frame, delays, decision, outcome: evaluateExecution(frame, arrivals) };
}

function rows(trials) {
  const csv = policyCSV(trials);
  assert.ok(csv.endsWith("\r\n"));
  const [header, ...data] = csv.slice(0, -2).split("\r\n");
  assert.equal(policyCSV([]), header + "\r\n");
  const keys = header.split(",");
  assert.equal(new Set(keys).size, keys.length);
  return data.map((line) => {
    const values = line.split(",");
    assert.equal(values.length, keys.length);
    return Object.fromEntries(keys.map((key, i) => [key, values[i]]));
  });
}

test("CSV records precommitted choices, per-venue settings and exact signed outcomes", () => {
  const trial = example();
  const keep = { ...trial, decision: chooseRoute(trial.frame, trial.delays, []) };
  const [row, cold] = rows([trial, keep]);
  assert.equal(row.decision_at_utc, "1970-01-01T00:00:05.000Z");
  assert.equal(row.product_id, "BTC-USD");
  assert.equal(row.baseline_exchange, "kraken");
  assert.equal(row.choice, "single");
  assert.equal(row.reason, "risk");
  assert.equal(row.risk_usd, String(trial.decision.riskUsd));
  assert.equal(row.matched, "true");
  assert.equal(row.coinbase_delay_ms, "125");
  assert.equal(row.kraken_delay_ms, "250");
  assert.equal(row.coinbase_fee_bps, "2.55");
  assert.equal(row.coinbase_current_base, "1");
  assert.equal(row.coinbase_aware_base, "0");
  assert.equal(row.kraken_aware_base, "2");
  assert.equal(row.quoted_savings_usd, "1.9745");
  assert.equal(row.current_savings_usd, "-3.026775");
  assert.equal(row.aware_savings_usd, "0");
  assert.equal(row.delta_usd, "3.026775");
  assert.equal(row.current_net_usd, "207.026775");
  assert.equal(row.aware_net_usd, "204");
  assert.equal(cold.choice, "keep");
  assert.equal(cold.reason, "cold");
  assert.equal(cold.risk_usd, "");
  assert.equal(cold.aware_savings_usd, row.current_savings_usd);
  assert.equal(cold.delta_usd, "0");
});

test("missing legs leave subtotals blank, while observed partial fills remain visible", () => {
  const trial = example();
  const arrivals = { ...trial.frame.snapshot, coinbase: { state: "offline", book: null, seen: null } };
  const missing = evaluateExecution(trial.frame, arrivals);
  const partial = structuredClone(trial.frame.snapshot);
  partial.coinbase.book.asks[0][1] = 0.5;
  const [lost, some, undecided] = rows([
    { ...trial, outcome: missing },
    { ...trial, outcome: evaluateExecution(trial.frame, partial) },
    { ...trial, decision: null },
  ]);
  assert.equal(lost.current_filled_base, "");
  assert.equal(lost.aware_filled_base, "2");
  assert.equal(lost.delta_usd, "");
  assert.equal(some.current_filled_base, "1.5");
  assert.equal(some.aware_full, "true");
  assert.equal(some.aware_savings_usd, "");
  assert.equal(undecided.choice, "");
  assert.equal(undecided.matched, "false");
  assert.equal(undecided.aware_full, "");
});

test("formula strings cannot enter the export", () => {
  for (const alter of [
    (t) => (t.decision.reason = "=1"),
    (t) => (t.frame.asset = "@BTC"),
    (t) => (t.decision.samples = "1,=1"),
    (t) => (t.outcome.status = "\t+1"),
    (t) => (t.delays.coinbase = "=1"),
  ]) {
    const trial = example();
    alter(trial);
    assert.throws(() => policyCSV([trial]));
  }
});
