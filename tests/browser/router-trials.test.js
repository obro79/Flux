"use strict";
const test = require("node:test");
const assert = require("node:assert/strict");
let summarizeTrials, trialCSV, routeImpact, evaluateExecution;
test.before(async () => {
  ({ summarizeTrials, trialCSV } = await import("../../web/router-trials.mjs"));
  ({ routeImpact } = await import("../../web/router.mjs"));
  ({ evaluateExecution } = await import("../../web/router-execution.mjs"));
});

test("summaries pair complete quotes with signed realized savings and exclude null retention", () => {
  const trials = [
    { status: "complete", savings: 8, quotedSavings: 4, change: 4, retainedPct: 200 },
    { status: "partial", quotedSavings: 100 },
    { status: "complete", savings: -2, quotedSavings: 2, change: -4, retainedPct: -100 },
    { status: "unavailable", quotedSavings: 100 },
    { status: "invalid" },
    { status: "complete", savings: 0, quotedSavings: 0, change: 0, retainedPct: null },
    { status: "no-baseline" },
  ].map((outcome) => ({ outcome }));
  const before = structuredClone(trials);
  assert.deepEqual(summarizeTrials(trials), {
    total: 7,
    complete: 3,
    partial: 1,
    unavailable: 2,
    noBaseline: 1,
    wins: 1,
    losses: 1,
    ties: 1,
    medianSavings: 0,
    p10Savings: -1.6,
    p90Savings: 6.4,
    medianChange: 0,
    medianRetainedPct: 50,
    meanSavings: 2,
    meanQuotedSavings: 2,
  });
  assert.deepEqual(trials, before);
});

test("no pairs means no estimates, including on an empty run", () => {
  for (const trials of [[], [{ outcome: { status: "partial", quotedSavings: 200 } }]]) {
    const summary = summarizeTrials(trials);
    assert.equal(summary.complete, 0);
    for (const key of [
      "meanSavings",
      "meanQuotedSavings",
      "medianChange",
      "medianRetainedPct",
      "medianSavings",
      "p10Savings",
      "p90Savings",
    ])
      assert.equal(summary[key], null);
  }
  assert.throws(() => summarizeTrials([{ outcome: { status: "complete", savings: NaN } }]));
});

function fixture(missing = false) {
  const open = (book, seen) => ({ state: "open", book, seen });
  const offline = { state: "offline", book: null, seen: null };
  const coinbase = {
    asks: [
      [100, 1],
      [115, 1],
    ],
    bids: [[99, 1]],
    received: 900,
  };
  const kraken = { asks: [[102, 2]], bids: [[98, 1]], received: 950 };
  const snapshot = {
    coinbase: open(coinbase, 980),
    kraken: open(kraken, 995),
    bitstamp: offline,
    bitfinex: offline,
  };
  const fees = { coinbase: 0, kraken: 0, bitstamp: 0, bitfinex: 0 };
  const result = routeImpact({ coinbase, kraken }, 2, "buy");
  const frame = { asOf: 1000, asset: "BTC", side: "buy", quantity: 2, snapshot, fees, result };
  const delays = { coinbase: 250, kraken: 500, bitstamp: 0, bitfinex: 200 };
  const arrivals = {
    ...snapshot,
    coinbase: missing ? offline : open({ ...coinbase, asks: [[105, 1]], received: 1200 }, 1250),
  };
  const outcome = evaluateExecution(frame, arrivals);
  return { frame, delays, arrivals, outcome };
}

test("one CSV row per trial preserves decision and arrival data, signed losses and missing fills", () => {
  const trials = [fixture(), fixture(true)];
  trials[0].frame.fees.bitstamp = 2.55; // Offline venue, independent of execution math.
  const before = structuredClone(trials);
  const csv = trialCSV(trials);
  assert.equal(csv, trialCSV(trials));
  assert.deepEqual(trials, before);
  const [header, first, second, end] = csv.split("\r\n");
  assert.equal(trialCSV([]), header + "\r\n");
  assert.equal(end, "");
  const keys = header.split(",");
  assert.equal(new Set(keys).size, keys.length);
  const [row, missing] = [first, second].map((line) => {
    const cells = line.split(",");
    assert.equal(cells.length, keys.length);
    return Object.fromEntries(keys.map((key, i) => [key, cells[i]]));
  });
  assert.equal(row.status, "complete");
  assert.equal(row.decision_at_utc, "1970-01-01T00:00:01.000Z");
  assert.equal(row.coinbase_target_at_utc, "1970-01-01T00:00:01.250Z");
  assert.equal(row.kraken_target_at_utc, "1970-01-01T00:00:01.500Z");
  assert.doesNotMatch(header, /changed_at_utc/);
  assert.equal(row.coinbase_decision_seen_at_utc, "1970-01-01T00:00:00.980Z");
  assert.equal(row.coinbase_arrival_seen_at_utc, row.coinbase_target_at_utc);
  assert.equal(row.coinbase_bids_change, "unchanged");
  assert.equal(row.coinbase_asks_change, "level-count");
  assert.equal(missing.coinbase_bids_change, "unavailable");
  assert.equal(missing.coinbase_asks_change, "unavailable");
  assert.equal(row.coinbase_decision_best_usd, "100");
  assert.equal(row.coinbase_arrival_best_usd, "105");
  assert.equal(row.coinbase_allocated_base, "1");
  assert.equal(row.coinbase_filled_base, "1");
  assert.equal(row.bitstamp_fee_bps, "2.55");
  assert.equal(row.baseline_exchange, "kraken");
  assert.equal(row.quoted_savings_usd, "2");
  assert.equal(row.savings_usd, "-3");
  assert.equal(row.retained_pct, "-150");
  assert.equal(row.slippage_usd, "5");
  assert.equal(row.change_usd, "-5");
  assert.equal(row.route_net_usd, "207");
  assert.equal(missing.status, "unavailable");
  assert.equal(missing.savings_usd, "");
  assert.equal(missing.coinbase_filled_base, "");
  assert.equal(missing.kraken_filled_base, "1");
  assert.equal(missing.quoted_route_net_usd, "202");
  assert.equal(missing.single_net_usd, "204");
  for (const key of ["route_filled_base", "route_fee_usd", "route_net_usd", "route_net_vwap_usd"])
    assert.equal(missing[key], "", key);
});

test("a visible partial arrival keeps known route totals", () => {
  const trial = fixture();
  trial.arrivals.coinbase.book.asks = [[105, 0.5]];
  trial.outcome = evaluateExecution(trial.frame, trial.arrivals);
  const [header, data] = trialCSV([trial]).split("\r\n");
  const cells = data.split(",");
  const row = Object.fromEntries(header.split(",").map((key, i) => [key, cells[i]]));
  assert.equal(row.status, "partial");
  assert.equal(row.coinbase_filled_base, "0.5");
  assert.equal(row.route_filled_base, "1.5");
  assert.equal(row.route_fee_usd, "0");
  assert.equal(row.route_net_usd, "154.5");
  assert.equal(row.route_net_vwap_usd, "103");
});

test("a refresh alone leaves both sides unchanged and deeper levels contribute to the comparison", () => {
  for (const [bid, ask, bidsChange, asksChange] of [
    [[99, 1], [115, 1], "unchanged", "unchanged"],
    [[99, 2], [116, 1], "size", "price"],
    [[98, 1], [115, 2], "price", "size"],
  ]) {
    const trial = fixture();
    trial.arrivals.coinbase.book = { received: 1250, bids: [bid], asks: [[100, 1], ask] };
    trial.outcome = evaluateExecution(trial.frame, trial.arrivals);
    const [header, data] = trialCSV([trial]).split("\r\n");
    const keys = header.split(",");
    const cells = data.split(",");
    assert.equal(cells[keys.indexOf("coinbase_bids_change")], bidsChange);
    assert.equal(cells[keys.indexOf("coinbase_asks_change")], asksChange);
  }
});

test("rejects formulas, malformed numbers, invalid fees and future observations", () => {
  for (const alter of [
    (x) => (x.frame.asset = "@BTC"),
    (x) => (x.frame.side = "sell,=1"),
    (x) => (x.frame.quantity = 0),
    (x) => (x.frame.fees.coinbase = 1.001),
    (x) => (x.frame.fees.coinbase = 1001),
    (x) => (x.outcome.status = "=1"),
    (x) => (x.outcome.baseline = "constructor"),
    (x) => (x.outcome.slippage = "-1+1"),
    (x) => (x.outcome.legs.kraken.filled = Infinity),
    (x) => (x.arrivals.coinbase.state = "\t+1"),
    (x) => (x.arrivals.coinbase.book.received = 1251),
    (x) => (x.arrivals.coinbase.seen = 1251),
    (x) => (x.delays.kraken = -1),
    (x) => (x.delays.kraken = 2.5),
  ]) {
    const trial = fixture();
    alter(trial);
    assert.throws(() => trialCSV([trial]), Error, String(alter));
  }
});
