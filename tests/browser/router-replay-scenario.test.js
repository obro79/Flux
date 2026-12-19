"use strict";
const test = require("node:test");
const assert = require("node:assert/strict");
const { readFileSync } = require("node:fs");
const { join } = require("node:path");

let simulateScenario, isSweep, executionReceipt, verifyReceipt, replayTrial, trialCSV, recorded, settings;
test.before(async () => {
  ({ simulateScenario, isSweep } = await import("../../web/router-replay-scenario.mjs"));
  ({ executionReceipt, verifyReceipt, replayTrial } = await import("../../web/router-receipt.mjs"));
  ({ trialCSV } = await import("../../web/router-trials.mjs"));
  recorded = verifyReceipt(readFileSync(join(__dirname, "../../web/router-example.json"), "utf8"));
  const { fees } = recorded[0].frame;
  settings = {
    fees,
    enabled: Object.keys(fees),
    delays: { coinbase: 250, kraken: 500, bitstamp: 1000, bitfinex: 100 },
  };
});

function roundTrip(trial) {
  const text = executionReceipt([trial]);
  assert.ok(!Object.hasOwn(JSON.parse(text).trials[0], "elapsedMs"));
  const replayed = verifyReceipt(text);
  assert.equal(trialCSV(replayed), trialCSV([trial]));
  assert.deepEqual(replayed[0].outcome, trial.outcome);
}

test("a mixed delay BTC replay selects only the requested books and preserves the loss", () => {
  assert.equal(isSweep(recorded), true);
  const before = structuredClone(recorded);
  const trial = simulateScenario(recorded, settings);
  assert.deepEqual(recorded, before);
  assert.ok(!Object.hasOwn(trial, "elapsedMs"));
  for (const [venue, delay] of Object.entries(settings.delays)) {
    const sample = recorded.find((t) => t.delays[venue] === delay);
    assert.deepEqual(trial.arrivals[venue], sample.arrivals[venue]);
  }
  assert.deepEqual(trial.frame.result, recorded[0].frame.result);
  assert.equal(trial.outcome.quotedSavings, 22.79759183874482);
  assert.equal(trial.outcome.savings, -53.77452718646088);
  assert.equal(trial.outcome.baseline, "bitfinex");
  roundTrip(trial);
});

test("fee and venue changes replan once at the original quote irrespective of delays", () => {
  const options = {
    ...settings,
    enabled: ["coinbase", "kraken"],
    fees: { ...settings.fees, coinbase: 0.29, kraken: 0 },
  };
  const trial = simulateScenario(recorded, options);
  const instant = simulateScenario(recorded, { ...options, delays: recorded[0].delays });
  assert.deepEqual(trial.frame, instant.frame);
  assert.notDeepEqual(trial.frame.result.allocations, recorded[0].frame.result.allocations);
  assert.equal(instant.outcome.savings, trial.outcome.quotedSavings);
  for (const venue of ["bitstamp", "bitfinex"]) {
    assert.equal(trial.frame.snapshot[venue].state, "excluded");
    assert.equal(trial.arrivals[venue].book, null);
    assert.ok(!Object.hasOwn(trial.frame.result.allocations, venue));
  }
  roundTrip(trial);
});

test("a missing arrival stays missing, with no substitution from an earlier horizon", () => {
  const sweep = recorded.map(({ frame, arrivals, delays, elapsedMs }) => {
    const next = { ...arrivals };
    if (delays.bitstamp >= 1000) next.bitstamp = { state: "offline", seen: frame.asOf + 900, book: null };
    return replayTrial({ ...frame, arrivals: next, delays, elapsedMs });
  });
  const verified = verifyReceipt(executionReceipt(sweep));
  const trial = simulateScenario(verified, settings);
  assert.equal(trial.outcome.status, "unavailable");
  assert.equal(trial.outcome.savings, null);
  assert.equal(trial.outcome.legs.bitstamp, null);
  assert.deepEqual(trial.frame.result.allocations, recorded[0].frame.result.allocations);
  roundTrip(trial);
});

test("venue eligibility is determined at decision time", () => {
  const sweep = recorded.map(({ frame, arrivals, delays, elapsedMs }) => {
    const offline = { state: "offline", seen: null, book: null };
    return replayTrial({
      ...frame,
      snapshot: { ...frame.snapshot, kraken: offline },
      arrivals: { ...arrivals, kraken: offline },
      delays,
      elapsedMs,
    });
  });
  const verified = verifyReceipt(executionReceipt(sweep));
  assert.throws(() => simulateScenario(verified, settings), /open at the decision/);
  roundTrip(simulateScenario(verified, { ...settings, enabled: ["coinbase", "bitstamp"] }));
});

test("unmatched schedules, seeds, unsupported rates and unobserved delays are rejected", () => {
  assert.equal(isSweep(null), false);
  assert.equal(isSweep(recorded.slice(1)), false);
  for (const change of [
    (row) => row.delays.kraken++,
    (row) => row.frame.asOf++,
    (row) => row.frame.snapshot.kraken.book.asks[0][1]++,
    (row) => row.frame.fees.coinbase++,
    (row) => row.elapsedMs++,
  ]) {
    const trials = structuredClone(recorded);
    change(trials[3]);
    assert.equal(isSweep(trials), false);
    assert.throws(() => simulateScenario(trials, settings), /sweep/);
  }
  for (const override of [
    { fees: { ...settings.fees, coinbase: 1.123 } },
    { fees: null },
    { delays: { ...settings.delays, coinbase: 251 } },
    { delays: { bitstamp: 500 } },
    { enabled: ["kraken"] },
    { enabled: ["kraken", "kraken"] },
    { enabled: ["kraken", "unknown"] },
  ])
    assert.throws(() => simulateScenario(recorded, { ...settings, ...override }));
});
