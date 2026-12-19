"use strict";
const { before, test } = require("node:test");
const assert = require("node:assert/strict");

let replayFinding, perVenue;
before(async () => {
  ({ replayFinding } = await import("../../web/router-comparison.mjs"));
  ({ perVenue } = await import("../../web/router-settings.mjs"));
});

function trial() {
  return {
    frame: {
      snapshot: perVenue(id => ({ state: id === "bitstamp" ? "excluded" : "open" })),
      result: { allocations: { coinbase: 0.99999, kraken: 0.00001 } },
      quantity: 1,
    },
    delays: perVenue(id => id === "bitstamp" ? 2000 : 250),
    decision: { choice: "single" },
    outcome: {
      status: "complete",
      route: { complete: true },
      single: { complete: true },
      baseline: "coinbase",
      savings: -0.75,
    },
  };
}

test("headline uses included delays and preserves nonzero small legs", () => {
  const result = replayFinding(trial());
  assert.equal(result.headline, "250 ms · Coinbase alone avoided a $0.75 loss");
  assert.equal(result.split, "Quote only · >99.9% Coinbase + <0.1% Kraken");
});

test("the kept route, a missed gain and an incomplete comparison are distinct", () => {
  const t = trial();
  t.delays.kraken = 500;
  t.outcome.savings = 2.75;
  assert.equal(replayFinding(t).headline, "Mixed delays · Coinbase alone missed a $2.75 gain");
  t.decision.choice = "keep";
  assert.equal(replayFinding(t).headline, "Mixed delays · Both strategies saved $2.75 vs Coinbase");
  t.outcome.status = "partial";
  t.frame.result.allocations = {};
  assert.deepEqual(replayFinding(t), {headline: "Mixed delays · No complete comparison", split: ""});
});
