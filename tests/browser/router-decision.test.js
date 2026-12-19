"use strict";
const { test } = require("node:test");
const assert = require("node:assert/strict");

const frame = (quote, riskUsd) => ({
  asset: "BTC",
  fees: {},
  aware: true,
  priceQuote: quote,
  decision: { reason: quote > riskUsd ? "edge" : "risk", riskUsd },
  result: {
    route: { complete: true },
    baseline: "kraken",
    allocations: quote > riskUsd ? { coinbase: 1, kraken: 1 } : { kraken: 2 },
    singles: { kraken: {}, coinbase: {} },
  },
});

test("a decision explains the gap even when both estimates round to the same cents", async () => {
  const { decisionText, decisionSummary } = await import("../../web/router-decision.mjs");
  const split = frame(0.0040730684016, 0.0031604);
  assert.match(decisionText(split), /exceed.+\$0\.00091/);
  assert.match(decisionSummary(split).reason, /\$0\.00091/);
  assert.match(decisionText(frame(0.08, 0.08)), /exactly matches/);
  assert.match(decisionText(frame(0, 0)), /same price/);
  assert.match(decisionSummary(frame(2, 2.0000003)).reason, /<\$0\.00001/);
  assert.doesNotMatch(decisionText(frame(0, 1)), /save.+\$0\.00/);
});

test("a real unfilled remainder never displays zero and frozen history never promises to update", async () => {
  const { decisionText, decisionSummary } = await import("../../web/router-decision.mjs");
  const partial = frame(0.5, 0.1);
  partial.result.route = { complete: false, filled: 0.999999999, remaining: 1e-9 };
  assert.match(decisionSummary(partial).reason, /^<0\.00000001 BTC unfilled/);
  const held = { ...frame(0.5, 0.1), decision: { reason: "cold", samples: 4 }, held: true, delays: {} };
  assert.equal(decisionSummary(held).reason, "Quote only · 4/16 at freeze");
  assert.equal(decisionSummary({ ...held, held: false }).reason, "Quote only · 4/16 history windows");
  assert.match(
    decisionSummary({ ...held, decision: { reason: "cold", samples: 17 } }).reason,
    /Gaps at freeze/,
  );
  assert.match(decisionText(held), /Resume/);
});
