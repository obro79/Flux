"use strict";
const test = require("node:test");
const assert = require("node:assert/strict");

let splitRisk, routeImpact;
test.before(async () => {
  ({ splitRisk } = await import("../../web/router-risk.mjs"));
  ({ routeImpact } = await import("../../web/router.mjs"));
});

const asOf = 100000;
const delays = { coinbase: 125, kraken: 125 };
const fees = { coinbase: 0.29, kraken: 1.25 };
const book = (price, size = 5) => ({ bids: [[price - 1, size]], asks: [[price, size]] });
const quote = (side = "buy", rates = {}) => {
  const books = { coinbase: book(side === "buy" ? 99 : 105, 1), kraken: book(102, 3) };
  const result = routeImpact(books, 3, side, rates);
  assert.deepEqual(result.allocations, { coinbase: 1, kraken: 2 });
  return { asOf, quantity: 3, side, fees: rates, result };
};
function samples(count, build, step = 125) {
  return Array.from({ length: count }, (_, i) => ({
    time: asOf - (count - 1 - i) * step,
    books: build(i),
  }));
}
const close = (actual, expected) => assert.ok(Math.abs(actual - expected) < 1e-9, `${actual} vs ${expected}`);

test("mixed deadlines move only the allocated lots and the baseline's marginal depth", () => {
  const history = samples(25, (i) => ({
    coinbase: book(100 + 4 * i),
    kraken: {
      bids: [[80, 3]],
      asks: [[100 + 2 * i, 2], [200 + i, 1]],
    },
  }));
  const estimate = splitRisk(quote("buy", fees), { coinbase: 250, kraken: 125 }, history);
  assert.equal(estimate.samples, 23);
  assert.equal(estimate.attempts, 23);
  const expected = 8 * 1.000029 - 1.000125;
  close(estimate.riskUsd, expected);
  close(estimate.p20, -expected);
  close(estimate.median, -expected);
});

test("sells use bids net of fees, buys reverse the movement sign", () => {
  const history = samples(30, (i) => ({
    coinbase: { bids: [[100 - i, 1]], asks: [[150 - i, 1]] },
    kraken: book(102),
  }));
  const sell = splitRisk(quote("sell", fees), delays, history);
  close(sell.riskUsd, 0.999971);
  assert.equal(splitRisk(quote(), delays, history).riskUsd, 0);
});

test("linear quantiles include losses and improvements, ignoring stale and future rows", () => {
  const history = samples(18, (i) => ({ coinbase: book(100 + i * i), kraken: book(102) }));
  const result = splitRisk(quote(), delays, history);
  assert.equal(result.samples, 17);
  close(result.p20, -26.6);
  assert.equal(result.median, -17);
  const outside = (time) => ({ time, books: { coinbase: book(999999), kraken: book(2) } });
  assert.deepEqual(splitRisk(quote(), delays, [outside(asOf - 25001), ...history, outside(asOf + 1)]), result);
});

test("delay ties use the earlier endpoint and short delays scale the first positive interval", () => {
  const history = samples(30, (i) => ({ coinbase: book(100 + 2 * i), kraken: book(102 + i) }), 100);
  const risk = (ms) => splitRisk(quote(), { coinbase: ms, kraken: 0 }, history).riskUsd;
  assert.equal(risk(150), 2);
  assert.equal(risk(151), 4);
  assert.equal(risk(25), 1);
});

test("missing and insufficient depth count against the coverage requirement", () => {
  const estimate = (good) => splitRisk(quote(), delays, samples(31, (i) => ({
    coinbase: i <= good ? book(100 + i) : null,
    kraken: book(102, i <= good ? 3 : 2),
  })));
  const enough = estimate(18);
  assert.equal(enough.attempts, 30);
  assert.equal(enough.samples, 18);
  assert.equal(enough.riskUsd, 1);
  assert.deepEqual(estimate(17), { attempts: 30, samples: 17, riskUsd: null, p20: null, median: null });
  const shallow = samples(21, () => ({ coinbase: book(100), kraken: book(102, 2) }));
  assert.equal(splitRisk(quote(), delays, shallow).samples, 0);
  const short = samples(16, () => ({ coinbase: book(100), kraken: book(102) }));
  assert.equal(splitRisk(quote(), delays, short).riskUsd, null);
});

test("no history, zero delay, single venue and missing baseline are explicit", () => {
  const frame = quote();
  assert.equal(splitRisk(frame, delays, []).riskUsd, null);
  assert.equal(splitRisk(frame, { coinbase: 0, kraken: 0 }, []).riskUsd, 0);
  frame.result.allocations = { kraken: 3 };
  assert.equal(splitRisk(frame, delays, []).riskUsd, 0);
  frame.result.baseline = null;
  assert.equal(splitRisk(frame, delays, []).riskUsd, null);
});

test("a baseline with no planned lot still needs the full quantity at its own horizon", () => {
  const frame = quote();
  frame.result.allocations = { coinbase: 1, bitstamp: 2 };
  const history = samples(31, (i) => ({
    coinbase: book(100 + i), bitstamp: book(102 + 2 * i), kraken: book(104 + i),
  }));
  const result = splitRisk(frame, { ...delays, bitstamp: 250 }, history);
  assert.equal(result.riskUsd, 6);
});

test("a gap outside the timestamp tolerance never supplies a nearer substitute", () => {
  const history = samples(30, (i) => ({ coinbase: book(100 + i), kraken: book(102) }), 300);
  const estimate = splitRisk(quote(), delays, history);
  assert.equal(estimate.attempts, 29);
  assert.equal(estimate.samples, 0);
  assert.equal(estimate.riskUsd, null);
});

test("a close call preserves fee-adjusted fractional depth and interpolates before rounding", () => {
  const rates = { coinbase: 0.29, kraken: 0.29 };
  const books = { coinbase: book(100, 0.5), kraken: book(100.266, 1) };
  const result = routeImpact(books, 1, "buy", rates);
  const history = samples(18, (i) => ({
    coinbase: book((10000 + i * i) / 100, 0.5),
    kraken: { bids: [[80, 1]], asks: [[95 + i / 10, 0.5], [110, 0.5]] },
  }));
  // Only Kraken's second half-unit counts. Coinbase moves 27 and 25
  // cents at the two ranks bracketing p20, weighted 80% and 20%.
  const estimate = splitRisk({ asOf, quantity: 1, side: "buy", fees: rates, result }, delays, history);
  assert.equal(result.savings, 0.133003857);
  assert.equal(estimate.riskUsd, result.savings);
  assert.equal(estimate.p20, -0.133003857);
  assert.equal(estimate.median, -0.085002465);
});
