"use strict";
const { test } = require("node:test");
const assert = require("node:assert/strict");

test("unpaired switches leave holes and never invent savings", async () => {
  const { switchSeries } = await import("../../web/policy-series.mjs");
  const switches = [-2, null, 0, 3].map((s) => [0, 0, 0, "kraken", s]);
  const net = switchSeries(switches, "net");
  assert.deepEqual(net.values, [2, null, 2, -1]);
  assert.equal(net.total, -1);
  const each = switchSeries(switches, "each");
  assert.deepEqual(each.values, [2, null, 0, -3]);
  assert.equal(each.total, null);
});

test("the two order strategies show savings against the same quote-time venue", async () => {
  const { orderSeries } = await import("../../web/policy-series.mjs");
  const rows = [
    {reason:"risk", currentSavings:-0.5, awareSavings:0, delay:250},
    {reason:"edge", currentSavings:null, awareSavings:null},
    {reason:"single", currentSavings:0, awareSavings:0, quantity:0.32, asset:"BTC"},
  ];
  assert.deepEqual(orderSeries(rows, "aware").values, [0, null, 0]);
  assert.deepEqual(orderSeries(rows, "quoted").values, [-0.5, null, 0]);
  const size = orderSeries(rows.slice(2), "aware");
  assert.equal(size.style, "quantity");
  assert.deepEqual(size.values, [0.32]);
});

test("moving between timelines finds the nearest decision and outcome jumps wrap", async () => {
  const { positionAt, nextMatch } = await import("../../web/policy-series.mjs");
  assert.equal(positionAt([[1], [3], [10]], 8), 2);
  assert.equal(positionAt([[1], [3]], 2), 0);
  assert.equal(positionAt([{asOf:1}, {asOf:3}], 3), 1);
  assert.equal(nextMatch([-1, 2, 3], 2, (n) => n < 0), 0);
  assert.equal(nextMatch([-1, 2, 3], 1, (n) => n === 0), 1);
});
