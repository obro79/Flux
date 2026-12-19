"use strict";
const { test } = require("node:test");
const assert = require("node:assert/strict");

test("sort raw values, honor direction, preserve stable ties and never turn missing pairs into zero", async () => {
  const { rankMarkets, cycleSort } = await import("../../web/policy-table.mjs");
  const rows = [
    {asset:"XRP", matched:1, currentTotal: 0.1, awareTotal:0.10002},
    {asset:"BTC", matched:0, currentTotal: 0, awareTotal:0},
    {asset:"SOL", matched:1, currentTotal: 0.1, awareTotal:0.10003},
    {asset:"ETH", matched:1, currentTotal: 0.1, awareTotal:0.10003},
  ];
  const symbols = (sort) => rankMarkets(rows, sort).map((r) => r.asset);
  assert.deepEqual(symbols("aware-desc"), ["SOL","ETH","XRP","BTC"]);
  assert.deepEqual(symbols("change-asc"), ["XRP","SOL","ETH","BTC"]);
  assert.deepEqual(symbols("market-asc"), ["BTC","ETH","SOL","XRP"]);
  assert.deepEqual(symbols("constructor-desc"), ["XRP","BTC","SOL","ETH"]);
  assert.equal(cycleSort("change-desc","change"), "change-asc");
  assert.equal(cycleSort("change-asc","change"), "");
  assert.equal(cycleSort("","market"), "market-asc");
});
