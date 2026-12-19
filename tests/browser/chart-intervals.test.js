"use strict";
const { before, test } = require("node:test");
const assert = require("node:assert/strict");
let ticks;
before(async () => {
  const { utcGrid } = await import("../../web/chart-intervals.mjs");
  ticks = (start, end, minutes) =>
    [...utcGrid(Date.parse(start), Date.parse(end), minutes)].map((time) =>
      new Date(time).toISOString().slice(0, 16),
    );
});

test("intraday labels stay on clock boundaries as the viewport moves", () => {
  assert.deepEqual(ticks("2026-12-18T20:08Z", "2026-12-18T22:10Z", 49), [
    "2026-12-18T21:00",
    "2026-12-18T22:00",
  ]);
  assert.deepEqual(ticks("2026-12-18T20:37Z", "2026-12-18T22:42Z", 49), [
    "2026-12-18T21:00",
    "2026-12-18T22:00",
  ]);
});

test("weekly ticks align to midnight on Mondays across a year boundary", () => {
  assert.deepEqual(ticks("2026-12-21", "2027-01-10", 6 * 1440), [
    "2026-12-21T00:00",
    "2026-12-28T00:00",
    "2027-01-04T00:00",
  ]);
});

test("long windows label calendar months across different month lengths and leap days", () => {
  assert.deepEqual(ticks("2023-12-17", "2024-04-01", 23 * 1440), [
    "2024-01-01T00:00",
    "2024-02-01T00:00",
    "2024-03-01T00:00",
  ]);
  assert.deepEqual(ticks("2024-01-15", "2024-07-01", 42 * 1440), ["2024-03-01T00:00", "2024-05-01T00:00"]);
});
