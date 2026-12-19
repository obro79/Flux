"use strict";
const test = require("node:test");
const assert = require("node:assert/strict");
const summarizeTape = require("../../services/replay/quality.js");

function event(row, time, arrival, status = "accepted", projection = "new") {
  return {
    row,
    status,
    projection,
    time: "2026-01-01T" + time + "Z",
    arrival: "2026-01-01T" + arrival + "Z",
  };
}

test("empty and invalid tapes have no lag or grace estimates", () => {
  const empty = {
    rows: 0,
    accepted: 0,
    duplicate: 0,
    late: 0,
    invalid: 0,
    conflicts: 0,
    unique: 0,
    p50_ms: null,
    p99_ms: null,
    grace99: null,
    grace100: null,
  };
  assert.deepEqual(summarizeTape([]), empty);
  assert.deepEqual(summarizeTape([{ events: [{ row: 2, status: "invalid" }] }]), {
    ...empty,
    rows: 1,
    invalid: 1,
  });
});

test("physical row order, conflicts and repeats advance one watermark across markets", () => {
  const markets = [
    {
      events: [
        event(2, "00:01:00.000", "00:01:00.001"),
        event(5, "00:00:59.999999", "00:01:00.000", "late"),
        event(6, "00:00:59.999999", "00:02:10.000", "late", "duplicate"),
      ],
    },
    {
      events: [
        event(3, "00:01:00.000", "00:01:00.002"),
        event(4, "00:01:00.000", "00:01:05.000", "duplicate", "conflict"),
      ],
    },
  ];
  const original = structuredClone(markets);
  assert.deepEqual(summarizeTape(markets), {
    rows: 5,
    accepted: 2,
    duplicate: 1,
    late: 2,
    invalid: 0,
    conflicts: 1,
    unique: 3,
    p50_ms: 2,
    p99_ms: 70000.001,
    grace99: 6,
    grace100: 6,
  });
  assert.deepEqual(markets, original);
});

test("nearest rank includes 99 of 100 identities with zero grace, even one microsecond before close", () => {
  const events = Array.from({ length: 99 }, (_, i) => event(i, "00:00:59.999998", "00:00:59.999999"));
  events.push(event(99, "00:00:59.999999", "00:01:00.000", "late"));
  const summary = summarizeTape([{ events }]);
  assert.equal(summary.grace99, 0);
  assert.equal(summary.grace100, 1);
  assert.equal(summary.p50_ms, 0.001);
  assert.equal(summary.p99_ms, 0.001);
});

test("unbounded grace estimate and nearest rank median for an even sample", () => {
  const events = [
    event(2, "00:00:00.000", "00:00:00.000"),
    { ...event(3, "00:00:00.000", "00:00:00.000", "late"), arrival: "2026-01-02T00:01:00.999999Z" },
  ];
  const summary = summarizeTape([{ events }]);
  assert.equal(summary.p50_ms, 0);
  assert.equal(summary.p99_ms, 86460999.999);
  assert.equal(summary.grace100, 86401);
});
