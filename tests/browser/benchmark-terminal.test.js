"use strict";
const test = require("node:test");
const assert = require("node:assert/strict");
const { execFileSync } = require("node:child_process");
const { resolve } = require("node:path");

test("terminal benchmark prints verified, repeatable workload counts and separate timings", async () => {
  const { benchmark } = await import("../../scripts/benchmark_terminal.mjs");
  const script = resolve(__dirname, "../../scripts/benchmark_terminal.mjs");
  const output = execFileSync(process.execPath, [script, "--events", "1000", "--runs", "2", "--seed", "79"]);
  const report = JSON.parse(output);
  assert.equal(report.markets, 48);
  assert.deepEqual(report.intervals_minutes, [1, 5, 15, 60, 1440]);
  assert.deepEqual(report.verified_per_run, benchmark({ events: 1000, runs: 1, seed: 79 }).verified_per_run);
  assert.deepEqual(report.verified_per_run.counts, { new: 962, duplicate: 19, conflict: 19 });
  assert.ok(report.verified_per_run.out_of_order_new > 0);
  assert.ok(report.verified_per_run.candles >= 48 * 5);
  assert.equal(report.seconds.length, 2);
  assert.deepEqual(
    report.events_per_second,
    report.seconds.map((s) => 1000 / s),
  );
  assert.equal(report.median_events_per_second, report.events_per_second.reduce((a, b) => a + b) / 2);
  assert.equal(report.latency.samples, 10);
  assert.ok(report.latency.seconds > 0);
  const { p50, p95, p99 } = report.latency.microseconds;
  assert.ok(0 <= p50 && p50 <= p95 && p95 <= p99);
});

test("terminal benchmark refuses misleading runs", async () => {
  const { benchmark } = await import("../../scripts/benchmark_terminal.mjs");
  for (const options of [{ events: 0 }, { runs: -1 }, { runs: 1.5 }, { seed: NaN }]) {
    assert.throws(() => benchmark(options));
  }
});

test("terminal benchmark fails on incorrect decisions, missing trades or incorrect bars", async (t) => {
  const { benchmark } = await import("../../scripts/benchmark_terminal.mjs");
  const { LiveStore } = await import("../../web/live-store.mjs");
  for (const [method, corrupt, message] of [
    ["add", () => "new", /conflict/],
    ["recent", () => [], /tape for/],
    ["bars", () => [], /OHLCV for/],
  ]) {
    const stub = t.mock.method(LiveStore.prototype, method, corrupt);
    assert.throws(() => benchmark({ events: 100, runs: 1 }), message);
    stub.mock.restore();
  }
});
