"use strict";
const test = require("node:test");
const assert = require("node:assert/strict");
const { execFileSync } = require("node:child_process");
const { resolve } = require("node:path");

test("router benchmark verifies every quote and counts cold starts and invalidations", async () => {
  const { symbols } = await import("../../web/catalog.mjs");
  const script = resolve(__dirname, "../../scripts/benchmark_router_quotes.mjs");
  const report = JSON.parse(execFileSync(process.execPath, [script, "--runs", "2"]));
  assert.deepEqual(report.assets, symbols);
  assert.equal(report.venues.length, 4);
  assert.equal(report.levels_per_side, 25);
  assert.equal(report.frames_per_asset, 10);
  for (const [name, results, curves] of [
    ["receipt", 9, 9],
    ["opposite", 9, 9],
    ["resize", 0, 9],
    ["update", 0, 0],
    ["mixed", 3, 4],
  ]) {
    const scenario = report.results[name];
    assert.deepEqual(scenario.verified, {
      checked: symbols.length * 10,
      reused_result: symbols.length * results,
      reused_curve: symbols.length * curves,
    });
    for (const path of ["fresh", "cached"]) {
      const samples = scenario.mean_us_per_frame_by_run[path];
      assert.equal(samples.length, 2);
      assert.ok(samples.every((value) => value > 0));
      assert.equal(scenario.median_us_per_frame[path], (samples[0] + samples[1]) / 2);
    }
    const { fresh, cached } = scenario.median_us_per_frame;
    assert.equal(scenario.fresh_over_cached, fresh / cached);
  }
});

test("router benchmark rejects invalid pass counts", async () => {
  const { benchmark } = await import("../../scripts/benchmark_router_quotes.mjs");
  for (const runs of [0, -1, 1.5, NaN, Infinity]) {
    assert.throws(() => benchmark({ runs }), /positive integer/);
  }
});
