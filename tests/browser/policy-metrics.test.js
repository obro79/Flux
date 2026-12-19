const { test } = require("node:test");
const assert = require("node:assert/strict");

test("price formatting distinguishes zero, missing, tiny and ordinary changes", async () => {
  const { usd, signed } = await import("../../web/policy-metrics.mjs");
  assert.equal(usd(null), "—");
  assert.equal(signed(undefined), "—");
  assert.equal(signed(-0), "$0.00");
  assert.equal(signed(0), "$0.00");
  assert.equal(signed(-0.00000000229124), "−<$0.00001");
  assert.equal(signed(0.0000000075264), "+<$0.00001");
  assert.equal(signed(0.00004), "+$0.00004");
  assert.equal(usd(-0.03025), "−$0.0303");
  assert.equal(usd(103125.750569, true), "$103,125.75057");
});

test("no two distinct strategy means in the recording appear equal at displayed precision", async () => {
  const { usd, change } = await import("../../web/policy-metrics.mjs");
  const { default: report } = await import("../../web/policy-data.mjs");
  for (const item of report.scenarios) {
    if (!change(item)) continue;
    const detail = Math.abs(change(item)) < 0.0001;
    assert.notEqual(usd(item.awareTotal / item.matched, detail), usd(item.currentTotal / item.matched, detail));
  }
});

test("paired sensitivity keeps the same decisions at both horizons", async () => {
  const { pairedDelays, change } = await import("../../web/policy-metrics.mjs");
  const { default: report } = await import("../../web/policy-data.mjs");
  const rows = pairedDelays(report.commonDelays);
  assert.equal(report.commonDelays.length, 12 * 2 * 2 * 2);
  assert.deepEqual(rows.map(({ delay, matched, currentLosses, awareLosses, overrides }) =>
    [delay, matched, currentLosses, awareLosses, overrides]), [
    [250, 16691, 256, 219, 157],
    [1000, 16691, 421, 285, 465],
  ]);
  assert.deepEqual(rows.map((row) => change(row).toFixed(6)), ["-0.000442", "-0.002583"]);
  assert.equal(change(pairedDelays([])[0]), null);
});
