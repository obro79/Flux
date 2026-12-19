const { test } = require("node:test");
const assert = require("node:assert/strict");
const { readFileSync } = require("node:fs");

// Use the two archived outcomes at 1×, independently of the risk cutoffs.
function checkPartition(index, filters, orders) {
  const expected = new Map();
  for (const { asset, delay, period, bucket, delta } of orders) {
    if (filters.delay && filters.delay !== delay) continue;
    if (filters.period && filters.period !== period) continue;
    const key = filters.asset ? bucket : asset;
    const group = expected.get(key) ?? { matched: 0, delta: 0 };
    group.matched++;
    group.delta += delta;
    expected.set(key, group);
  }

  const groups = index.omissions(filters);
  const keys = [...expected.keys()];
  if (filters.asset) keys.sort((a, b) => a - b);
  assert.deepEqual(
    groups.map((g) => g.key),
    keys,
  );
  for (const { key, matched, deltas } of groups) {
    assert.equal(matched, expected.get(key).matched);
    assert.equal(deltas.length, 41);
    assert.equal(deltas[0], 0);
    assert.ok(Math.abs(deltas[20] - expected.get(key).delta) < 1e-8, String(key));
  }
  const series = index.series(filters);
  assert.equal(
    groups.reduce((sum, g) => sum + g.matched, 0),
    series[0].matched,
  );
  for (const [i, row] of series.entries()) {
    const sum = groups.reduce((total, g) => total + g.deltas[i], 0);
    assert.ok(Math.abs(sum - (row.awareTotal - row.currentTotal)) < 1e-8, JSON.stringify(filters));
  }
}

for (const name of ["original", "repeat"]) {
  test(`${name} omissions partition matched orders by market or elapsed 30-second interval`, async (t) => {
    const repeat = name === "repeat";
    const { default: data } = await import(
      repeat ? "../../web/policy-repeat.mjs" : "../../web/policy-data.mjs"
    );
    const report = { ...data, repeat };
    const { loadOrders } = await import("../../web/policy-orders.mjs");
    const { loadSensitivity } = await import("../../web/policy-sensitivity.mjs");
    t.mock.method(globalThis, "fetch", async (url) => new Response(readFileSync(url)));
    const index = await loadSensitivity(report);
    const all = [];
    const scopes = [{}];
    for (const delay of [250, 1000]) {
      for (const period of ["early", "late"]) scopes.push({ delay, period });
    }
    for (const { asset, startedAt } of report.assets) {
      const start = Date.parse(startedAt);
      const market = [];
      for (const scenario of report.scenarios.filter((s) => s.asset === asset)) {
        const orders = await loadOrders(report, scenario);
        // Incomplete orders still occupy a position when splitting the timeline.
        const midpoint = Math.floor(orders.length / 2);
        for (const [i, order] of orders.entries()) {
          if (order.status !== "complete") continue;
          const period = i < midpoint ? "early" : "late";
          const bucket = start + 30_000 * Math.floor((order.asOf - start) / 30_000);
          const delta = order.awareSavings - order.currentSavings;
          market.push({ asset, delay: order.delay, period, bucket, delta });
        }
      }
      for (const filters of scopes) checkPartition(index, { ...filters, asset }, market);
      all.push(...market);
    }
    for (const filters of scopes) checkPartition(index, filters, all);

    const full = all.reduce((sum, order) => sum + order.delta, 0);
    assert.ok(full < 0);
    const flips = index.omissions().filter((g) => full - g.deltas[20] > 0);
    assert.deepEqual(
      flips.map((g) => g.key),
      repeat ? ["XRP", "DOGE", "DOT"] : [],
    );
  });
}
