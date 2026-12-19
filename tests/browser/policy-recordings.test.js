const { test } = require("node:test");
const assert = require("node:assert/strict");
const { readFileSync } = require("node:fs");
const { fileURLToPath } = require("node:url");

function checkMetrics(row, expected, scope) {
  for (const [key, value] of Object.entries(expected)) {
    const label = `${scope} at ${row.percent}% · ${key}`;
    if (key.endsWith("Total")) {
      assert.ok(Math.abs(row[key] - value) < 1e-8, `${label} · ${row[key]} vs ${value}`);
    } else assert.equal(row[key], value, label);
  }
}

function checkLargest(actual, orders, scope) {
  if (!orders.length) return assert.equal(actual, null, scope);
  const amount = Math.max(...orders.map((row) => Math.abs(row.currentSavings)));
  assert.equal(actual?.amount, amount, scope);
  // Several scenarios can tie. The chosen example must match one actual
  // order in this scope, including its position before any exclusions.
  const fields = [
    "asset",
    "side",
    "usd",
    "profile",
    "delay",
    "order",
    "asOf",
    "quote",
    "riskUsd",
    "baseline",
    "choice",
  ];
  assert.ok(
    orders.some(
      (row) =>
        Math.abs(row.currentSavings) === amount && fields.every((field) => row[field] === actual[field]),
    ),
    scope,
  );
}

// Compare the full sensitivity index against recorded outcomes, without
// recomputing which orders ought to switch from the quote or risk columns.
function checkEndpoints(series, orders, scope) {
  const matched = orders.filter((row) => row.status === "complete");
  const switches = matched.filter((row) => row.choice === "single");
  const losses = switches.filter((row) => row.currentSavings < 0);
  const gains = switches.filter((row) => row.currentSavings > 0);
  const avoided = losses.length;
  const missed = gains.length;
  const currentTotal = matched.reduce((sum, row) => sum + row.currentSavings, 0);
  const currentLosses = matched.filter((row) => row.currentSavings < 0).length;
  const common = { matched: matched.length, currentTotal, currentLosses };
  checkMetrics(
    series[0],
    {
      ...common,
      percent: 0,
      awareTotal: currentTotal,
      awareLosses: currentLosses,
      overrides: 0,
      avoided: 0,
      missed: 0,
      tied: 0,
      avoidedTotal: 0,
      missedTotal: 0,
    },
    scope,
  );
  checkMetrics(
    series[20],
    {
      ...common,
      percent: 100,
      awareTotal: matched.reduce((sum, row) => sum + row.awareSavings, 0),
      awareLosses: matched.filter((row) => row.awareSavings < 0).length,
      overrides: switches.length,
      avoided,
      missed,
      tied: switches.length - avoided - missed,
      avoidedTotal: losses.reduce((sum, row) => sum - row.currentSavings, 0),
      missedTotal: gains.reduce((sum, row) => sum + row.currentSavings, 0),
    },
    scope,
  );
  checkLargest(series[20].largestAvoided, losses, `${scope} largest avoided loss`);
  checkLargest(series[20].largestMissed, gains, `${scope} largest missed gain`);
  for (const row of series) {
    checkMetrics(row, { awareTotal: row.currentTotal + row.avoidedTotal - row.missedTotal }, scope);
    for (const [count, total, largest] of [
      [row.avoided, row.avoidedTotal, row.largestAvoided],
      [row.missed, row.missedTotal, row.largestMissed],
    ]) {
      if (count) assert.ok(largest?.amount > 0 && largest.amount <= total, scope);
      else {
        assert.equal(total, 0, scope);
        assert.equal(largest, null, scope);
      }
    }
  }
}

for (const [name, moduleName, archive] of [
  ["original", "policy-data", "policy-study"],
  ["repeat", "policy-repeat", "policy-repeat"],
]) {
  test(`${name} recording reconciles 192 scenarios across intersecting sensitivity filters`, async (t) => {
    const { default: data } = await import(`../../web/${moduleName}.mjs`);
    const report = { ...data, repeat: name === "repeat" };
    const { totals } = await import("../../web/policy-metrics.mjs");
    const { loadOrders } = await import("../../web/policy-orders.mjs");
    const { loadSensitivity } = await import("../../web/policy-sensitivity.mjs");
    const fetch = t.mock.method(globalThis, "fetch", async (url) => {
      assert.equal(fileURLToPath(url), require.resolve(`../../web/${archive}.csv.gz`));
      return new Response(readFileSync(url));
    });
    const index = await loadSensitivity(report);
    assert.equal(report.assets.length, 12);
    assert.equal(report.scenarios.length, 192);
    const all = [];
    const partitions = [];
    for (const { asset, decisions } of report.assets) {
      for (const delay of [250, 1000]) {
        const scenarios = report.scenarios.filter((s) => s.asset === asset && s.delay === delay);
        const combinations = new Set(scenarios.map((s) => [s.side, s.usd, s.profile].join()));
        assert.equal(combinations.size, 8);
        const summary = totals(scenarios);
        checkMetrics(
          index.series({ asset, delay })[20],
          {
            matched: summary.matched,
            currentTotal: summary.currentTotal,
            awareTotal: summary.awareTotal,
            currentLosses: summary.currentLosses,
            awareLosses: summary.awareLosses,
            overrides: summary.matchedOverrides,
            avoided: summary.avoided,
            missed: summary.missed,
          },
          `${asset} ${delay}ms summary`,
        );
        const periods = { early: [], late: [] };
        for (const scenario of scenarios) {
          const orders = (await loadOrders(report, scenario)).map((row, i) => ({ ...row, order: i + 1 }));
          assert.equal(orders.length, decisions);
          assert.equal(orders.filter((row) => row.status === "complete").length, scenario.matched);
          for (const field of ["currentFull", "awareFull"]) {
            assert.equal(orders.filter((row) => row[field]).length, scenario[field]);
          }
          // Split each scenario chronologically before removing incomplete fills.
          const midpoint = Math.floor(orders.length / 2);
          periods.early.push(...orders.slice(0, midpoint));
          periods.late.push(...orders.slice(midpoint));
          all.push(...orders);
        }
        for (const [period, orders] of Object.entries(periods)) {
          const series = index.series({ asset, delay, period });
          checkEndpoints(series, orders, `${asset} ${delay}ms ${period}`);
          partitions.push(series);
        }
      }
    }
    assert.equal(all.length, report.csvRows);
    assert.equal(all.length, report.decisions * 16);
    assert.equal(fetch.mock.callCount(), 1);
    const series = index.series();
    checkEndpoints(series, all, name);
    assert.equal(series.length, 41);
    for (const [i, row] of series.entries()) {
      const expected = { percent: i * 5 };
      for (const key of Object.keys(row)) {
        if (key === "largestAvoided" || key === "largestMissed") {
          const max = Math.max(...partitions.map((part) => part[i][key]?.amount ?? 0));
          assert.equal(row[key]?.amount ?? 0, max, `${key} at ${row.percent}%`);
        } else if (key !== "percent") {
          expected[key] = partitions.reduce((sum, part) => sum + part[i][key], 0);
        }
      }
      checkMetrics(row, expected, "sum of 48 scopes");
    }
  });
}
