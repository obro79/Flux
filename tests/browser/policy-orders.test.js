const { test } = require("node:test");
const assert = require("node:assert/strict");
const { readFileSync } = require("node:fs");
const { gunzipSync } = require("node:zlib");

const archive = readFileSync(require.resolve("../../web/policy-study.csv.gz"));
const switchFields = "asOf quote riskUsd baseline currentSavings quantity samples attempts status".split(" ");

test("lazy archive reconciles every scenario and switch in the published study", async (t) => {
  const pending = Promise.withResolvers();
  const fetch = t.mock.method(globalThis, "fetch", () => pending.promise);
  const { loadOrders } = await import("../../web/policy-orders.mjs");
  const { default: report } = await import("../../web/policy-data.mjs");
  assert.equal(fetch.mock.callCount(), 0);
  assert.equal(report.scenarios.length, 192);
  const batches = report.scenarios.map((s) => loadOrders(report, s));
  const repeat = loadOrders(report, report.scenarios[0]);
  assert.equal(fetch.mock.callCount(), 1);
  pending.resolve(new Response(archive));
  assert.deepEqual(await repeat, await batches[0]);
  let count = 0;
  for (const [index, s] of report.scenarios.entries()) {
    const rows = await batches[index];
    assert.equal(rows.length, s.n);
    count += rows.length;
    for (const [i, row] of rows.entries()) {
      for (const field of ["asset", "side", "usd", "profile", "delay"]) assert.equal(row[field], s[field]);
      assert.ok(Number.isSafeInteger(row.asOf) && (!i || rows[i - 1].asOf < row.asOf));
      assert.equal(row.baseline === null, row.quote === null);
      assert.equal(row.currentSavings === null, row.status !== "complete");
      assert.equal(row.awareSavings === null, row.status !== "complete");
      for (const field of ["currentFull", "singleFull", "awareFull"]) assert.equal(typeof row[field], "boolean");
      for (const field of ["legs", "quantity", "samples", "attempts"]) assert.ok(Number.isFinite(row[field]));
      for (const field of ["quote", "riskUsd", "currentSavings", "awareSavings"]) {
        assert.ok(row[field] === null || Number.isFinite(row[field]));
      }
    }
    const switches = rows.filter((row) => row.choice === "single");
    assert.deepEqual(switches.map((row) => switchFields.map((field) => row[field])), s.switches);
    assert.equal(switches.length, s.overrides);
    assert.equal(switches.filter((row) => row.status === "complete").length, s.matchedOverrides);
    assert.equal(rows.filter((row) => row.reason === "cold").length, s.cold);
    const matched = rows.filter((row) => row.status === "complete");
    assert.equal(matched.length, s.matched);
    assert.equal(matched.filter((row) => row.awareSavings > row.currentSavings).length, s.avoided);
    assert.equal(matched.filter((row) => row.awareSavings < row.currentSavings).length, s.missed);
    for (const name of ["current", "aware"]) {
      assert.equal(rows.filter((row) => row[name + "Full"]).length, s[name + "Full"]);
      const savings = matched.map((row) => row[name + "Savings"]);
      assert.equal(savings.filter((value) => value < 0).length, s[name + "Losses"]);
      assert.ok(Math.abs(savings.reduce((sum, value) => sum + value, 0) - s[name + "Total"]) < 1e-8);
    }
  }
  assert.equal(count, 33920);
  assert.equal(count, report.csvRows);
  assert.equal(fetch.mock.callCount(), 1);
});

test("failed downloads and checksum errors allow retry with a decoded CSV", async (t) => {
  const { loadOrders } = await import("../../web/policy-orders.mjs");
  const { default: published } = await import("../../web/policy-data.mjs");
  const report = { ...published };
  const scenario = report.scenarios[0];
  const csv = gunzipSync(archive);
  const corrupt = Buffer.from(csv);
  corrupt[0] ^= 1;
  const fetch = t.mock.method(globalThis, "fetch", async () => new Response(csv));
  fetch.mock.mockImplementationOnce(async () => new Response(null, { status: 503 }));
  fetch.mock.mockImplementationOnce(async () => new Response(corrupt), 1);
  await assert.rejects(loadOrders(report, scenario), /503/);
  await assert.rejects(loadOrders(report, scenario), /checksum/);
  await assert.rejects(loadOrders({ ...report, csvRows: 1 }, scenario), /archive row count/);
  await assert.rejects(loadOrders(report, { ...scenario, n: 1 }), /Scenario row count/);
  assert.equal((await loadOrders(report, scenario)).length, scenario.n);
  assert.equal(fetch.mock.callCount(), 4);
});
