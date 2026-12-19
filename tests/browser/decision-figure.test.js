const { test } = require("node:test");
const assert = require("node:assert/strict");
const { readFile } = require("node:fs/promises");

test("both README figures match the verified receipt and its exported outcomes", async () => {
  const { decisionFigures } = await import("../../scripts/decision_figure.mjs");
  const charts = await decisionFigures();
  assert.equal(charts.length, 2);
  const receipt = new URL("../web/router-decision-example.json", charts[0].file);
  const { expectedPolicyCSV } = JSON.parse(await readFile(receipt, "utf8"));
  const [header, ...records] = expectedPolicyCSV.trim().split(/\r?\n/);
  const fields = header.split(",");
  const amount = (value, digits) => (value < 0 ? "−" : "") + "$" + Math.abs(value).toFixed(digits);
  assert.equal(records.length, 7);
  for (const { file, svg } of charts) {
    assert.equal(await readFile(file, "utf8"), svg, "Run node scripts/decision_figure.mjs");
    const labels = Array.from(svg.matchAll(/<text [^>]+>([^<]+)<\/text>/g), (m) => m[1]);
    const start = labels.indexOf("0 ms");
    assert(start > 0);
    records.forEach((record, index) => {
      const cells = record.split(",");
      const field = (key) => cells[fields.indexOf(key)];
      const ms = Number(field("coinbase_delay_ms"));
      assert.deepEqual(labels.slice(start + 5 * index, start + 5 * (index + 1)), [
        ms < 1000 ? ms + " ms" : ms / 1000 + " s",
        amount(Number(field("risk_usd")), 3),
        field("choice") === "single" ? "Bitfinex" : "Split",
        amount(Number(field("current_savings_usd")), 2),
        amount(Number(field("aware_savings_usd")), 2),
      ]);
    });
  }
});
