// node tests/browser/terminal-policy-omissions.cjs http://127.0.0.1:PORT
"use strict";
const assert = require("node:assert/strict");
const { readFile } = require("node:fs/promises");
const { join } = require("node:path");
const { gunzipSync } = require("node:zlib");
const { mockMarkets, run } = require("./terminal-router.cjs");

// At 1× use the two recorded outcomes directly, independent of the chart's
// risk calculation. Count each complete comparison, including unchanged orders.
async function pairs(name) {
  const file = await readFile(join(__dirname, "../../web/policy-" + name + ".csv.gz"));
  const [header, ...lines] = gunzipSync(file).toString().trim().split(/\r?\n/);
  const keys = header.split(",");
  const result = [];
  for (const line of lines) {
    const cells = line.split(",");
    const field = (name) => cells[keys.indexOf(name)];
    if (field("status") !== "complete") continue;
    result.push({
      asset: field("asset"),
      time: Number(field("asOf")),
      delta: Number(field("awareSavings")) - Number(field("currentSavings")),
    });
  }
  return result;
}

function omissions(rows, key) {
  const total = rows.reduce((sum, row) => sum + row.delta, 0);
  return [...new Set(rows.map(key))].sort().map((id) => {
    const left = rows.filter((row) => key(row) !== id);
    const sum = left.reduce((n, row) => n + row.delta, 0);
    const cents = (100 * sum) / left.length;
    const digits = Math.abs(cents) < 0.01 ? 5 : 3;
    return {
      id,
      left: left.length.toLocaleString("en-US"),
      change: cents ? (cents < 0 ? "−" : "+") + Math.abs(cents).toFixed(digits) + "¢" : "0.00¢",
      reversal: total * sum < 0,
    };
  });
}

async function exercise(page, origin) {
  const { errors } = await mockMarkets(page, origin);
  const [first, repeat, { default: report }] = await Promise.all([
    pairs("study"),
    pairs("repeat"),
    import("../../web/policy-repeat.mjs"),
  ]);
  const original = omissions(first, (row) => row.asset);
  const markets = omissions(repeat, (row) => row.asset);
  const start = Date.parse(report.assets.find((item) => item.asset === "DOGE").startedAt);
  const windows = omissions(
    repeat.filter((row) => row.asset === "DOGE"),
    (row) => String(start + 30000 * Math.floor((row.time - start) / 30000)),
  );
  assert.equal(markets.length, 12);
  assert.equal(original.length, 12);
  assert.equal(windows.length, 6);
  const reversals = (rows) => rows.filter((row) => row.reversal).map((row) => row.id);
  assert.deepEqual(reversals(markets), ["DOGE", "DOT", "XRP"]);
  assert.deepEqual(reversals(original), []);

  const find = (selector) => page.locator(selector);
  const params = () => new URL(page.url()).searchParams;
  const rows = find("#removalRows tr[data-key]");
  async function check(expected, asset = "") {
    await find("#removal[open]").waitFor();
    await rows.first().waitFor();
    assert.equal(params().get("view"), "risk");
    assert.equal(params().get("leave"), "1");
    assert.equal(params().get("asset") ?? "", asset);
    assert.equal(await find("#riskMarket").inputValue(), asset);
    const actual = await rows.evaluateAll((nodes) =>
      nodes.map((tr) => ({
        id: tr.dataset.key,
        left: tr.querySelector("td[data-left]").innerText.trim(),
        change: tr.querySelector("td[data-change]").innerText.trim().replace("-", "−"),
        reversal: tr.hasAttribute("data-reversal"),
      })),
    );
    assert.deepEqual(
      actual.sort((a, b) => a.id.localeCompare(b.id)),
      expected,
    );
    assert(
      await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth + 1),
      "Omission table overflows the viewport",
    );
  }

  for (const width of [320, 1440]) {
    await page.setViewportSize({ width, height: 820 });
    await page.goto(origin + "/policy.html?view=risk&run=repeat");
    await find("#removal summary").waitFor();
    assert.equal(await find("#removal").getAttribute("open"), null);
    assert(!params().has("leave"));
    await find("#removal summary").click();
    await page.waitForURL((url) => url.searchParams.get("leave") === "1");
    await check(markets);
    await find('#removalRows [data-key="DOGE"] button').click();
    await check(windows, "DOGE");
    await page.reload();
    await check(windows, "DOGE");
    assert.equal(params().get("run"), "repeat");
    await find("#allRiskMarkets").click();
    await check(markets);
    await find('[data-weight="0"]').click();
    await check(markets.map((row) => ({ ...row, change: "0.00¢", reversal: false })));
    await find('[data-weight="100"]').click();
    await check(markets);
    await find("#firstRun").click();
    await find('#firstRun[aria-current="true"]').waitFor();
    await check(original);
    assert(!params().has("run"));
    await find("#removal summary").click();
    await page.waitForURL((url) => !url.searchParams.has("leave"));
    assert(await rows.first().isHidden());
  }
  assert.deepEqual(errors, []);
  console.log(
    "Market omissions, DOGE time buckets, reversals and risk disclosure links matched both recordings",
  );
}

run(exercise).catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
