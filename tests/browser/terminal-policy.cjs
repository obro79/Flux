// node tests/browser/terminal-policy.cjs http://127.0.0.1:PORT
"use strict";
const assert = require("node:assert/strict");
const { createHash } = require("node:crypto");
const { readFile } = require("node:fs/promises");
const { gunzipSync } = require("node:zlib");
const { run } = require("./terminal-router.cjs");

const options = {
  profile: ["active", "entry"],
  delay: [1000, 250],
  side: ["buy", "sell"],
  usd: [10000, 50000],
};
const fields = Object.keys(options);
const fine = new Intl.NumberFormat("en-US", { style: "currency", currency: "USD", maximumFractionDigits: 4 });
const finer = new Intl.NumberFormat("en-US", { style: "currency", currency: "USD", maximumFractionDigits: 5 });
function expectedMoney(value, detail = false) {
  const amount = Math.abs(value);
  if (amount && amount < 0.00001) return value < 0 ? "-<$0.00001" : "<$0.00001";
  return (detail || amount < 0.0001 ? finer : fine).format(value || 0);
}

async function exercise(page, origin) {
  const errors = [];
  page.setDefaultTimeout(7000);
  page.on("pageerror", (error) => errors.push(error.message));
  await page.routeWebSocket(/.*/, (socket) => {
    errors.push("Unexpected socket " + socket.url());
    return socket.close();
  });
  await page.route("**/*", (route) => {
    const request = route.request();
    const url = new URL(request.url());
    if (url.origin === origin && request.method() === "GET" && !url.pathname.startsWith("/api/"))
      return route.continue();
    errors.push("Unexpected request " + request.method() + " " + url.href);
    return route.abort();
  });

  const find = (selector) => page.locator(selector);
  const rows = find("#policyRows tr[data-asset]");
  await page.goto(origin + "/policy.html");
  await rows.first().waitFor();
  const report = await page.evaluate(async () => (await import("/policy-data.mjs")).default);
  const assets = new Map(report.assets.map(({ asset, decisions }) => [asset, decisions]));
  assert.equal(assets.size, 12);
  assert.equal(
    report.decisions,
    report.assets.reduce((sum, asset) => sum + asset.decisions, 0),
  );
  assert.equal(report.csvRows, report.decisions * 16);
  assert.equal(report.scenarios.length, assets.size * 16);
  for (const key of fields) assert.equal(await find("button[data-" + key + "]").count(), 2);
  await find('[data-panel="all"]').click();
  const pooled = await find("#overallRows tr").last().locator("td").allTextContents();
  const sum = (key) => report.scenarios.reduce((a, r) => a + r[key], 0);
  assert.equal(pooled[0], sum("matched").toLocaleString("en-US"));
  assert.equal(pooled[4], sum("overrides").toLocaleString("en-US"));
  const tail = report.tails.find((t) => t.delay === null);
  assert.deepEqual(
    pooled.slice(-2).map((v) => v.replace("−", "-")),
    [tail.current, tail.aware].map((n) => expectedMoney(n)),
  );
  const result = await find("#finding").innerText();
  const fills = await find("#fillRate").textContent();
  for (const key of ["currentLosses", "awareLosses"])
    assert(fills.includes(sum(key).toLocaleString("en-US")));
  for (const key of ["avoided", "missed"]) assert(result.includes(sum(key).toLocaleString("en-US")));
  await find('[data-panel="markets"]').click();
  const headers = await find("table:has(#policyRows) thead th").allTextContents();
  assert(headers.length >= 5 && headers.every((label) => label.trim()), "Missing policy column headings");

  async function check(selection, checkURL = true) {
    if (checkURL) {
      const params = new URL(page.url()).searchParams;
      for (const key of fields) assert.equal(params.get(key), String(selection[key]), "URL " + key);
    }
    const actual = await rows.evaluateAll((nodes) =>
      nodes.map((row) => {
        const cell = (key) => row.querySelector('td[data-field="' + key + '"]').textContent.trim();
        return {
          asset: row.dataset.asset,
          matched: cell("matched"),
          current: cell("current"),
          aware: cell("aware"),
          delta: cell("delta"),
        };
      }),
    );
    const expected = report.scenarios.filter((s) => fields.every((key) => s[key] === selection[key]));
    assert.deepEqual(actual.map((s) => s.asset).sort(), [...assets.keys()].sort());
    assert.deepEqual(expected.map((s) => s.asset).sort(), [...assets.keys()].sort());
    for (const { asset, n, matched, currentTotal, awareTotal } of expected) {
      const row = actual.find((s) => s.asset === asset);
      const context = asset + " " + JSON.stringify(selection);
      assert.equal(n, assets.get(asset), context);
      assert.equal(row.matched, matched.toLocaleString("en-US"), context + " matched");
      const totals = { current: currentTotal, aware: awareTotal, delta: awareTotal - currentTotal };
      for (const [key, total] of Object.entries(totals)) {
        const text = row[key].replace("−", "-").replace(/^\+/, "");
        const mean = total / matched;
        const change = (awareTotal - currentTotal) / matched;
        const value = matched ? expectedMoney(mean, change !== 0 && Math.abs(change) < 0.0001) : "—";
        assert.equal(text, value, context + " " + key);
      }
    }
  }

  // Change just one control at a time while traversing every combination.
  const selection = Object.fromEntries(fields.map((key) => [key, options[key][0]]));
  await check(selection, false);
  for (let i = 1; i < 16; i++) {
    const key = fields[Math.log2(i & -i)];
    const [first, second] = options[key];
    selection[key] = selection[key] === first ? second : first;
    await find("button[data-" + key + '="' + selection[key] + '"]').click();
    await check(selection);
    if (fields.every((field) => selection[field] === options[field][1])) {
      await page.reload();
      await rows.first().waitFor();
      await check(selection);
    }
  }

  for (const width of [1440, 768, 390, 320]) {
    await page.setViewportSize({ width, height: width === 320 ? 568 : 900 });
    assert(
      await page.evaluate(async () => {
        await document.fonts.ready;
        await new Promise(requestAnimationFrame);
        return document.documentElement.scrollWidth <= innerWidth;
      }),
      "Policy page overflow at " + width,
    );
  }
  await find('button[data-usd="10000"]').click();
  await check({ ...selection, usd: 10000 });

  await page.goto(origin + "/policy.html?view=matrix");
  await find("#matrix td button").first().waitFor();
  assert.equal(await find("#matrix td button").count(), 48);
  for (const period of ["1000", "250"]) {
    await find(`[data-period="${period}"]`).click();
    for (const tier of ["entry", "active"]) {
      await find(`[data-tier="${tier}"]`).click();
      assert.equal(await find("#matrix td button").count(), 48);
      const first = await find("#matrix td button").first().getAttribute("aria-label");
      assert(first.includes(period + " ms") && first.includes(tier === "entry" ? "entry fees" : "$1M fees"));
      assert(await find("#scenarios .table-wrap").evaluate((el) => el.scrollWidth <= el.clientWidth));
    }
  }
  await page.setViewportSize({ width: 1440, height: 920 });
  await page.waitForFunction(() => document.querySelectorAll("#matrix td button").length === 192);
  assert.equal(await find("#matrix td button").count(), 192);
  const grid = find("#matrix td button");
  await grid.first().focus();
  await page.keyboard.press("ArrowDown");
  await page.keyboard.press("End");
  assert(await grid.nth(31).evaluate((button) => button === document.activeElement));
  await page.keyboard.press("Enter");
  assert.equal(await find("#marketSelect").inputValue(), report.assets[1].asset);
  await check({ delay: 1000, usd: 50000, profile: "active", side: "sell" });
  const popular = report.scenarios.find((s) => s.overrides >= 2);
  assert(popular);
  const path = new URL("/policy.html", origin);
  for (const key of [...fields, "asset"]) path.searchParams.set(key, popular[key]);
  await page.goto(path.href);
  await find("#bars .series").waitFor();
  const valueFormat = (n) => (n > 0 ? "+" : "") + expectedMoney(n).replace("-", "−");
  const cumulative = popular.switches.reduce((v, s) => v - (s[4] ?? 0), 0);
  assert.equal(await find("#plotValue").textContent(), valueFormat(cumulative));
  await find("#cursor").hover();
  await find("#chartTip").waitFor();
  assert.match(await find("#chartTip").textContent(), /Switch [0-9]+/);
  await find('[data-series="each"]').click();
  assert.equal(await find("#bars rect").count(), popular.matchedOverrides);
  await find("#next").click();
  assert.equal(await find("#plotValue").textContent(), valueFormat(-popular.switches[1][4] || 0));
  const detail = await find("#record").textContent();
  assert.equal(new URL(page.url()).searchParams.get("switch"), "2");
  assert.equal(
    Number(new URL(await find("#studyLive").getAttribute("href"), origin).searchParams.get("size")),
    popular.switches[1][5],
  );
  await page.reload();
  await find("#record .fill").waitFor();
  assert.equal(await find("#record").textContent(), detail);
  await find("#previous").click();
  assert.notEqual(await find("#record").textContent(), detail);
  const firstSwitch = await find("#record").textContent();
  await page.setViewportSize({ width: 390, height: 844 });
  // A focused desktop inspector stays open when the display narrows.
  await find("#markets.is-detail #backToTable").waitFor();
  assert.equal(await find("#record").textContent(), firstSwitch);
  await find("#backToTable").click();
  await find("#policyRows tr[aria-current=true] button").click();
  await find("#cursor").press("ArrowRight");
  assert.equal(new URL(page.url()).searchParams.get("switch"), "2");
  await find("#cursor").press("Escape");
  assert(
    await page.evaluate(() => document.activeElement.closest("tr")?.getAttribute("aria-current") === "true"),
  );
  await find("#guideButton").click();
  await find("#method details").last().locator("summary").click();
  assert.equal(await find("#digest").textContent(), report.csvSha256);
  await find("#guideButton").click();
  const [file] = await Promise.all([page.waitForEvent("download"), find("#policyDownload").click()]);
  assert.equal(file.url(), origin + "/policy-study.csv.gz");
  const csv = gunzipSync(await readFile(await file.path()));
  assert.equal(createHash("sha256").update(csv).digest("hex"), report.csvSha256);
  const columns = csv.toString("utf8", 0, csv.indexOf(10)).trim().split(",");
  assert.equal(new Set(columns).size, columns.length);
  for (const key of [
    "asset",
    "asOf",
    "side",
    "usd",
    "quantity",
    "delay",
    "profile",
    "baseline",
    "legs",
    "quote",
    "riskUsd",
    "samples",
    "attempts",
    "choice",
    "reason",
    "status",
    "currentFull",
    "singleFull",
    "awareFull",
    "currentSavings",
    "awareSavings",
  ])
    assert(columns.includes(key), "Missing CSV column " + key);
  let lines = 0;
  for (const byte of csv) if (byte === 10) lines++;
  if (csv.at(-1) !== 10) lines++;
  assert.equal(lines - 1, report.csvRows);
  assert.deepEqual(errors, []);
  console.log(
    "Verified 16 policy scenarios across 12 assets, mobile layout, deep links and CSV rows",
    lines - 1,
  );
}

run(exercise).catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
