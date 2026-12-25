// node tests/browser/terminal-study.cjs http://127.0.0.1:PORT
"use strict";
const assert = require("node:assert/strict");
const { createHash } = require("node:crypto");
const { readFile } = require("node:fs/promises");
const { gunzipSync } = require("node:zlib");
const { run } = require("./terminal-router.cjs");

const orders = ["buy-1", "buy-5", "sell-5", "buy-10", "buy-15"];
const profiles = ["reference", "active", "zero"];
const venues = ["coinbase", "kraken", "bitstamp", "bitfinex"];
const usd = new Intl.NumberFormat("en-US", { style: "currency", currency: "USD" });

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
    errors.push("Unexpected request " + url.href);
    return route.abort();
  });

  const find = (selector) => page.locator(selector);
  const chart = find('canvas#studyChart[role="slider"]');
  await page.goto(origin + "/study.html");
  await chart.waitFor();
  // Check the served checkpoint, which can differ from the current source tree.
  const report = await page.evaluate(async () => (await import("/study-data.mjs")).default);
  assert.equal(await find("button[data-order]").count(), orders.length);
  assert.equal(await find("button[data-profile]").count(), profiles.length);

  async function check(order, profile, checkURL = true) {
    const [side, size] = order.split("-");
    const matches = (s) => s.side === side && s.quantity === Number(size) && s.profile === profile;
    const cohort = (delay) => report.scenarios.find((s) => matches(s) && s.delay === delay).paired;
    const fast = cohort(250);
    const slow = cohort(1000);
    assert.equal(fast.n, slow.n);
    assert.equal(await find("#matchedCount").innerText(), fast.n.toLocaleString("en-US"));
    for (const [key, value] of [
      ["studyQuote", fast.meanQuote],
      ["mean250", fast.meanSavings],
      ["mean1000", slow.meanSavings],
    ]) {
      const label = (await find("#" + key).innerText()).replace("−", "-").replace(/^\+/, "");
      const expected = fast.n ? usd.format(value) : "—";
      assert.equal(label, expected, order + " " + profile + " " + key);
    }
    if (checkURL) {
      const query = new URL(page.url()).searchParams;
      assert.equal(query.get("order"), order);
      assert.equal(query.get("profile"), profile);
    }
    const link = new URL(await find("#studyLive").getAttribute("href"), page.url());
    assert.equal(link.origin, origin);
    const fees = venues.map((id) => report.profiles[profile][id]).join(",");
    for (const [key, value] of Object.entries({ view: "router", side, size, fees }))
      assert.equal(link.searchParams.get(key), value, order + " " + profile + " live " + key);
    assert.equal(link.searchParams.get("asset") ?? "BTC", "BTC");
  }

  assert.deepEqual(errors, []);
  assert.equal(await find("#coverageTable tbody tr").count(), 2);
  await check("buy-5", "reference", false);
  const last =
    report.timeline.find((s) => s.side === "buy" && s.quantity === 5 && s.profile === "reference").points
      .length - 1;
  assert.equal(await chart.getAttribute("aria-valuemax"), String(last));
  for (const [key, index] of [
    ["Home", 0],
    ["ArrowRight", Math.min(1, last)],
    ["ArrowLeft", 0],
    ["End", last],
  ]) {
    await chart.press(key);
    assert.equal(await chart.getAttribute("aria-valuenow"), String(index));
    assert.match(await chart.getAttribute("aria-valuetext"), /UTC/);
  }

  await find('[data-metric="change"]').click();
  assert.equal(new URL(page.url()).searchParams.get("metric"), "change");
  assert.match(await find("#studyChart").getAttribute("aria-label"), /change/);
  await find('[data-metric="savings"]').click();
  assert(!new URL(page.url()).searchParams.has("metric"));
  for (const order of orders) {
    await find('button[data-order="' + order + '"]').click();
    for (const profile of profiles) {
      await find('button[data-profile="' + profile + '"]').click();
      await check(order, profile);
    }
  }
  await find('button[data-order="sell-5"]').click();
  await find('button[data-profile="active"]').click();
  await page.reload();
  await chart.waitFor();
  await check("sell-5", "active");

  for (const width of [1440, 768, 390, 320]) {
    await page.setViewportSize({ width, height: width === 320 ? 568 : 900 });
    await chart.waitFor();
    assert(
      await page.evaluate(async () => {
        await document.fonts.ready;
        await new Promise(requestAnimationFrame);
        return document.documentElement.scrollWidth <= innerWidth;
      }),
      "Study overflow at " + width,
    );
  }
  await find('button[data-order="buy-5"]').click();
  await check("buy-5", "active");

  await find('[data-compare="fees"]').click();
  const common = report.commonProfiles.filter((row) => row.side === "buy" && row.quantity === 5);
  assert.equal(new Set(common.map((row) => row.paired.n)).size, 1);
  for (const rate of profiles) {
    const scenario = common.find((row) => row.profile === rate && row.delay === 1000);
    const cells = find('#studyOrders tr:has([data-pick="' + rate + '"]) td');
    assert.equal(await cells.nth(0).innerText(), scenario.paired.n.toLocaleString("en-US"));
    assert.equal(
      await cells.nth(3).innerText(),
      scenario.paired.n ? usd.format(scenario.paired.meanSavings) : "—",
    );
  }
  await find('[data-compare="risk"]').click();
  await page.reload();
  await chart.waitFor();
  assert.equal(new URL(page.url()).searchParams.get("compare"), "risk");
  const risk = report.risk.find(
    (row) => row.side === "buy" && row.quantity === 5 && row.profile === "active" && row.delay === 1000,
  ).split;
  assert.equal(await find("#studyOrders tr").count(), 2);
  assert.equal(
    await find("#studyOrders tr:last-child td").nth(4).innerText(),
    risk.wins.toLocaleString("en-US"),
  );
  assert.equal(
    await find("#studyOrders tr:last-child td").nth(1).innerText(),
    risk.n ? usd.format(risk.p10Savings) : "—",
  );
  await find('[data-compare="orders"]').click();
  const [download] = await Promise.all([page.waitForEvent("download"), find("#studyDownload").click()]);
  assert.equal(download.url(), origin + "/router-study.csv.gz");
  const csv = gunzipSync(await readFile(await download.path()));
  assert.equal(createHash("sha256").update(csv).digest("hex"), report.csvSha256);
  // Count newlines directly so a full study does not need a second CSV-sized string.
  let rows = 0;
  for (const byte of csv) if (byte === 10) rows++;
  if (csv.at(-1) !== 10) rows++;
  assert.equal(rows - 1, report.csvRows);

  // Without the recording the page says so, and shows no empty chart or table.
  await page.route("**/study-data.mjs", (route) => route.abort("internetdisconnected"));
  await page.goto(origin + "/study.html");
  await find("#studyWindow").filter({ hasText: "Couldn’t load" }).waitFor();
  assert.equal(await find("#study table, #study canvas, #pairedReplay").count(), 0);
  assert.deepEqual(errors, []);
  console.log("Study scenarios, keyboard, deep link, mobile layout and verified CSV rows", report.csvRows);
}

run(exercise).catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
