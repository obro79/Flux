// node tests/browser/terminal-policy-startup.cjs http://127.0.0.1:PORT
"use strict";

const assert = require("node:assert/strict");
const { mockMarkets, run } = require("./terminal-router.cjs");

async function exercise(page, origin) {
  const { errors } = await mockMarkets(page, origin);
  const archives = [];
  page.on("request", (request) => {
    const path = new URL(request.url()).pathname;
    if (path.endsWith(".csv.gz")) archives.push(path);
  });
  const find = (selector) => page.locator(selector);
  const url = origin + "/policy.html?view=all&run=repeat&asset=BTC&order=14&delay=250";
  const original = "**/policy-data.mjs";
  const repeat = "**/policy-repeat.mjs";
  const down = () => find("#policyDownload").getAttribute("href");
  const fail = (route) => route.abort("internetdisconnected");

  // A hidden order inspector should never preload the raw archive.
  await page.goto(url);
  await find("#runComparison tbody tr").nth(1).waitFor();
  assert.deepEqual(archives, []);
  assert.equal(await down(), "./policy-repeat.csv.gz");

  // A blocked selected summary must not silently switch the report or CSV.
  await page.route(repeat, fail);
  await page.setViewportSize({ width: 320, height: 650 });
  await page.goto(url);
  await find("#loadError").waitFor();
  assert(await find("#policyDownload").isHidden());
  assert.equal(await down(), null);
  assert(await find(".views").isHidden());
  assert(await find("#markets").isHidden());
  assert.equal(await find("#reloadReport").getAttribute("href"), url);
  await find("#otherReport").click();
  await find("#firstRun[aria-current]").waitFor();
  await find("#compareStatus").filter({ hasText: "couldn’t load" }).waitFor();
  assert.equal(await down(), "./policy-study.csv.gz");
  assert.equal(new URL(page.url()).searchParams.get("order"), "1");
  assert(await find("#compareTable").isHidden());
  assert.equal(await find("#overallRows tr").count(), 3);
  assert.deepEqual(archives, []);

  // The active recording remains usable while the other one is still pending.
  await page.unroute(repeat, fail);
  const gate = Promise.withResolvers();
  await page.route(original, async (route) => {
    await gate.promise;
    await route.continue();
  });
  await page.goto(url, { waitUntil: "domcontentloaded" });
  try {
    await find("#secondRun[aria-current]").waitFor();
    assert.equal(await down(), "./policy-repeat.csv.gz");
    assert(await find("#compareStatus").isVisible());
    assert.equal(await find("#overallRows tr").count(), 3);
    assert.equal(await page.evaluate(() => document.documentElement.scrollWidth), 320);
  } finally {
    gate.resolve();
  }
  await find("#compareTable").waitFor();
  assert.equal(await find("#runComparison tbody tr").count(), 2);
  assert.deepEqual(archives, []);
  assert.deepEqual(errors, []);
  console.log("Blocked, pending and recovered report summaries remain isolated");
}

run(exercise).catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
