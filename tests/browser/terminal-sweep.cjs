// node tests/browser/terminal-sweep.cjs http://127.0.0.1:PORT
"use strict";
const assert = require("node:assert/strict");
const { readFile } = require("node:fs/promises");
const { setTimeout: wait } = require("node:timers/promises");
const { mockMarkets, run } = require("./terminal-router.cjs");

const horizons = [0, 50, 100, 250, 500, 1000, 2000];
const venues = ["coinbase", "kraken", "bitstamp", "bitfinex"];

function checkSweep(csv) {
  const [header, ...lines] = csv.trimEnd().split(/\r?\n/);
  const keys = header.split(",");
  assert.equal(lines.length, horizons.length);
  const rows = lines.map((line) => {
    const fields = line.split(",");
    assert.equal(fields.length, keys.length);
    return Object.fromEntries(keys.map((key, i) => [key, fields[i]]));
  });
  const decision = Date.parse(rows[0].decision_at_utc);
  assert(Number.isFinite(decision));
  const fixed = keys.filter((key) => /decision_|^quoted_|_allocated_base$|_fee_bps$/.test(key));
  for (const [i, row] of rows.entries()) {
    const delay = horizons[i];
    for (const key of fixed) assert.equal(row[key], rows[0][key], key + " changed at " + delay);
    assert.equal(row.status, "complete");
    assert.equal(row.baseline_exchange, "kraken");
    assert.equal(row.product_id, "BTC-USD");
    assert.equal(row.side, "buy");
    assert.equal(row.requested_base, "3");
    assert.equal(row.quoted_savings_usd, "3");
    assert.equal(row.coinbase_allocated_base, "1");
    assert.equal(row.kraken_allocated_base, "2");
    for (const venue of venues) {
      assert.equal(row[venue + "_delay_ms"], String(delay));
      assert.equal(Date.parse(row[venue + "_target_at_utc"]) - decision, delay);
    }
    // The 500 ms cutoff may fall on either side of actual socket delivery.
    if (delay <= 250) assert.equal(row.savings_usd, "3");
    if (delay >= 1000) assert.equal(row.savings_usd, "-27");
    assert.equal(row.coinbase_arrival_best_usd, row.savings_usd === "3" ? "10000" : "10030");
  }
  const move = rows.findIndex((row) => row.savings_usd === "-27");
  assert(rows.slice(0, move).every((row) => row.savings_usd === "3"));
  assert(rows.slice(move).every((row) => row.savings_usd === "-27"));
}

async function exercise(page, origin) {
  const [{ verifyReceipt }, { trialCSV }] = await Promise.all([
    import("../../web/router-receipt.mjs"),
    import("../../web/router-trials.mjs"),
  ]);
  const { depth, errors } = await mockMarkets(page, origin, Date.now());
  const find = (selector) => page.locator(selector);
  async function download(selector) {
    const [file] = await Promise.all([page.waitForEvent("download"), find(selector).click()]);
    return readFile(await file.path(), "utf8");
  }

  await page.goto(origin + "/?view=router&side=buy&asset=BTC&size=3&fees=0,0,0,0");
  await find("#routeState")
    .filter({ hasText: /4\s*\/\s*4/ })
    .waitFor();
  await find("#routeSavings").filter({ hasText: "$3.00" }).waitFor();
  await find("#routeLatency").click();
  await find("#latencyCount").selectOption("30");
  await find("#sweepMode").click();
  await find("#latencyRun").click();
  await find("#latencyRun").filter({ hasText: "Stop" }).click();
  assert.equal(await find("#latencyState").innerText(), "Sweep stopped");
  assert(await find("#latencyJSON").isDisabled());
  await find("#latencyRun").click();
  // One actual two-second observation. Delete the best ask after the 250 ms sample.
  await wait(350);
  const updates = [{ side: "offer", price_level: "10000", new_quantity: "0" }];
  const events = [{ type: "update", product_id: "BTC-USD", updates }];
  depth.get("coinbase").send(JSON.stringify({ channel: "l2_data", sequence_num: 1, events }));
  await find("#sweepResults").waitFor();

  const csv = await download("#latencyCSV");
  checkSweep(csv);
  const receipt = await download("#latencyJSON");
  const trials = await verifyReceipt(receipt);
  assert.equal(trials.length, horizons.length);
  assert.equal(trialCSV(trials), csv, "Replayed receipt must reproduce the downloaded CSV");

  await page.setViewportSize({ width: 320, height: 568 });
  await find('[data-horizon="0"]').click();
  assert.match(await find("#latencySavings").innerText(), /^\+?\$3\.00$/);
  await find('[data-horizon="2000"]').click();
  assert.match(await find("#latencySavings").innerText(), /[-−]\s*\$27\.00/);
  assert(
    await page.evaluate(() => {
      const sheet = document.getElementById("sheet");
      return document.documentElement.scrollWidth <= innerWidth && sheet.scrollWidth <= sheet.clientWidth + 1;
    }),
    "Sweep overflow at 320px",
  );
  await find("#venueMode").click();
  assert(await find("#sweepResults").isVisible());
  assert.match(await find("#latencyState").innerText(), /Next run/);
  assert.match(await find("#latencyScope").innerText(), /Previous run · Delay sweep/);
  await find('[data-horizon="50"]').press("End");
  assert.match(await find("#latencyTrial").innerText(), /2,000 ms/);
  assert.equal(await download("#latencyJSON"), receipt);
  await find("#latencyCount").waitFor();
  assert.equal(await find('[data-delay="coinbase"]').inputValue(), "250");
  await find("#sweepMode").click();
  await find("#latencyRun").click();
  await find("#latencyRun").filter({ hasText: "Stop" }).click();
  assert.equal(await find("#latencyState").innerText(), "Sweep stopped");
  assert.equal(await download("#latencyCSV"), csv);

  // Kraken alone is now cheapest. It fills the zero-delay order, then disconnects.
  await find("#latencyRun").click();
  const kraken = depth.get("kraken");
  depth.delete("kraken");
  await kraken.close();
  await find("#latencyState")
    .filter({ hasText: /7 delays/ })
    .waitFor();
  const zero = find('[data-horizon="0"]');
  const missing = find('[data-horizon="2000"]');
  assert.equal(await zero.locator(".sweep-value").innerText(), "$0.00");
  assert(await zero.locator(".sweep-value").isVisible());
  assert(await zero.locator(".sweep-track span").isVisible());
  assert.match(await zero.getAttribute("aria-label"), /\$0\.00/);
  assert.equal(await missing.locator(".sweep-value").innerText(), "Lost feed");
  assert(await missing.locator(".sweep-value").isVisible());
  assert(await missing.locator(".sweep-track span").isHidden());
  assert.match(await missing.getAttribute("aria-label"), /No comparison · Lost feed/);
  assert(await find("#sheet").evaluate((sheet) => sheet.scrollWidth <= sheet.clientWidth + 1));
  await find("#close").click();
  await find("#latencyPanel").waitFor({ state: "hidden" });
  assert.deepEqual(errors, []);
  console.log("Seven horizons shared one decision. Verified the $3 to −$27 move and replayed the CSV.");
}

run(exercise).catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
