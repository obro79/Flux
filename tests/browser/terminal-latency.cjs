// node tests/browser/terminal-latency.cjs http://127.0.0.1:PORT
"use strict";
const assert = require("node:assert/strict");
const { readFile } = require("node:fs/promises");
const { mockMarkets, run } = require("./terminal-router.cjs");

async function exercise(page, origin) {
  // Use real wall and monotonic clocks. Only the incoming books are simulated.
  const { depth, errors } = await mockMarkets(page, origin, Date.now());
  const find = (selector) => page.locator(selector);
  const panel = find("#latencyPanel");
  const start = find("#latencyRun");
  const count = find("#latencyCount");
  const delay = find('[data-delay="coinbase"]');
  const save = find("#latencyCSV");
  const open = async () => {
    await find("#routeLatency").click();
    await panel.waitFor();
  };
  async function result() {
    await start.filter({ hasText: /run/i }).waitFor();
    await find("#latencyState")
      .filter({ hasText: /1 of 1/i })
      .waitFor();
    const [download] = await Promise.all([page.waitForEvent("download"), save.click()]);
    const csv = await readFile(await download.path(), "utf8");
    const lines = csv.trim().split(/\r?\n/);
    assert.equal(lines.length, 2);
    const fields = lines[1].split(",");
    return Object.fromEntries(lines[0].split(",").map((key, i) => [key, fields[i]]));
  }
  function changeAsk(sequence_num, quantity) {
    const updates = [{ side: "offer", price_level: "10000", new_quantity: String(quantity) }];
    const events = [{ type: "update", product_id: "BTC-USD", updates }];
    depth.get("coinbase").send(JSON.stringify({ channel: "l2_data", sequence_num, events }));
  }

  await page.goto(origin + "/?view=router&side=buy&asset=BTC&size=3&fees=0,0,0,0");
  await find("#routeState")
    .filter({ hasText: /4\s*\/\s*4/ })
    .waitFor();
  await find("#routeSavings").filter({ hasText: "$3.00" }).waitFor();
  await open();
  assert.equal(await count.inputValue(), "1");
  assert.equal(await delay.inputValue(), "250");
  await start.click();
  const unchanged = await result();
  assert.equal(unchanged.status, "complete");
  assert.equal(Number(unchanged.coinbase_delay_ms), 250);
  assert.equal(Number(unchanged.savings_usd), 3);
  // Leave time for the browser to receive a real WebSocket event between the two observations.
  await delay.fill("5001");
  assert(await start.isDisabled());
  assert(await save.isEnabled());
  assert.match(await find("#latencyScope").innerText(), /250 ms per venue/);
  assert.match(await find("#latencySavings").innerText(), /\$3\.00/);
  await delay.fill("1000");
  assert.match(await find("#latencyState").innerText(), /Next run/);
  await start.click();
  changeAsk(1, 0);
  const moved = await result();
  assert.equal(moved.status, "complete");
  assert.equal(moved.baseline_exchange, "kraken");
  assert.equal(Number(moved.coinbase_delay_ms), 1000);
  assert.equal(Number(moved.coinbase_decision_best_usd), 10000);
  assert.equal(Number(moved.coinbase_arrival_best_usd), 10030);
  assert.doesNotMatch(await find("#policyWhy").innerText(), /Set a delay/);
  assert.equal(Number(moved.quoted_savings_usd), 3);
  assert.equal(Number(moved.savings_usd), -27);
  assert.equal(Number(moved.change_usd), -30);
  assert.match(await find("#latencyQuote").innerText(), /\$3\.00/);
  assert.match(await find("#latencySavings").innerText(), /[-−]\s*\$27\.00/);

  // Restore the cheap lot before starting a new decision. The final trial
  // loses its assigned Coinbase feed and must not report a dollar result.
  changeAsk(2, 1);
  await find("#close").click();
  await panel.waitFor({ state: "hidden" });
  await find("#routeSavings").filter({ hasText: "$3.00" }).waitFor();
  await open();
  await count.selectOption("1");
  await delay.fill("1000");
  await start.click();
  const lost = depth.get("coinbase");
  depth.delete("coinbase");
  await lost.close();
  const disconnected = await result();
  assert.equal(disconnected.status, "unavailable");
  assert.equal(disconnected.savings_usd, "");
  await find("#close").click();
  await find("#routeState")
    .filter({ hasText: /4\s*\/\s*4/ })
    .waitFor();

  await page.setViewportSize({ width: 320, height: 568 });
  await open();
  assert(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth));
  await count.selectOption("10");
  await delay.fill("1000");
  await start.click();
  await start.filter({ hasText: /stop/i }).click();
  await start.filter({ hasText: /run/i }).waitFor();
  assert.match(await find("#latencyState").innerText(), /Stopped · 0 of 10/);
  await find('[data-lag="250"]').click();
  await start.click();
  await find("#trialList button").nth(1).waitFor();
  await find("#trialList button").first().click();
  await find("#trialList button").nth(3).waitFor();
  assert.equal(await find('#trialList [aria-pressed="true"]').innerText(), "1");
  assert.match(await find("#latencyTrial").innerText(), /Trial 1$/);
  assert.equal(await find("#latencyAnnouncement").textContent(), "");
  await start.filter({ hasText: /stop/i }).click();
  const observed = await find("#trialList button").count();
  assert(observed >= 4 && observed < 10);
  assert.equal(await find("#latencyAnnouncement").textContent(), `Stopped · ${observed} of 10 observed`);
  assert(await find("#policyCSV").isEnabled());
  assert.match(await find("#batchSample").innerText(), /positive savings at quote/);
  assert(await find("#batchRange").isVisible());
  assert(await save.isEnabled());
  await count.selectOption("30");
  await delay.fill("1000");
  assert.match(await find("#latencyScope").innerText(), /of 10 observed · 250 ms per venue/);
  assert.match(await find("#latencyState").innerText(), /Next run/);
  const [file] = await Promise.all([page.waitForEvent("download"), find("#latencyJSON").click()]);
  const { verifyReceipt } = await import("../../web/router-receipt.mjs");
  const partial = verifyReceipt(await readFile(await file.path(), "utf8"));
  assert.equal(partial.length, observed);
  assert(partial.every((trial) => trial.delays.coinbase === 250));
  await start.click();
  await start.filter({ hasText: /stop/i }).waitFor();
  await find("#close").click();
  await panel.waitFor({ state: "hidden" });
  await find("#routeSize").fill("5");
  await open();
  await count.selectOption("10");
  await find('[data-lag="50"]').click();
  await start.click();
  await start.filter({ hasText: /run/i }).waitFor();
  assert.match(await find("#batchMissing").innerText(), /10 no baseline/);
  assert(await find("#batchRange").isHidden());
  assert.equal(await find("#batchSample").innerText(), "No comparable trials");
  await find("#close").click();
  await find('[data-view="price"]').click();
  await find("#router").waitFor({ state: "hidden" });
  assert.deepEqual(errors, []);
  console.log("A $3 quoted gain became a $27 loss. Disconnect, CSV, stop and mobile dismissal passed.");
}

run(exercise).catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
