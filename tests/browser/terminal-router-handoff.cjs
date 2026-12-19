// node tests/browser/terminal-router-handoff.cjs http://127.0.0.1:PORT
"use strict";
const assert = require("node:assert/strict");
const { readFile } = require("node:fs/promises");
const { setTimeout: wait } = require("node:timers/promises");
const { mockMarkets, run } = require("./terminal-router.cjs");

async function exercise(page, origin) {
  const [{ verifyReceipt }, { referenceFees }, { policyCSV }, { trialCSV }] = await Promise.all([
    import("../../web/router-receipt.mjs"),
    import("../../web/router-fees.mjs"),
    import("../../web/router-policy-trials.mjs"),
    import("../../web/router-trials.mjs"),
  ]);
  const { depth, errors } = await mockMarkets(page, origin, Date.now());
  const find = (selector) => page.locator(selector);
  const router = origin + "/?view=router&asset=BTC&size=3&fees=0,0,0,0&delays=250,250,250,250";
  async function start() {
    await page.goto(router);
    await find("#routeState").filter({ hasText: /4\s*\/\s*4/ }).waitFor();
    await find("#routeSavings").filter({ hasText: "$3.00" }).waitFor();
  }
  async function download(selector) {
    const [file] = await Promise.all([page.waitForEvent("download"), find(selector).click()]);
    return readFile(await file.path(), "utf8");
  }
  async function upload(text) {
    await find("#openReceipt").setInputFiles({
      name: "orders.json",
      mimeType: "application/json",
      buffer: Buffer.from(text),
    });
  }
  async function replay(text) {
    await upload(text);
    await find("#sheet").waitFor();
    assert.equal(await find("#sheetTitle").innerText(), "Routing replay");
    await find("#policyTrial").waitFor();
    assert.match(await find("#replaySource").innerText(), /source unverified|unverified source/i);
    assert.match(await find("#replayScope").innerText(), /no orders|read.only/i);
  }
  async function amounts(quote, aware, delta) {
    const expected = { priceArrival: quote, awareArrival: aware, policyDelta: delta };
    for (const [id, value] of Object.entries(expected)) {
      const element = find("#" + id);
      await element.waitFor();
      const label = (await element.innerText()).replace("−", "-").replace(/^\+/, "");
      assert.equal(label, (value < 0 ? "-" : "") + "$" + Math.abs(value).toFixed(2), id);
    }
  }
  async function mobileLayout() {
    assert(await page.evaluate(() => {
      const sheet = document.getElementById("sheet");
      return document.documentElement.scrollWidth <= innerWidth && sheet.scrollWidth <= sheet.clientWidth + 1;
    }), "Replay overflows the mobile viewport");
  }
  async function close() {
    await find("#close").click();
    await find("#latencyPanel").waitFor({ state: "detached" });
  }
  async function allocations(baseline, planned) {
    assert.equal(await find("#policyBaseline").innerText(), baseline);
    for (const [venue, size] of Object.entries(planned)) {
      const cell = find(`#latencyVenues [data-observation="${venue}"] [data-value="split"]`);
      assert.equal(await cell.textContent(), size, venue + " planned quantity");
    }
  }

  // Use a fresh set of mock connections for the longer risk test so the
  // sweep and file downloads cannot consume the ten-second freshness limit.
  await start();
  await find("#routeLatency").click();
  await find("#sweepMode").click();
  await find("#latencyRun").click();
  await find("#sweepResults").waitFor();
  const sweep = await download("#latencyJSON");
  const horizons = verifyReceipt(sweep);
  assert.equal(horizons.length, 7);
  assert(horizons.every((row) => row.decision && Array.isArray(row.history)));

  // Inspecting another trial in the replay must not move the live selection.
  await find("#venueMode").click();
  await find('[data-lag="50"]').click();
  await find("#latencyCount").selectOption("10");
  await find("#latencyRun").click();
  await find("#trialList button").nth(9).waitFor();
  const pinned = find("#trialList button").nth(2);
  await pinned.click();
  const stamp = await find("#latencyDecision").innerText();
  await find("#reviewRun").click();
  await find("#returnToTest").waitFor();
  assert.equal(await pinned.getAttribute("aria-pressed"), "true");
  await find("#trialList button").nth(6).click();
  assert.equal(await pinned.getAttribute("aria-pressed"), "false");
  await find("#returnToTest").click();
  assert.equal(await pinned.getAttribute("aria-pressed"), "true");
  assert.equal(await find("#latencyDecision").innerText(), stamp);

  await page.goto(origin + "/study.html");
  await page.setViewportSize({ width: 320, height: 568 });
  await replay(sweep);
  await find("#sweepPlot[data-paired]").waitFor();
  await mobileLayout();
  await find('[data-horizon="1000"]').click();
  await find("#mixDelays").click();
  await find('[data-mix="coinbase"]').selectOption("250");
  await find("#policyTrial").waitFor();
  const mixed = verifyReceipt(await download("#latencyJSON"));
  assert.equal(mixed.length, 1);
  assert.equal(mixed[0].frame.asOf, horizons[0].frame.asOf);
  assert.equal(mixed[0].delays.coinbase, 250);
  assert.equal(mixed[0].delays.kraken, 1000);
  assert.deepEqual(mixed[0].arrivals.coinbase, horizons[3].arrivals.coinbase);
  assert(mixed[0].decision && Array.isArray(mixed[0].history));
  assert.equal(await download("#policyCSV"), policyCSV(mixed));
  await close();

  await page.setViewportSize({ width: 1440, height: 920 });
  await start();
  let sequence = 0;
  function bestAsk(size) {
    const updates = [{ side: "offer", price_level: "10000", new_quantity: String(size) }];
    const events = [{ type: "update", product_id: "BTC-USD", updates }];
    depth.get("coinbase").send(JSON.stringify({ channel: "l2_data", sequence_num: ++sequence, events }));
  }
  // A $30 adverse move on one BTC exceeds the $3 split advantage. End
  // with the cheap level visible, then remove it only after the plan locks.
  for (let i = 0; i < 16; i++) {
    await wait(250);
    bestAsk(i % 2);
  }
  await find('#policyState[data-reason="risk"]').waitFor();
  await find("#routeLatency").click();
  await find('[data-delay="coinbase"]').fill("300");
  await find("#latencyRun").click();
  bestAsk(0);
  await amounts(-27, 0, 27);
  const json = await download("#latencyJSON");
  const comparison = await download("#policyCSV");
  const quote = await download("#latencyCSV");
  assert.equal(JSON.parse(json).format, "flux-execution-v2");
  const original = verifyReceipt(json);
  assert.equal(original.length, 1);
  assert.equal(original[0].decision.reason, "risk");
  assert.equal(original[0].frame.result.baseline, "kraken");
  assert.equal(comparison, policyCSV(original));
  assert.equal(quote, trialCSV(original));

  await page.setViewportSize({ width: 320, height: 568 });
  const split = { coinbase: "1", kraken: "2", bitfinex: "—" };
  const title = await find("#sheetTitle").innerText();
  const description = () => find("#sheet").getAttribute("aria-describedby");
  const testDescription = await description();
  const custom = find('[data-reprice="custom"]');
  const rate = find('[data-route-fee="coinbase"]');
  await allocations("Kraken", split);
  for (const exit of ["Escape", "Back"]) {
    await find("#reviewRun").click();
    await find("#returnToTest:focus").waitFor();
    assert.equal(await find("#sheetTitle").innerText(), "Routing replay");
    assert.equal(await find('[data-reprice="original"]').getAttribute("aria-pressed"), "true");
    await amounts(-27, 0, 27);
    await allocations("Kraken", split);
    await mobileLayout();

    // Closing the tier picker keeps the draft. Leaving the fee editor discards it.
    assert.equal(await description(), "replaySource replayScope");
    await custom.click();
    await find("#returnToReplay:focus").waitFor();
    assert.equal(await find("#returnToTest").count(), 0);
    await rate.fill("12.34");
    await find('[data-tier="coinbase"]').click();
    await find("#tierPicker[open]").waitFor();
    if (exit === "Escape") await page.keyboard.press("Escape");
    else await find("#tierPicker .tier-title button").click();
    await find('[data-tier="coinbase"]:focus').waitFor();
    assert.equal(await rate.inputValue(), "12.34");
    assert.equal(await description(), "feeGuidance");
    await mobileLayout();
    if (exit === "Escape") await page.keyboard.press("Escape");
    else await find("#returnToReplay").click();
    await find('[data-reprice="custom"]:focus').waitFor();
    assert.equal(await description(), "replaySource replayScope");
    assert.equal(await custom.getAttribute("aria-pressed"), "false");
    await amounts(-27, 0, 27);
    await custom.click();
    assert.equal(await rate.inputValue(), "0");
    await find("#returnToReplay").click();
    await find('[data-reprice="custom"]:focus').waitFor();

    await find('[data-reprice="entry"]').click();
    await amounts(0, 0, 0);
    await allocations("Bitfinex", { coinbase: "—", kraken: "—", bitfinex: "3" });
    await mobileLayout();
    if (exit === "Escape") await page.keyboard.press("Escape");
    else {
      await find('[data-reprice="original"]').click();
      await amounts(-27, 0, 27);
      await allocations("Kraken", split);
      await find("#returnToTest").click();
    }
    await find("#reviewRun:focus").waitFor();
    assert.equal(await description(), testDescription);
    assert.equal(await find("#sheetTitle").innerText(), title);
    assert.equal(await find("#returnToTest").count(), 0);
    assert.equal(await find('[data-delay="coinbase"]').inputValue(), "300");
    await amounts(-27, 0, 27);
    await allocations("Kraken", split);
    await mobileLayout();
    assert.equal(await download("#latencyJSON"), json);
  }

  await page.goto(origin + "/study.html");
  // Nothing after the study loads needs the server, including re-export.
  await page.context().setOffline(true);
  await replay(json);
  await amounts(-27, 0, 27);
  await mobileLayout();
  assert.equal(await download("#policyCSV"), comparison);
  assert.equal(await download("#latencyCSV"), quote);
  assert.equal(await download("#latencyJSON"), json);

  // At entry fees Bitfinex alone wins both decisions on these same books.
  await find('[data-reprice="entry"]').click();
  assert.match(await find("#replaySource").innerText(), /recalculated scenario/i);
  await amounts(0, 0, 0);
  const repriced = verifyReceipt(await download("#latencyJSON"));
  assert.deepEqual(repriced[0].frame.fees, referenceFees);
  assert.deepEqual(repriced[0].frame.snapshot, original[0].frame.snapshot);
  assert.deepEqual(repriced[0].arrivals, original[0].arrivals);
  assert.equal(repriced[0].frame.result.baseline, "bitfinex");
  assert.equal(repriced[0].decision.reason, "single");
  assert.equal(await download("#policyCSV"), policyCSV(repriced));
  await find('[data-reprice="original"]').click();
  await amounts(-27, 0, 27);
  await close();

  const damaged = JSON.parse(json);
  damaged.expectedPolicyCSV = damaged.expectedPolicyCSV.replace(",risk,", ",edge,");
  assert.notEqual(damaged.expectedPolicyCSV, comparison);
  await upload(JSON.stringify(damaged));
  await find("#receiptError").filter({ hasText: /verify|mismatch|differ/i }).waitFor();
  assert.equal(await find("#sheet").isVisible(), false);
  assert.deepEqual(errors, []);
  console.log("Paired mobile replay preserved the $27 switch, both CSVs and JSON, and rejected edited results");
}

run(exercise).catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
