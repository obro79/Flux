// node tests/browser/terminal-replay-fees.cjs http://127.0.0.1:PORT
"use strict";
const assert = require("node:assert/strict");
const { readFile } = require("node:fs/promises");
const { join } = require("node:path");
const { mockMarkets, run } = require("./terminal-router.cjs");

async function exercise(page, origin) {
  const { errors } = await mockMarkets(page, origin);
  const [{ verifyReceipt, executionReceipt, replayTrial }, { policyCSV }, { referenceFees }] =
    await Promise.all([
      import("../../web/router-receipt.mjs"),
      import("../../web/router-policy-trials.mjs"),
      import("../../web/router-fees.mjs"),
    ]);
  const find = (selector) => page.locator(selector);
  const custom = find('[data-reprice="custom"]');
  const bitstamp = find('[data-route-fee="bitstamp"]');
  const apply = find("#applyFees");
  const rates = () => find("#feeEditor [data-route-fee]").evaluateAll((inputs) =>
    Object.fromEntries(inputs.map((input) => [input.dataset.routeFee, Number(input.value)])),
  );
  async function download(selector) {
    const [file] = await Promise.all([page.waitForEvent("download"), find(selector).click()]);
    return readFile(await file.path(), "utf8");
  }

  for (const [width, hash, file] of [
    [320, "decision", "router-decision-example.json"],
    [1440, "replay", "router-example.json"],
  ]) {
    const paired = hash === "decision";
    const url = origin + "/study.html#" + hash;
    const source = await readFile(join(__dirname, "../../web", file), "utf8");
    const original = verifyReceipt(source);
    const saved = original[0].frame.fees;
    const zero = Object.fromEntries(Object.keys(saved).map((id) => [id, 0]));
    const edited = { ...saved, bitstamp: 18.25 };
    await page.goto("about:blank");
    await page.setViewportSize({ width, height: 740 });
    await page.goto(url);
    await custom.waitFor();
    await find('[data-horizon="250"]').click();
    const sheet = await find("#sheet").elementHandle();

    async function edit() {
      await custom.click();
      await find("#sheet[open] #feeEditor").waitFor();
      assert(await sheet.evaluate((el) => el === document.querySelector("#sheet")));
      assert.equal(page.url(), url);
      assert.equal(await find("#feeEditor input[type=checkbox]:visible").count(), 0);
      assert.equal(await find("#feeEditor [data-tier]:visible").count(), 4);
      for (const selector of ["#sheet", "#feeEditor", "#feeEditor .fee-scroll"])
        assert(await find(selector).evaluate((el) => el.scrollWidth <= el.clientWidth + 1), selector);
    }
    async function check(fees) {
      await find('[data-horizon="250"][aria-pressed="true"]').waitFor();
      assert.equal(page.url(), url);
      assert.equal(await find("#policyTrial").isVisible(), paired);
      const expected = original.map(({ frame, delays, arrivals, elapsedMs, history }) =>
        replayTrial({ ...frame, fees, delays, arrivals, elapsedMs, history }),
      );
      const json = await download("#latencyJSON");
      const actual = verifyReceipt(json);
      assert.equal(JSON.parse(json).format, paired ? "flux-execution-v2" : "flux-execution-v1");
      assert(actual.every((trial) => Boolean(trial.decision) === paired));
      assert(json === executionReceipt(expected), "Replay must reprice only the original books and history");
      if (fees === saved) assert(json === source, "Original receipt changed");
      // Exercise the independent CSV export once for a genuinely custom rate.
      // Bursts of duplicate downloads can trigger the browser's automatic limit.
      if (paired && fees === edited) assert.equal(await download("#policyCSV"), policyCSV(expected));
    }

    await edit();
    assert.deepEqual(await rates(), saved);
    await find('[data-tier="bitstamp"]').click();
    await find('#tierPicker [data-rate="40"]').click();
    assert.equal(await bitstamp.inputValue(), "40");
    for (const bad of ["1001", "18.251", ""]) {
      await bitstamp.fill(bad);
      assert(await apply.isDisabled());
      assert.equal(await bitstamp.getAttribute("aria-invalid"), "true");
    }
    await find("#returnToReplay").click();
    await find('[data-reprice="custom"]:focus').waitFor();
    await check(saved);

    for (const [preset, fees] of [["#entryFees", referenceFees], ["#resetFees", zero], [null, edited]]) {
      await edit();
      if (preset) await find(preset).click();
      else {
        await find('#feeEditor [data-volume="1000000"]').click();
        await bitstamp.fill("18.25");
      }
      assert.deepEqual(await rates(), fees);
      await apply.click();
      await check(fees);
    }
    const repriced = await find("#sweepPlot").textContent();
    await edit();
    assert.deepEqual(await rates(), edited);
    await find("#resetFees").click();
    await page.keyboard.press("Escape");
    await find('[data-reprice="custom"]:focus').waitFor();
    assert.equal(await find("#sweepPlot").textContent(), repriced);
    assert.equal(await custom.getAttribute("aria-pressed"), "true");
    await find('[data-reprice="original"]').click();
    await check(saved);
  }
  assert.deepEqual(errors, []);
  console.log("Custom replay fees, cancellation, validation and exact v1/v2 exports passed");
}

run(exercise).catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
