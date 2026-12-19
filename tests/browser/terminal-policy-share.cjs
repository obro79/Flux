// Copy an exact decision in a desktop layout, then reopen it on a small screen.
"use strict";
const assert = require("node:assert/strict");
const { mockMarkets, run } = require("./terminal-router.cjs");

async function exercise(page, origin) {
  const { errors } = await mockMarkets(page, origin);
  await page.addInitScript(() => {
    // Never touch the system clipboard during a test.
    Object.defineProperty(navigator, "clipboard", { value: {
      writeText: async (url) => {
        if (window.denyCopy) throw new Error("Denied by browser");
        window.copiedDecision = url;
      },
    }});
  });
  const find = (s) => page.locator(s);
  await page.goto(origin + "/policy.html?asset=BTC&order=43&series=quoted&delay=250");
  await find("#record .arrival-lines").waitFor();
  const before = await find("#record").innerText();
  await find("#shareDecision").press("Enter");
  await find("#shareResult").filter({ hasText: /copied/i }).waitFor();
  const link = await page.evaluate(() => window.copiedDecision);
  assert.equal(new URL(link).searchParams.get("detail"), "1");
  await page.setViewportSize({ width: 320, height: 640 });
  await page.goto(link);
  await find("#record .arrival-lines").waitFor();
  assert.equal(await find("#record").innerText(), before);
  assert.equal(await find('[data-series="quoted"]').getAttribute("aria-pressed"), "true");
  await page.evaluate(() => { window.denyCopy = true; });
  await find("#shareDecision").click();
  const manual = find("#manualLink");
  await manual.waitFor();
  assert.equal(await manual.inputValue(), link);
  assert(await manual.evaluate((e) => document.activeElement === e && e.selectionEnd === e.value.length));
  await manual.press("Escape");
  assert(await manual.isHidden());
  assert(await find("#shareDecision").evaluate((e) => document.activeElement === e));
  await find("#showSwitches").click();
  await find("#shareDecision").click();
  const switched = new URL(await manual.inputValue());
  assert(!switched.searchParams.has("order"));
  assert.equal(switched.searchParams.get("switch"), "1");
  await find("#next").click();
  assert(await manual.isHidden());
  assert.deepEqual(errors, []);
  console.log("Share, phone deep link, denied clipboard, focus return and stale-link cleanup passed");
}

run(exercise).catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
