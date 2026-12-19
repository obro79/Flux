// node tests/browser/terminal-router-inspect.cjs http://127.0.0.1:PORT
"use strict";
const assert = require("node:assert/strict");
const { mockMarkets, run } = require("./terminal-router.cjs");

async function exercise(page, origin) {
  const now = Date.now();
  const { errors } = await mockMarkets(page, origin, now);
  await page.clock.setFixedTime(new Date(now));
  await page.emulateMedia({ reducedMotion: "reduce" });
  const find = (selector) => page.locator(selector);
  const close = async () => {
    await page.keyboard.press("Escape");
    await find("#sheet").waitFor({ state: "hidden" });
  };
  const fits = async () =>
    assert(await find("#sheet").evaluate((el) => el.scrollWidth <= el.clientWidth), "Sheet overflow");
  await page.goto(origin + "/?view=router&asset=BTC&side=buy&size=3&fees=10,20,30,&venues=coinbase");
  await find("#routeFees").press("Enter");
  const apply = find("#applyFees");
  const fee = find('[data-route-fee="coinbase"]');
  const enable = find('[data-enabled="coinbase"]');
  assert.equal(await find(".fee-warning").count(), 2);
  assert.equal(await find("[data-enabled]:checked").count(), 0);
  assert.equal(await fee.inputValue(), "");
  assert.equal(await find('.fee-presets [aria-pressed="true"]').count(), 0);
  assert.equal(await find('[data-tier="coinbase"] span').innerText(), "Choose tier");
  assert(await apply.isDisabled());
  await enable.press("Space");
  await find('[data-tier="coinbase"]').click();
  assert.equal(await find('#tierPicker [aria-checked="true"]').count(), 0);
  await page.keyboard.press("Escape");
  await find("#tierPicker").waitFor({ state: "hidden" });
  await find('[data-enabled="kraken"]').press("Space");
  assert(await apply.isDisabled());
  assert.equal(await find(".fee-warning").count(), 1);
  await find("#resetFees").press("Enter");
  assert(await apply.isEnabled());
  assert.equal(await find(".fee-warning").count(), 0);
  await fee.fill("0.001");
  assert.equal(await fee.getAttribute("aria-invalid"), "true");
  assert(await apply.isDisabled());
  await enable.press("Space");
  await enable.press("Space");
  assert.equal(await fee.inputValue(), "0.001");
  await fee.fill("0");
  await page.setViewportSize({ width: 320, height: 568 });
  await fits();
  assert.equal(await find(".fee-presets button:visible").count(), 4);
  await apply.press("Enter");
  await find("#sheet").waitFor({ state: "hidden" });
  await page.setViewportSize({ width: 1440, height: 920 });
  await find("#routeState").filter({ hasText: /2\s*\/\s*2/ }).waitFor();
  await find("#routeFreeze").click();
  await page.clock.setFixedTime(new Date(now + 15000));
  await find("#routeInspect").press("Enter");
  const source = (id) => find(`#routeSources [data-source="${id}"]`);
  assert.match(await find("#routeDetails time").innerText(), /Frozen.*UTC/);
  assert.equal(await source("coinbase").locator('[data-cell="age"]').innerText(), "0 ms");
  assert.equal(await source("coinbase").locator('[data-cell="alone"]').innerText(), "3");
  assert.equal(await source("coinbase").locator('[data-cell="chosen"]').innerText(), "1");
  assert.equal(await source("kraken").locator('[data-cell="chosen"]').innerText(), "2");
  assert.match(await source("bitstamp").innerText(), /Off in Fees/);
  await close();
  await find("#routeSize").fill("9");
  await find("#routeInspect").click();
  assert.equal(await find(".unfilled dd").innerText(), "1 BTC");
  for (const width of [1440, 540, 320]) {
    await page.setViewportSize({ width, height: 680 });
    await fits();
  }
  await close();
  assert.deepEqual(errors, []);
  console.log("Fee recovery, keyboard editing, frozen allocation, exclusions and partial depth passed");
}

run(exercise).catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
