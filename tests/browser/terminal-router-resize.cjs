// node tests/browser/terminal-router-resize.cjs http://127.0.0.1:PORT
"use strict";
const assert = require("node:assert/strict");
const { mockMarkets, run } = require("./terminal-router.cjs");

async function exercise(page, origin) {
  const now = Date.now();
  const { depth, errors } = await mockMarkets(page, origin, now);
  await page.clock.setFixedTime(new Date(now));
  await page.emulateMedia({ reducedMotion: "reduce" });
  const find = (selector) => page.locator(selector);

  async function resize(width, height) {
    await page.setViewportSize({ width, height });
    await page.evaluate(() => new Promise((resolve) => requestAnimationFrame(() => requestAnimationFrame(resolve))));
    const overflow = await page.evaluate(() => {
      const root = document.documentElement;
      const panels = document.querySelectorAll("#router, #sheet[open]");
      return Math.max(root.scrollWidth - innerWidth, ...Array.from(panels, (el) => el.scrollWidth - el.clientWidth));
    });
    assert(overflow <= 0, `${width}×${height} has ${overflow}px horizontal overflow`);
  }

  // Check real hit targets, including controls below the fold and under sticky headers.
  async function reachable(selector) {
    const control = find(selector);
    await control.waitFor();
    const bounds = await control.evaluate((el) => {
      el.scrollIntoView({ block: "center", behavior: "instant" });
      const { left, top, right, bottom, width, height } = el.getBoundingClientRect();
      const hit = document.elementFromPoint(left + width / 2, top + height / 2);
      return {
        inside: left >= 0 && top >= 0 && right <= innerWidth && bottom <= innerHeight,
        exposed: el.contains(hit),
      };
    });
    assert.deepEqual(bounds, { inside: true, exposed: true }, selector + " at " + JSON.stringify(page.viewportSize()));
  }

  async function frozenQuote() {
    return page.evaluate(() => {
      const number = (el) => Number(el.textContent.replaceAll(",", "").match(/[+-]?[\d.]+/)?.[0]);
      const rows = Array.from(document.querySelectorAll("#routeRows [data-route-venue]"));
      return {
        size: document.querySelector("#routeSize").value,
        average: number(document.querySelector("#routeAverage")),
        savings: number(document.querySelector("#routeSavings")),
        allocations: Object.fromEntries(rows.map((row) => [
          row.dataset.routeVenue, row.querySelector('[data-field="allocation"]').textContent.trim(),
        ])),
        held: document.querySelector("#routeFreeze").getAttribute("aria-pressed"),
      };
    });
  }

  await page.goto(origin + "/?view=router&asset=BTC&side=buy&size=3&fees=0,0,0,0&policy=price");
  await find("#routeState").filter({ hasText: "4/4 Live" }).waitFor();
  assert.equal(depth.size, 4);
  await find("#routeFreeze").click();
  const held = await frozenQuote();
  assert.equal(held.held, "true");
  assert.equal(held.size, "3");
  assert.equal(held.average, 10002);
  assert.equal(held.savings, 3);
  assert.equal(Object.keys(held.allocations).length, 4);

  // Coinbase can now fill the whole order. Only resuming should reveal that change.
  const updates = [{ side: "offer", price_level: "10000", new_quantity: "3" }];
  const events = [{ type: "update", product_id: "BTC-USD", updates }];
  depth.get("coinbase").send(JSON.stringify({ channel: "l2_data", sequence_num: 1, events }));
  for (const [width, height] of [[390, 844], [320, 568], [768, 1024], [844, 390]]) {
    await resize(width, height);
    assert.deepEqual(await frozenQuote(), held);
    for (const selector of ["#routeFreeze", "#routeCSV", "#routeFees", "#routeSize"]) await reachable(selector);
    const size = await find("#routeSize").boundingBox();
    assert(size.height >= 32 && size.width >= 24, "Size field should fill the control");
  }

  const fees = find("#routeFees");
  await fees.press("Enter");
  await find("#sheet[open]").waitFor();
  const venue = find('[data-enabled="bitfinex"]');
  const fee = find('[data-route-fee="coinbase"]');
  await venue.press("Space");
  await fee.fill("0.001");
  for (const [width, height] of [[844, 390], [320, 568], [1366, 768]]) {
    await resize(width, height);
    assert.deepEqual(await frozenQuote(), held);
    assert.equal(await venue.isChecked(), false);
    assert.equal(await fee.inputValue(), "0.001");
    assert.equal(await fee.getAttribute("aria-invalid"), "true");
    assert(await find("#applyFees").isDisabled());
    await reachable("#entryFees");
    await reachable("#applyFees");
    if (height <= 568) {
      await reachable("#feeEditor summary");
      assert(await find(".fee-scroll").evaluate((el) => el.scrollTop > 0), "Expected scrolling in the fee dialog");
      assert(await find("#sheet").evaluate((el) => el.scrollTop === 0), "Fee controls must stay fixed");
    }
    await reachable("#close");
  }
  await fee.fill("1.25");
  assert(await find("#applyFees").isEnabled());
  await page.keyboard.press("Escape");
  await find("#sheet").waitFor({ state: "hidden" });
  assert(await fees.evaluate((el) => document.activeElement === el), "Escape should return focus to Fees");
  assert.deepEqual(await frozenQuote(), held);
  await reachable("#routeFreeze");
  await find("#routeFreeze").click();
  await find("#routeState").filter({ hasText: "4/4 Live" }).waitFor();
  await find("#routeAverage").filter({ hasText: /10,?000/ }).waitFor();
  assert.deepEqual(errors, []);
  console.log("Frozen quote, fee validation, scrolling, focus and live recovery survived viewport changes");
}

run(exercise).catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
