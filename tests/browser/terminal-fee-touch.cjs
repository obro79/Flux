// node tests/browser/terminal-fee-touch.cjs http://127.0.0.1:PORT
"use strict";
const assert = require("node:assert/strict");
const { mockMarkets, run } = require("./terminal-router.cjs");

async function exercise(desktop, origin) {
  const page = await desktop
    .context()
    .browser()
    .newPage({
      viewport: { width: 320, height: 568 },
      isMobile: true,
      hasTouch: true,
      serviceWorkers: "block",
      reducedMotion: "reduce",
    });
  const now = Date.now();
  const { errors } = await mockMarkets(page, origin, now);
  await page.clock.setFixedTime(new Date(now));
  const find = (selector) => page.locator(selector);
  const tier = find('[data-tier="kraken"]');
  const rate = find('[data-route-fee="kraken"]');
  const picker = find("#tierPicker[open]");

  // Check both edges after scrolling, including links we must not follow.
  async function checkReach(dialog) {
    const blocked = await dialog.evaluate(async (root) => {
      await document.fonts.ready;
      const controls = root.querySelectorAll("button:enabled, input:enabled, a[href], summary");
      const failures = [];
      for (const el of controls) {
        if (!el.getClientRects().length) continue;
        el.scrollIntoView({ block: "center", inline: "nearest", behavior: "instant" });
        const { left, right, top, bottom } = el.getBoundingClientRect();
        const hit = (y) => el.contains(document.elementFromPoint((left + right) / 2, y));
        const fits = left >= 0 && right <= innerWidth && top >= 0 && bottom <= innerHeight;
        if (!fits || ![top + 2, (top + bottom) / 2, bottom - 2].every(hit))
          failures.push(el.id || el.getAttribute("aria-label") || el.textContent.trim());
      }
      return failures;
    });
    assert.deepEqual(blocked, [], "Obscured controls at " + page.viewportSize().width + "px: " + blocked);
  }

  await page.goto(origin + "/?view=router&asset=BTC&size=3&fees=20,9.35,40,0");
  await find("#routeFees").tap();
  await find("#feeEditor").waitFor();
  await checkReach(find("#sheet[open]"));
  await find("#feeEditor summary").tap();
  await find("#feeEditor details[open]").waitFor();
  await page.setViewportSize({ width: 568, height: 320 });
  await checkReach(find("#sheet[open]"));
  await find("#entryFees").tap();
  assert.equal(await rate.inputValue(), "80");
  await tier.tap();
  await checkReach(picker);
  assert(await picker.locator(".tier-list").evaluate((list) => list.scrollTop > 0));
  await picker.locator(".tier-list button").last().tap();
  assert.equal(await rate.inputValue(), "5");
  await tier.tap();
  await picker.locator('[data-rate=""]').tap();
  assert.equal(await rate.inputValue(), "9.35");
  await find("#applyFees").tap();
  await find("#sheet").waitFor({ state: "hidden" });
  assert.equal(new URL(page.url()).searchParams.get("fees"), "60,9.35,40,0");
  assert.deepEqual(errors, []);
  console.log("Phone fee controls, last Kraken tier and custom rate restoration passed");
}

run(exercise).catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
