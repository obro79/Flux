// node tests/browser/terminal-keyboard.cjs http://127.0.0.1:PORT
"use strict";
const assert = require("node:assert/strict");
const { mockMarkets, run } = require("./terminal-router.cjs");

async function exercise(page, origin) {
  const { errors } = await mockMarkets(page, origin, Date.now());
  const find = (s) => page.locator(s);
  const sheet = find("#sheet");
  await page.setViewportSize({ width: 390, height: 844 });
  await page.goto(origin + "/?view=router&asset=BTC&size=3");
  await find("#routeState").filter({hasText: "4/4"}).waitFor();
  await page.emulateMedia({ reducedMotion: "reduce" });

  // Simulate a keyboard that leaves the layout viewport untouched, as on iOS.
  async function visibleHeight(height, top = 0, scale = 1) {
    await page.evaluate(async ({ height, top, scale }) => {
      for (const [key, value] of Object.entries({ height, offsetTop: top, scale })) {
        Object.defineProperty(visualViewport, key, { configurable: true, value });
      }
      visualViewport.dispatchEvent(new Event("resize"));
      await new Promise((resolve) => requestAnimationFrame(() => requestAnimationFrame(resolve)));
    }, { height, top, scale });
  }
  async function exposed(selector) {
    const visible = await find(selector).evaluate((node) => {
      const { offsetTop, height } = visualViewport;
      const { top, bottom, left, width } = node.getBoundingClientRect();
      const hit = (y) => node.contains(document.elementFromPoint(left + width / 2, y));
      return top >= offsetTop - 1 && bottom <= offsetTop + height + 1 && hit(top+2) && hit(bottom-2);
    });
    assert(visible, selector + " is outside the usable viewport or obscured");
  }
  async function dismiss() {
    await page.keyboard.press("Escape");
    await sheet.waitFor({ state: "hidden" });
    await page.waitForFunction(() => !document.getElementById("sheet").hasAttribute("data-keyboard"));
    assert.equal(await sheet.evaluate(el => el.style.maxHeight), "");
    await visibleHeight(844);
  }

  const last = '[data-route-fee="bitfinex"]';
  await find("#routeFees").click();
  await find(last).focus();
  for (const [height, offset] of [[440, 0], [345, 75], [214, 20]]) {
    await visibleHeight(height, offset);
    await exposed(last);
    await exposed("#applyFees");
    await exposed("#close");
  }
  await find(last).fill("1.234");
  await exposed("#feeNote-bitfinex");
  await find(last).fill("1.23");
  assert(await find("#applyFees").isEnabled());
  await visibleHeight(350, 80, 2);
  assert.equal(await sheet.getAttribute("data-keyboard"), null, "Pinch zoom must remain native");
  await visibleHeight(404);
  await dismiss();

  await find("#routeLatency").click();
  const delay = '[data-delay="bitfinex"]';
  await find(delay).focus();
  await visibleHeight(300, 40);
  await exposed(delay);
  await dismiss();

  await find("#pair").click();
  await find(".market-search input").focus();
  await visibleHeight(220, 10);
  await exposed(".market-search input");
  await exposed("#close");
  assert(await find("#market-results").evaluate(el => el.clientHeight >= 48));
  await dismiss();
  assert.deepEqual(errors, []);
  console.log("Phone keyboard insets, focus, zoom and cleanup passed for fees, delays and search");
}
run(exercise).catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
