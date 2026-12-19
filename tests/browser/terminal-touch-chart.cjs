// node tests/browser/terminal-touch-chart.cjs http://127.0.0.1:PORT
"use strict";
const assert = require("node:assert/strict");
const { mockMarkets, run } = require("./terminal-router.cjs");

async function exercise(desktop, origin) {
  const page = await desktop.context().browser().newPage({
    hasTouch: true, serviceWorkers: "block", viewport: { width: 390, height: 844 },
  });
  const now = Date.parse("2026-05-20T12:01:00Z");
  const { errors } = await mockMarkets(page, origin, now);
  await page.clock.setFixedTime(new Date(now));
  await page.goto(origin + "/?asset=BTC&minutes=1&size=3&fees=0,0,0,0");
  const find = (selector) => page.locator(selector);
  const width = (width) => page.setViewportSize({ width, height: 844 });
  const chart = find("#chart");
  const tap = { position: { x: 60, y: 115 } };
  const shortcut = async (selector, key, modifier) => {
    // Inspect cancellation without actually navigating away or changing browser zoom.
    const allowed = await find(selector).evaluate((node, [key, modifier]) =>
      node.dispatchEvent(new KeyboardEvent("keydown", {
        key, [modifier]: true, bubbles: true, cancelable: true,
      })), [key, modifier]);
    assert(allowed, selector + " swallowed " + modifier + "+" + key);
  };
  await find('#chart[aria-label*="12:00 UTC"]').waitFor();
  await chart.tap(tap);
  await find('#chart[aria-label*="11:59 UTC"]').waitFor();
  await chart.press("Escape");
  await find('#chart[aria-label*="12:00 UTC"]').waitFor();
  await find('[data-span="1"]').click();
  await shortcut("#chart", "=", "ctrlKey");
  await shortcut("#chart", "-", "metaKey");
  assert.equal(await find('[data-span="1"]').getAttribute("aria-pressed"), "true");

  await find('[data-view="depth"]').tap();
  const depth = find("#depthChart");
  await find('#depthChart[aria-label*="asks."]').waitFor();
  const summary = await depth.getAttribute("aria-label");
  await depth.tap(tap);
  await find('#depthChart[aria-label*="$"]').waitFor();
  await shortcut("#depthChart", "ArrowLeft", "altKey");
  await depth.press("Escape");
  await page.waitForFunction((text) => document.querySelector("#depthChart").ariaLabel === text, summary);
  await depth.tap(tap);
  await find('#depthChart[aria-label*="$"]').waitFor();
  await find("#expand").focus();
  await page.waitForFunction((text) => document.querySelector("#depthChart").ariaLabel === text, summary);

  await width(820);
  await find('[data-view="price"]').click();
  await find('[data-tool="level"]').click();
  await chart.tap(tap);
  await find('[data-tool="undo"]:enabled').waitFor();
  await find('[data-tool="trend"]').click();
  await chart.tap(tap);
  assert.equal(await chart.evaluate((el) => getComputedStyle(el).touchAction), "none");
  await width(390);
  await find("#drawingTools").waitFor({ state: "hidden" });
  await page.waitForFunction(() => getComputedStyle(document.querySelector("#chart")).touchAction === "pan-y pinch-zoom");
  await find("#drawToggle").tap();
  assert.equal(await find('[data-tool="cursor"]').getAttribute("aria-pressed"), "true");
  await find('[data-tool="undo"]').click();
  assert(await find('[data-tool="undo"]').isDisabled(), "Only the completed drawing should remain");

  await width(820);
  await find("#book select").focus();
  await width(390);
  await find("#book select:focus").waitFor();
  assert.equal(await find('button[data-panel="book"]').getAttribute("aria-pressed"), "true");
  await find('button[data-panel="book"]').focus();
  await width(820);
  await find("#book :focus").waitFor();

  await find('[data-view="router"]').click();
  await find('#routePlot[aria-valuemax="4"]').waitFor();
  const before = page.url();
  await shortcut("#routePlot", "ArrowLeft", "altKey");
  assert.equal(page.url(), before);
  await find("#routePlot").press("ArrowLeft");
  assert.equal(await find("#routeSize").inputValue(), "2.96");
  assert.deepEqual(errors, []);
  console.log("Chart taps, shortcuts, drawing cancellation and order book focus passed");
}

run(exercise).catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
