// node tests/browser/terminal-router-curve.cjs http://127.0.0.1:PORT
"use strict";
const assert = require("node:assert/strict");
const { mockMarkets, run } = require("./terminal-router.cjs");

async function exercise(page, origin) {
  const now = Date.now();
  const { errors, depth } = await mockMarkets(page, origin, now);
  await page.clock.setFixedTime(new Date(now));
  const plot = page.locator("#routePlot");
  const probe = page.locator("#curveProbe");
  const size = page.locator("#routeSize");
  await page.goto(origin + "/?view=router&asset=BTC&size=3&fees=0,0,0,0");
  await page.locator('#routePlot[aria-valuemax="4"]').waitFor();
  assert.match(await plot.getAttribute("aria-valuetext"), /3 BTC.*\$3\.00/);
  const selection = page.url();
  for (const width of [320, 390, 768, 1440]) {
    await page.setViewportSize({ width, height: 920 });
    await plot.scrollIntoViewIfNeeded();
    const box = await plot.boundingBox();
    const y = box.y + box.height / 2;
    for (const fraction of [0.01, 0.43, 0.5, 0.62, 0.99]) {
      await page.mouse.move(box.x + fraction * box.width, y);
      await probe.waitFor();
      const bounds = await probe.boundingBox();
      assert(bounds.x >= box.x - 1 && bounds.x + bounds.width <= box.x + box.width + 1, "Clipped preview");
      assert(bounds.y + bounds.height <= box.y + box.height);
      assert.equal(page.url(), selection);
      assert.equal(await size.inputValue(), "3");
    }
    assert.match(await probe.innerText(), /4 BTC\s*\$3\.00/);
    await page.keyboard.press("Escape");
    await page.mouse.move(box.x - 1, y - 40);
    await probe.waitFor({ state: "hidden" });
  }
  const { x, y, width, height } = await plot.boundingBox();
  const mid = y + height / 2;
  await page.mouse.move(x + width * 0.6, mid);
  // The quote changes under a stationary pointer. The preview follows it.
  const coinbase = depth.get("coinbase");
  const updates = [{ side: "offer", price_level: "10000", new_quantity: "2" }];
  const events = [{ type: "update", product_id: "BTC-USD", updates }];
  coinbase.send(JSON.stringify({ channel: "l2_data", sequence_num: 1, events }));
  await probe.filter({ hasText: "$6.00" }).waitFor();
  assert.equal(page.url(), selection);
  await page.mouse.down();
  await page.mouse.move(x + 4, mid, { steps: 9 });
  assert.equal(await size.inputValue(), "3");
  await page.mouse.up();
  await probe.waitFor({ state: "hidden" });
  assert.equal(await size.inputValue(), "0.00000001");

  await page.mouse.click(x + width - 8, mid);
  // Coinbase added one unit at the touch, raising its total depth from 4 to 5.
  assert.equal(await size.inputValue(), "5");
  await page.mouse.move(x + 90, mid);
  await page.mouse.down();
  await page.mouse.move(x + width / 2, mid);
  await plot.dispatchEvent("pointercancel");
  await page.mouse.up();
  assert.equal(await size.inputValue(), "5");
  for (const [key, value] of [
    ["PageDown", "4.5"], ["ArrowRight", "4.55"], ["PageUp", "5"],
    ["Home", "0.00000001"], ["End", "5"]
  ]) {
    await plot.press(key);
    assert.equal(await size.inputValue(), value);
  }
  await size.fill("17");
  assert.match(await plot.getAttribute("aria-valuetext"), /exceeds single venue/);
  await size.fill("");
  assert.equal(await plot.getAttribute("aria-disabled"), "true");
  assert.equal(await plot.getAttribute("tabindex"), "-1");
  await probe.waitFor({ state: "hidden" });
  assert.deepEqual(errors, []);
  console.log("Preview, live repricing, single commit, cancellation, keyboard and unavailable states passed");
}

run(exercise).catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
