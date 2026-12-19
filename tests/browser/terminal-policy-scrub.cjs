// node tests/browser/terminal-policy-scrub.cjs http://127.0.0.1:PORT
"use strict";
const assert = require("node:assert/strict");
const { mockMarkets, run } = require("./terminal-router.cjs");

async function exercise(page, origin) {
  const { errors } = await mockMarkets(page, origin);
  await page.addInitScript(() => {
    window.locationWrites = 0;
    const replace = history.replaceState.bind(history);
    history.replaceState = (...args) => {
      window.locationWrites++;
      return replace(...args);
    };
  });
  const find = (selector) => page.locator(selector);
  const param = (key) => new URL(page.url()).searchParams.get(key);
  const writes = () => page.evaluate(() => window.locationWrites);
  async function scrub(selector, key, last) {
    const input = find(selector);
    await input.waitFor();
    await input.scrollIntoViewIfNeeded();
    const { x, y, width, height } = await input.boundingBox();
    const before = await writes();
    const original = param(key);
    await page.mouse.move(x + 4, y + height / 2);
    await page.mouse.down();
    await page.mouse.move(x + width - 4, y + height / 2, { steps: 90 });
    assert.equal(param(key), original, "Scrubbing rewrote history before release");
    assert.equal(await input.inputValue(), String(key === "order" ? last - 1 : last));
    await page.mouse.up();
    assert.equal(await writes() - before, 1, "One write after release");
    assert.equal(param(key), String(last));
    await input.press("Home");
    assert.equal(param(key), key === "order" ? "1" : "0");
  }
  await page.goto(origin + "/policy.html?asset=BTC&order=18&delay=250");
  await find("#record .arrival-lines").waitFor();
  await scrub("#cursor", "order", 177);
  await find('[data-panel="risk"]').click();
  await find("#riskContent").waitFor();
  await scrub("#riskWeight", "weight", 200);
  await find("[data-recorded] text").click();
  assert.equal(param("weight"), "100");
  await find("#riskWeight").press("ArrowRight");
  assert.equal(param("weight"), "105");
  await page.goBack();
  await find("#record .arrival-lines").waitFor();
  assert.equal(param("order"), "1");
  assert.deepEqual(errors, []);
  console.log("Order and risk scrubs each update the URL once. Keyboard and history passed");
}

run(exercise).catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
