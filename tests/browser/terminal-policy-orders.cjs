// node tests/browser/terminal-policy-orders.cjs http://127.0.0.1:PORT
"use strict";
const assert = require("node:assert/strict");
const { mockMarkets, run } = require("./terminal-router.cjs");

async function exercise(page, origin) {
  const { errors } = await mockMarkets(page, origin);
  const find = (selector) => page.locator(selector);
  const params = () => new URL(page.url()).searchParams;
  const money = (text) => Number(text.replace("−", "-").replace("$", ""));
  const arrivals = () => find("#record .arrival-lines dd").allTextContents();

  async function check(position, total, stamp, scope = "order") {
    const time = new Date(stamp).toISOString().slice(11, 23);
    await find("#record time").filter({ hasText: time }).waitFor();
    const button = scope === "order" ? "#showOrders" : "#showSwitches";
    assert.equal(await find(button).getAttribute("aria-pressed"), "true");
    assert.equal(await find("#cursor").inputValue(), String(position - 1));
    assert.equal(await find("#position").textContent(), position + " / " + total);
    assert.equal(params().get(scope), String(position));
    assert(!params().has(scope === "order" ? "switch" : "order"));
  }

  // Fixed observations from the published archive, independent of the UI parser.
  async function open(asset, usd, profile, order, stamp, quantity, side = "buy") {
    const query = new URLSearchParams({ asset, usd, profile, side, delay: 250, detail: 1 });
    if (order) query.set("order", order);
    await page.goto(origin + "/policy.html?" + query);
    await check(order || 1, asset === "BTC" ? 177 : 176, stamp);
    const route = new URL(await find("#studyLive").getAttribute("href"), origin).searchParams;
    assert.equal(route.get("view"), "router");
    assert.equal(route.get("asset"), asset);
    assert.equal(route.get("side"), side);
    assert.equal(Number(route.get("size")), quantity);
    await page.evaluate(() => document.fonts.ready);
    assert(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth), asset + " overflow");
    assert(await find("#record").evaluate((node) => node.scrollWidth <= node.clientWidth + 1), asset + " receipt");
  }

  await open("BTC", 10000, "active", 43, 1797618099545, 0.21802816);
  assert.deepEqual((await arrivals()).map(money), [-0.01828, 0]);
  assert.equal(money(await find("#plotValue").textContent()), 0);
  await find('[data-series="quoted"]').click();
  assert.equal(params().get("series"), "quoted");
  await page.reload();
  await check(43, 177, 1797618099545);
  assert.equal(money(await find("#plotValue").textContent()), -0.0183);
  await find("#cursor").press("ArrowRight");
  assert.equal(params().get("order"), "44");
  await find("#previous").click();
  await find("#showSwitches").click();
  await check(1, 4, 1797618099545, "switch");
  await find("#tally button:has(.gain)").click();
  await check(2, 4, 1797618113764, "switch");
  await find("#tally button:has(.loss)").click();
  await check(3, 4, 1797618188953, "switch");
  await find("#showOrders").click();
  await check(131, 177, 1797618188953);
  assert.deepEqual((await arrivals()).map(money), [0.04671, 0]);

  await page.setViewportSize({ width: 320, height: 700 });
  await open("ADA", 50000, "active", 9, 1797618275013, 384526.64769669);
  const [filled, partial, aware] = await arrivals();
  assert.match(filled, /fill/i);
  assert.match(partial, /partial/i);
  assert.equal(aware, partial);
  assert(await find("#dot").isHidden());
  await open("ADA", 50000, "active", 17, 1797618283158, 384571.01103719);
  assert.deepEqual(await arrivals(), [partial, filled, filled]);
  await open("XRP", 50000, "entry", 116, 1797618378802, 64997.95256449);
  assert.deepEqual(await arrivals(), [partial, partial, partial]);

  await open("DOGE", 10000, "active", 78, 1797618342854, 210574.3045652, "sell");
  assert.deepEqual((await arrivals()).map(money), [0, 0]);
  await find("#showSwitches").click();
  await check(12, 36, 1797618342854, "switch");
  assert.equal(money(await find("#record .fill dd:last-child").textContent()), 0);

  await open("BTC", 10000, "entry", null, 1797618056935, 0.21819266);
  assert(await find("#showSwitches").isDisabled());
  assert.equal(Number(await find("#plotValue").textContent()), 0.21819266);
  assert.deepEqual(errors, []);
  console.log("Order and switch navigation, route size, partial fills, ties and 320px receipts passed");
}

run(exercise).catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
