// node tests/browser/terminal-router-states.cjs http://127.0.0.1:PORT
"use strict";
const assert = require("node:assert/strict");
const { mockMarkets, run } = require("./terminal-router.cjs");

async function exercise(page, origin) {
  const start = Date.parse("2026-05-20T12:01:00Z");
  const { depth, errors } = await mockMarkets(page, origin, start);
  const find = (selector) => page.locator(selector);
  const freeze = find("#routeFreeze");
  const time = find("#routeTime");
  const state = find("#routeState");
  const policy = find("#policyState");
  const size = find("#routeSize");
  const rows = (status) => find(`#routeRows [data-route-venue][data-status="${status}"]`);
  const count = (fresh, total) =>
    state.filter({ hasText: new RegExp(fresh + "\\s*/\\s*" + total) }).waitFor();
  const explanation = async () =>
    (await find("#routeMessage:visible, #policyState:visible, #routeReason:visible").allInnerTexts()).join(" ");
  async function assertUnavailable() {
    assert(await find("#routeCSV").isDisabled());
    assert(await find("#routeInspect").isDisabled());
    assert.equal(await find("#routeRows .routed").count(), 0);
    assert.equal(await find("#routeSavings").innerText(), "—");
  }

  // Fix wall time only. Real timers still drive repaint and socket delivery.
  await page.clock.setFixedTime(new Date(start));
  await page.goto(origin + "/?view=router&asset=BTC&size=3&side=buy&fees=0,0,0,0");
  await count(4, 4);
  await freeze.click();
  assert.equal(await freeze.getAttribute("aria-pressed"), "true");
  assert.equal(await policy.getAttribute("data-reason"), "cold");
  assert.doesNotMatch(await explanation(), /learning|waiting/i);

  // Each book supplies four BTC. Even exhausting all 16 cannot fill 17.
  await size.fill("17");
  await rows("partial").nth(3).waitFor();
  const filled = await find("#routeFilled").innerText();
  assert.match(filled, /\b16\b/);
  assert.match(filled + " " + (await explanation()), /\b1(?:\s*BTC)?\s+(?:unfilled|short|remaining)\b|unfilled\D+1\b/i);
  const shares = await find('#routeRows [data-field="allocation"]').evaluateAll((cells) =>
    cells.map((cell) => getComputedStyle(cell).getPropertyValue("--share").trim()),
  );
  assert.equal(shares.length, 4);
  for (const share of shares) {
    assert.match(share, /%$/);
    assert(Math.abs(parseFloat(share) - 400 / 17) < 0.01, "Expected 4/17 of the order, got " + share);
  }

  await size.fill("3");
  await page.clock.setFixedTime(new Date(start + 11000));
  await freeze.click();
  await count(0, 4);
  assert.equal(await rows("stale").count(), 4);
  await assertUnavailable();
  assert(await freeze.isDisabled());

  // A single fresh snapshot is executable in isolation but cannot price savings.
  const data = { microtimestamp: String((start + 11000) * 1000), asks: [["10008", "4"]], bids: [["9997", "4"]] };
  depth.get("bitstamp").send(JSON.stringify({ event: "data", channel: "order_book_btcusd", data }));
  await count(1, 4);
  assert.equal(await rows("stale").count(), 3);
  assert.equal(await rows("full").getAttribute("data-route-venue"), "bitstamp");
  assert.equal(await find("#routeSavings").innerText(), "—");
  assert(await find("#routeInspect").isEnabled());
  await freeze.click();
  const captured = await time.innerText();
  assert.match(captured, /12:01:11 UTC/);
  await page.clock.setFixedTime(new Date(start + 13000));
  await find("#routeFees").click();
  await find('[data-enabled="bitstamp"]').uncheck();
  await find("#applyFees").click();
  await count(0, 3);
  assert.equal(await rows("excluded").getAttribute("data-route-venue"), "bitstamp");
  assert.equal(await rows("stale").count(), 3);
  assert.equal(await time.innerText(), captured);
  assert.equal(await time.getAttribute("datetime"), new Date(start + 11000).toISOString());
  assert.equal(await freeze.getAttribute("aria-pressed"), "true");
  const frozen = await explanation();
  assert.match(frozen, /no (?:eligible|fresh|usable|active|valid)|none|all .*stale/i);
  assert.match(frozen, /resume/i);
  assert.doesNotMatch(frozen, /waiting|learning/i);
  await assertUnavailable();

  // Resume does not silently re-enable Bitstamp. A Coinbase update restores the quote.
  await freeze.click();
  assert.equal(await freeze.getAttribute("aria-pressed"), "false");
  await count(0, 3);
  await assertUnavailable();
  const updates = [{ side: "offer", price_level: "10000", new_quantity: "4" }];
  const events = [{ type: "update", product_id: "BTC-USD", updates }];
  depth.get("coinbase").send(JSON.stringify({ channel: "l2_data", sequence_num: 1, events }));
  await count(1, 3);
  assert.equal(await rows("full").getAttribute("data-route-venue"), "coinbase");
  assert.equal(await rows("stale").count(), 2);
  assert.equal(await rows("excluded").count(), 1);
  assert(await find("#routeInspect").isEnabled());
  assert(await find("#routeCSV").isEnabled());
  assert.doesNotMatch(await explanation(), /resume/i);
  assert.deepEqual(errors, []);
  console.log("Frozen history, partial order shares, stale books, exclusion and recovery passed");
}

run(exercise).catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
