// node tests/browser/terminal-router-fees.cjs http://127.0.0.1:PORT
"use strict";
const assert = require("node:assert/strict");
const { mockMarkets, run } = require("./terminal-router.cjs");

async function exercise(page, origin) {
  const now = Date.now();
  const { errors } = await mockMarkets(page, origin, now);
  await page.clock.setFixedTime(new Date(now));
  await page.emulateMedia({ reducedMotion: "reduce" });
  const find = (selector) => page.locator(selector);
  const tier = (id) => find(`[data-tier="${id}"]`);
  const rate = (id) => find(`[data-route-fee="${id}"]`);
  const active = find('#tierPicker [aria-checked="true"]');
  const menu = find("#tierPicker[open]");
  const form = find("#feeEditor");
  const resize = async (width, height) => {
    await page.setViewportSize({ width, height });
    await page.evaluate(
      () => new Promise((resolve) => requestAnimationFrame(() => requestAnimationFrame(resolve))),
    );
  };
  const exposed = async (locator) => {
    const visible = await locator.evaluate((node) => {
      const { left, top, right, bottom } = node.getBoundingClientRect();
      const hit = (y) => node.contains(document.elementFromPoint((left + right) / 2, y));
      return (
        left >= 0 &&
        right <= innerWidth &&
        top >= 0 &&
        bottom <= innerHeight &&
        hit(top + 2) &&
        hit(bottom - 2)
      );
    });
    assert(visible, String(locator) + " is clipped or obscured");
  };

  await page.goto(origin + "/?view=router&asset=BTC&size=3");
  await find("#routeFees").press("Enter");
  await form.waitFor();
  assert.equal(new URL(page.url()).hash, "#fees");
  assert.equal(await form.locator("select").count(), 0, "Native fee selects returned");
  await tier("kraken").press("ArrowDown");
  await menu.waitFor();
  assert.equal(await menu.getByRole("menuitemradio").count(), 18);
  assert.equal(await active.getAttribute("data-rate"), "80");
  await page.keyboard.press("PageDown");
  await exposed(find("#tierPicker [data-rate]:focus"));
  assert.notEqual(await find("#tierPicker [data-rate]:focus").getAttribute("data-rate"), "80");
  await page.keyboard.press("PageUp");
  await exposed(find("#tierPicker [data-rate='80']:focus"));
  await page.keyboard.press("Home");
  await page.keyboard.type("500m");
  await exposed(find('#tierPicker [data-rate="5"]:focus'));
  assert.equal(await active.getAttribute("data-rate"), "80");
  await page.keyboard.type("c");
  await exposed(find('#tierPicker [data-rate=""]:focus'));
  assert.equal(await active.getAttribute("data-rate"), "80");
  assert.equal(await rate("kraken").inputValue(), "80");

  // Scrolling by touch or wheel can leave keyboard focus on an invisible rate.
  await page.keyboard.press("Home");
  await page.keyboard.press("ArrowDown");
  const nextTier = find('#tierPicker [data-rate="60"]:focus');
  await exposed(nextTier);
  await find("#tierPicker .tier-list").evaluate((list) => {
    list.scrollTop = list.scrollHeight;
  });
  assert(
    await nextTier.evaluate(
      (item) => item.getBoundingClientRect().bottom <= item.parentElement.getBoundingClientRect().top,
    ),
  );
  await page.keyboard.press("Enter");
  assert(await menu.isVisible(), "Enter committed a hidden rate");
  await exposed(nextTier);
  assert.equal(await active.getAttribute("data-rate"), "80");
  assert.equal(await rate("kraken").inputValue(), "80");
  await page.keyboard.press("End");
  await page.keyboard.press("ArrowUp");
  await exposed(find('#tierPicker [data-rate="5"]:focus'));
  await page.keyboard.press("Enter");
  await menu.waitFor({ state: "hidden" });
  assert.equal(await rate("kraken").inputValue(), "5");
  assert.equal((await tier("kraken").innerText()).trim(), "$500M+");
  assert(await tier("kraken").evaluate((button) => button === document.activeElement));

  await tier("kraken").click();
  for (const [w, h] of [
    [1366, 768],
    [780, 390],
    [320, 568],
    [390, 844],
    [1280, 720],
  ]) {
    await resize(w, h);
    await exposed(active);
    assert.equal(await active.getAttribute("data-rate"), "5");
    assert(
      await menu.evaluate((el) => el.scrollWidth <= el.clientWidth && el.scrollHeight <= el.clientHeight),
    );
  }
  await page.keyboard.press("Home");
  await page.keyboard.press("Escape");
  await menu.waitFor({ state: "hidden" });
  assert(await form.isVisible());
  assert.equal(await rate("kraken").inputValue(), "5", "Escape changed a rate");
  if (await page.evaluate(() => matchMedia("(pointer: fine)").matches)) {
    await tier("kraken").press("ArrowDown");
    await menu.waitFor();
    await page.keyboard.press("Home");
    await page.keyboard.press("Tab");
    await menu.waitFor({ state: "hidden" });
    assert.equal(await rate("kraken").inputValue(), "5", "Tab committed a draft");
    assert(await rate("kraken").evaluate((input) => input === document.activeElement));
  }

  await resize(320, 568);
  await exposed(find("#applyFees"));
  await tier("bitfinex").focus();
  await exposed(tier("bitfinex"));
  await tier("kraken").click();
  await menu.waitFor();
  await page.keyboard.press("ArrowUp");
  await exposed(find('#tierPicker [data-rate="6"]:focus'));
  await page.keyboard.press("Shift+Tab");
  await page.keyboard.press("ArrowUp");
  await exposed(find(".tier-title button:focus"));
  await page.keyboard.press("Tab");
  await exposed(find('#tierPicker [data-rate="6"]:focus'));
  await page.keyboard.press("Shift+Tab");
  await resize(1280, 720);
  if (await page.evaluate(() => matchMedia("(pointer: coarse)").matches)) {
    await exposed(find(".tier-title button:focus"));
  } else {
    await exposed(find('#tierPicker [data-rate="6"]:focus'));
    await page.keyboard.press("ArrowDown");
    await exposed(find('#tierPicker [data-rate="5"]:focus'));
  }
  await page.keyboard.press("Escape");
  await menu.waitFor({ state: "hidden" });
  await resize(320, 568);
  await tier("coinbase").click();
  await menu.waitFor();
  await find('#tierPicker [data-rate=""]').click();
  assert(
    await rate("coinbase").evaluate(
      (input) =>
        input === document.activeElement &&
        input.selectionStart === 0 &&
        input.selectionEnd === input.value.length,
    ),
  );
  for (const invalid of ["1,000", "1,2.3", "1.2,3"]) {
    await rate("coinbase").fill(invalid);
    assert.equal(await rate("coinbase").getAttribute("aria-invalid"), "true", invalid);
    assert(await find("#applyFees").isDisabled());
  }
  await rate("coinbase").fill("23,75");
  assert(await find("#applyFees").isEnabled());
  assert.equal((await tier("coinbase").innerText()).trim(), "Custom rate");
  await rate("coinbase").press("Tab");
  await rate("coinbase").fill("0.001");
  await exposed(find("#feeNote-coinbase"));
  assert(await find("#applyFees").isDisabled());
  await find('[data-enabled="coinbase"]').uncheck();
  assert(await find("#applyFees").isEnabled());
  assert.match(await find("#feeNote-coinbase").innerText(), /23\.75 bps/);
  await find('[data-enabled="coinbase"]').check();
  assert.equal(await rate("coinbase").inputValue(), "0.001");
  await rate("coinbase").fill("23,75");
  await tier("bitstamp").click();
  await find('#tierPicker [data-rate="16"]').click();
  await tier("bitfinex").click();
  await menu.waitFor();
  assert.equal(await menu.getByRole("menuitemradio").count(), 2);
  await page.mouse.click(20, 12);
  await menu.waitFor({ state: "hidden" });
  assert(await form.isVisible());
  await find("#applyFees").click();
  await form.waitFor({ state: "hidden" });
  assert.equal(new URL(page.url()).searchParams.get("fees"), "23.75,5,16,0");
  assert.equal(new URL(page.url()).hash, "");
  await page.goto(origin + "/?view=router&fees=1.5,9.35,11.25,0#fees");
  await form.waitFor();
  for (const id of ["coinbase", "kraken", "bitstamp"])
    assert.equal((await tier(id).innerText()).trim(), "Custom rate");
  assert.equal((await tier("bitfinex").innerText()).trim(), "All volumes");
  await tier("kraken").click();
  await menu.waitFor();
  assert.match(await active.innerText(), /Custom rate\s+9\.35 bps/);
  // Reopen in one task, before the old native close event fires.
  const count = await tier("kraken").evaluate((trigger) => {
    document.querySelector("#tierPicker .tier-title button").click();
    trigger.click();
    return document.querySelectorAll("#tierPicker").length;
  });
  assert.equal(count, 1);
  await exposed(active);
  assert.equal(await tier("kraken").getAttribute("aria-expanded"), "true");
  await page.keyboard.press("Escape");
  await menu.waitFor({ state: "hidden" });
  assert.equal(await tier("kraken").getAttribute("aria-expanded"), "false");
  // Trying a preset or tier should leave a way back to the last custom rate.
  await find("#entryFees").click();
  await tier("kraken").click();
  assert.equal(await active.getAttribute("data-rate"), "80");
  const custom = menu.locator('[data-rate=""]');
  assert.match(await custom.innerText(), /9\.35 bps/);
  await custom.click();
  assert.equal(await rate("kraken").inputValue(), "9.35");
  await rate("kraken").fill("8,75");
  await tier("kraken").click();
  await menu.locator('[data-rate="60"]').click();
  assert.equal(await rate("kraken").inputValue(), "60");
  await tier("kraken").click();
  assert.match(await custom.innerText(), /8\.75 bps/);
  await custom.click();
  assert.equal(await rate("kraken").inputValue(), "8.75");
  assert.equal(await rate("coinbase").inputValue(), "60");
  await rate("bitstamp").fill("4.5");
  await find("#close").click();
  await page.waitForFunction(() => !location.hash);
  assert.equal(new URL(page.url()).searchParams.get("fees"), "1.5,9.35,11.25,0");
  await find("#routeFees").click();
  await tier("kraken").click();
  assert.match(await active.innerText(), /9\.35 bps/);
  assert.deepEqual(errors, []);
  console.log("Fee tiers, custom input, resizing, keyboard, Escape and backdrop passed");
}

run(exercise).catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
