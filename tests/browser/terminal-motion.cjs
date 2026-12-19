// node tests/browser/terminal-motion.cjs http://127.0.0.1:PORT
"use strict";
const assert = require("node:assert/strict");
const { mockMarkets, run } = require("./terminal-router.cjs");

async function exercise(page, origin) {
  const { errors } = await mockMarkets(page, origin, Date.now());
  const find = (selector) => page.locator(selector);
  async function layouts(check) {
    for (const width of [1440, 390]) {
      await page.setViewportSize({ width, height: width === 390 ? 844 : 920 });
      for (const reduced of [true, false]) {
        await page.emulateMedia({ reducedMotion: reduced ? "reduce" : "no-preference" });
        await check(width === 390, reduced);
      }
    }
  }

  // Computed animation names persist after short entrance animations finish.
  async function animation(selector, expected) {
    const actual = await find(selector).evaluate((el) => {
      const css = getComputedStyle(el);
      return { name: css.animationName, duration: parseFloat(css.animationDuration) };
    });
    assert.equal(actual.name, expected, selector);
    if (expected !== "none") assert(actual.duration > 0, selector + " has zero duration");
  }

  await page.goto(origin + "/?view=price&asset=BTC");
  await find('[data-view="price"][aria-pressed="true"]').waitFor();
  await page.mouse.move(0, 0);
  await layouts(async (phone, reduced) => {
    const nav = find("#chartNav");
    if (phone) {
      assert.equal(await nav.evaluate((el) => getComputedStyle(el).display), "none");
      return;
    }
    // Trigger focus and capture transitions in the same frame. Finish them
    // explicitly so neither endpoint depends on the speed of the test host.
    const result = await nav.evaluate((el) => {
      function sample() {
        const style = getComputedStyle(el);
        return [Number(style.opacity), new DOMMatrix(style.transform).m42, style.pointerEvents];
      }
      const before = sample();
      const button = el.querySelector("button");
      button.focus();
      const transitions = el.getAnimations();
      const properties = transitions.map((a) => a.transitionProperty).sort();
      for (const a of transitions) a.finish();
      const focused = sample();
      button.blur();
      for (const a of el.getAnimations()) a.finish();
      return { before, properties, focused, after: sample() };
    });
    assert.deepEqual(result.before, [0, 4, "none"]);
    assert.deepEqual(result.properties, reduced ? [] : ["opacity", "transform"]);
    assert.deepEqual(result.focused, [1, 0, "auto"]);
    assert.deepEqual(result.after, result.before);
  });

  await find('[data-view="router"]').click();
  await find("#routeFees").click();
  await layouts(async (_, reduced) => {
    await find('[data-tier="kraken"]').press("ArrowDown");
    await find("#tierPicker[open]").waitFor();
    await animation("#tierPicker", reduced ? "none" : "open-tiers");
    await page.keyboard.press("Escape");
    await find("#tierPicker").waitFor({ state: "hidden" });
  });
  await page.keyboard.press("Escape");
  await find("#sheet").waitFor({ state: "hidden" });

  await layouts(async (phone, reduced) => {
    // A direct asset link opens the inspector. Enter via the list on phones.
    await page.goto(origin + "/policy.html?asset=BTC" + (phone ? "&detail=0" : ""));
    await find('#policyRows tr[data-asset="BTC"] button').click();
    await find("#inspect").waitFor();
    await animation("#inspect", phone && !reduced ? "open-market" : "none");
    if (phone) {
      await find("#backToTable").click();
      await find("#inspect").waitFor({ state: "hidden" });
    }
  });

  // Keep the recorded fixture's stream open for the layout checks. A finite
  // HTTP response would reset the active nodes before we could inspect them.
  await page.goto(origin + "/pipeline.html");
  await find('body[data-state="recorded"]').waitFor();
  const wire = ".wires > path.coinbase";
  await animation(wire, "none");
  const { sample } = await import("../../web/pipeline-example.mjs");
  await page.evaluate((data) => {
    window.fetch = async (url, { method, signal }) => {
      if (url !== "/api/pipeline" || method !== "POST") throw new Error("Unexpected request " + url);
      return new Response(new ReadableStream({
        start(stream) {
          const send = (msg) => stream.enqueue(new TextEncoder().encode(JSON.stringify(msg) + "\n"));
          send({ type: "session", shared: false, remaining: 180000 });
          send({ type: "sample", data });
          signal.addEventListener("abort", () => stream.error(signal.reason), { once: true });
        },
      }));
    };
  }, sample);
  await find("#start").click();
  await find('body[data-state="running"] [data-node="coinbase"][data-active="true"]').waitFor({ state: "attached" });
  await layouts(async (phone, reduced) => {
    assert.equal(await find(".wires").isVisible(), !phone);
    if (!phone) await animation(wire, reduced ? "none" : "flow");
    const names = await find(wire).evaluate((el) => el.getAnimations().map((a) => a.animationName));
    assert.deepEqual(names, phone || reduced ? [] : ["flow"]);
  });
  await find("#start").click();
  await find('body[data-state="idle"]').waitFor();
  await animation(wire, "none");
  assert.deepEqual(errors, []);
  console.log("Chart navigation, fee tiers, market inspector and simulated pipeline motion passed at 1440 and 390px");
}

run(exercise).catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
