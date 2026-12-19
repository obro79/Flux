// node tests/browser/terminal-large-text.cjs http://127.0.0.1:PORT
"use strict";
const assert = require("node:assert/strict");
const { mockMarkets, run } = require("./terminal-router.cjs");

async function exercise(desktop, origin) {
  const page = await desktop.context().browser().newPage({
    isMobile: true,
    hasTouch: true,
    serviceWorkers: "block",
    reducedMotion: "reduce",
  });
  const now = Date.now();
  const { errors } = await mockMarkets(page, origin, now);
  await page.clock.setFixedTime(new Date(now));
  await page.addInitScript(() => {
    document.addEventListener("DOMContentLoaded", () => {
      document.documentElement.style.setProperty("-webkit-text-size-adjust", "125%", "important");
    });
  });

  const find = (selector) => page.locator(selector);
  const workspace = 'header nav[aria-label="Workspace"] a';
  async function checkControls(selector, expected) {
    const issues = await find(selector).evaluateAll(async (nodes, expected) => {
      await document.fonts.ready;
      const rects = nodes.map((el) => el.getBoundingClientRect());
      const problems = nodes.length === expected ? [] : ["found " + nodes.length + " controls"];
      for (const [i, el] of nodes.entries()) {
        const { left, right, top, bottom, width, height } = rects[i];
        const label = el.id || el.textContent.trim();
        if (!width || !height || left < -1 || right > innerWidth + 1 || top < -1 || bottom > innerHeight + 1)
          problems.push(label + " outside viewport");
        if (el.scrollWidth > el.clientWidth + 1) problems.push(label + " label overflow");
        if (!el.contains(document.elementFromPoint(left + width / 2, top + height / 2)))
          problems.push(label + " obscured");
        for (const other of rects.slice(0, i)) {
          if (left < other.right && right > other.left && top < other.bottom && bottom > other.top)
            problems.push(label + " overlaps another control");
        }
      }
      return problems;
    }, expected);
    assert.deepEqual(issues, [], page.viewportSize().width + "px " + selector + ": " + issues.join(", "));
  }

  for (const [width, height] of [
    [320, 568],
    [356, 740],
    [390, 844],
  ]) {
    await page.setViewportSize({ width, height });
    await page.goto(origin + "/?view=router&asset=BTC&size=3");
    await find("#routeRows tr").first().waitFor();
    await checkControls(workspace, 5);
    await checkControls(".route-toolbar :is(button, input, #routeBenchmark)", 10);

    await page.goto(origin + "/policy.html");
    await find("#policyRows tr").first().waitFor();
    await checkControls(workspace, 5);
    await checkControls(".views button", 5);
    await find("#guideButton").tap();
    await find("#method").waitFor();
    for (const summary of await find("#method details summary").all()) await summary.tap();
    assert.equal(await find("#method details[open]").count(), 3);
    assert(
      await find("#method").evaluate((el) => el.scrollWidth <= el.clientWidth + 1),
      width + "px Method scrolls horizontally",
    );
    await find("#guideButton").tap();
    await find("#method").waitFor({ state: "hidden" });
    await find("#policyRows tr[aria-current=true] button").tap();
    const back = find("#backToTable");
    await back.waitFor();
    const bounds = await back.boundingBox();
    assert(Math.min(bounds.width, bounds.height) >= 32, width + "px Back control shrank");
    await back.tap();
    await find("#policyRows tr").first().waitFor();

    await page.goto(origin + "/study.html");
    await find(".report-picker").waitFor();
    await checkControls(workspace, 5);
    await checkControls("header .brand, .report-picker, .report-tools a", 4);
    await find(".report-picker").tap();
    await find('#reportLinks a[aria-current="page"]').waitFor();
  }
  assert.deepEqual(errors, []);
  console.log("125% phone text fits workspace, router, Method and report controls");
}

run(exercise).catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
