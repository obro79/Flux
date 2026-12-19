// node tests/browser/terminal-benchmark-nav.cjs http://127.0.0.1:PORT
"use strict";

const assert = require("node:assert/strict");
const { mockMarkets, run } = require("./terminal-router.cjs");

async function exercise(page, origin) {
  const { errors } = await mockMarkets(page, origin, Date.now());
  const find = (selector) => page.locator(selector);
  const params = () => new URL(page.url()).searchParams;
  const go = async (path) => {
    await page.goto(origin + path);
    await find("#policyRows tr").first().waitFor({ state: "attached" });
  };
  const fit = async (selector) => {
    const excess = await find(selector).evaluate(async (element) => {
      await document.fonts.ready;
      return element.scrollWidth - element.clientWidth;
    });
    assert(excess <= 1, selector + " scrolls horizontally by " + excess);
  };
  const active = (selector) => page.waitForFunction((sel) => document.activeElement.matches(sel), selector);
  const matrix = '[data-panel="matrix"]';

  // Follow the actual public entry point, starting at the terminal.
  await page.goto(origin + "/");
  await page.getByRole("link", { name: "Benchmarks", exact: true }).click();
  await find("#policyRows tr").first().waitFor();
  assert.equal(new URL(page.url()).pathname, "/policy.html");
  assert.match(await find("#tradeoff").innerText(), /173 losses.*0\.15¢/);
  assert.match(await find("#recording").innerText(), /33,583 of 33,920/);

  await find(matrix).click();
  const chosen = find("#matrix tbody tr").nth(2).locator("button").nth(12);
  await chosen.focus();
  const selection = await chosen.getAttribute("aria-label");
  await page.keyboard.press("Enter");
  await find("#markets").waitFor();
  assert.equal(params().get("asset"), "SOL");
  assert.equal(params().get("delay"), "1000");
  assert.equal(params().get("profile"), "active");
  await find('[data-series="each"]').click();
  await find("#next").click();
  assert.equal(params().get("series"), "each");
  assert.equal(params().get("switch"), "2");
  await page.goBack();
  await active("#matrix button[tabindex='0']");
  assert.equal(await find("#matrix button:focus").getAttribute("aria-label"), selection);
  assert.equal(await find("#matrix [tabindex='0']").count(), 1);
  await page.goForward();
  await find("#markets").waitFor();
  await find('#bars rect').first().waitFor({ state: "attached" });
  assert.equal(await find('[data-series="each"]').getAttribute("aria-pressed"), "true");
  assert.equal(params().get("switch"), "2");
  await page.reload();
  await find('#bars rect').first().waitFor({ state: "attached" });
  assert.match(await find("#position").innerText(), /^2 /);

  // Opposite sub-cent fills remain legible in the result, receipt and slider.
  for (const [index, sign] of [[21, "−"], [22, "+"]]) {
    await go("/policy.html?asset=SOL&series=each&switch=" + index);
    await find('#bars rect').first().waitFor({ state: "attached" });
    const formatted = sign + "<$0.00001";
    assert.equal(await find("#plotValue").innerText(), formatted);
    assert.equal(await find("#record .fill dd").last().innerText(), formatted);
    assert((await find("#cursor").getAttribute("aria-valuetext")).includes(formatted));
  }

  await page.setViewportSize({ width: 320, height: 568 });
  await page.emulateMedia({ reducedMotion: "reduce" });
  await find(matrix).click();
  await find("#matrix button").first().waitFor();
  const narrow = find("#matrix tbody tr").nth(8).locator("button").nth(1);
  const narrowLabel = await narrow.getAttribute("aria-label");
  await narrow.click();
  await find("#inspect").waitFor();
  await active("#inspect");
  await find("#backToTable").click();
  await active("#matrix button[tabindex='0']");
  assert.equal(await find("#matrix button:focus").getAttribute("aria-label"), narrowLabel);

  await find('[data-panel="all"]').click();
  await fit("#overview .table-wrap >> nth=0");
  await fit("#overview .table-wrap >> nth=1");
  await find("#delayAsset").selectOption("SOL");
  const sample = await find("#delaySample").innerText();
  assert.equal(params().get("cohort"), "SOL");
  await page.reload();
  await find("#delayAsset").waitFor();
  assert.equal(await find("#delaySample").innerText(), sample);
  await find("#delayAsset").selectOption("");
  assert.match(await find("#delaySample").innerText(), /16,691/);

  await find(".report-picker").press("ArrowDown");
  await active(".report-links a");
  await page.keyboard.press("Escape");
  await active(".report-picker");
  await find(".report-picker").click();
  await find('.report-links a[href="/study.html"]').click();
  await find("#studyChart").waitFor();
  for (const mode of ["orders", "fees", "risk"]) {
    await find(`[data-compare="${mode}"]`).click();
    await fit("#scenarioScroll");
    await find("#scenarioOutcomes").click();
    await fit("#scenarioScroll");
    assert(await find("#scenarioColumns th").last().isVisible());
    await find("#scenarioOutcomes").click();
    assert(await find("#scenarioColumns th").last().isHidden());
  }
  await find(".report-picker").click();
  await find('.report-links a[href="/lab.html#results"]').click();
  await find("#results").waitFor();
  assert.match(await find("#saveResults").innerText(), /system tests/i);
  await find('#results .report-links a[href="/policy.html"]').click();
  await find("#policyRows tr").first().waitFor();

  await page.setViewportSize({ width: 1440, height: 920 });
  await page.goto(origin + "/?view=router&asset=BTC&side=sell&size=3&fees=0,0,0,0&delays=200,300,400,500");
  await find("#routeBenchmark").click();
  await find("#routeContext").waitFor();
  assert.equal(params().get("asset"), "BTC");
  assert.equal(params().get("side"), "sell");
  assert.equal(params().get("profile"), "entry");
  assert.match(await find("#routeContext").innerText(), /fixed USD.*entry fees.*250 ms/);
  await page.reload();
  await find("#routeContext").waitFor();
  await find('[data-usd="50000"]').click();
  assert(await find("#routeContext").isHidden());
  assert(!params().has("from"));
  assert.deepEqual(errors, []);
  console.log("Report navigation, matched cohorts, precise outcomes, history, mobile controls and Router links passed.");
}

run(exercise).catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
