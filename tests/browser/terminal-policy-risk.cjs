// node tests/browser/terminal-policy-risk.cjs http://127.0.0.1:PORT
"use strict";
const assert = require("node:assert/strict");
const { readFile } = require("node:fs/promises");
const { mockMarkets, run } = require("./terminal-router.cjs");

async function exercise(page, origin) {
  const { errors } = await mockMarkets(page, origin);
  const find = (selector) => page.locator(selector);
  const params = () => Object.fromEntries(new URL(page.url()).searchParams);
  const slider = find("#riskWeight");
  const delta = () => find("#riskChange strong").innerText();
  const losses = () =>
    find("#riskRows tr")
      .filter({ hasText: /^Losses/ })
      .locator("td")
      .allInnerTexts();
  async function selected(selector) {
    await find(selector).waitFor();
    assert.equal(await find(selector).getAttribute("aria-pressed"), "true", selector);
  }
  async function checkPlot() {
    const [avoided, missed] = await find("#riskOutcomes [data-count]").allInnerTexts();
    const labels = await find("#riskSvg .chart-heading tspan").allTextContents();
    assert.deepEqual(labels, [
      await find("#riskFactor").innerText(),
      avoided + (avoided === "1" ? " loss avoided" : " losses avoided"),
      missed + (missed === "1" ? " gain missed" : " gains missed"),
    ]);
    assert(
      await find("#riskSvg").evaluate((svg) => {
        const box = svg.querySelector(".chart-heading").getBBox();
        return box.x >= 0 && box.x + box.width <= svg.clientWidth;
      }),
      "selected outcomes fit the chart",
    );
  }
  async function choose(percent) {
    const selector = `[data-weight="${percent}"]`;
    await find(selector).click();
    await selected(selector);
    assert.equal(await slider.inputValue(), String(percent));
    assert.equal(await find("#riskFactor").innerText(), (percent / 100).toFixed(2) + "×");
    assert.equal(params().weight, String(percent));
    await checkPlot();
  }

  await page.goto(origin + "/policy.html");
  await find('[data-panel="risk"]').click();
  await slider.waitFor();
  await selected('[data-panel="risk"]');
  await selected('[data-weight="100"]');
  await selected('[data-horizon="0"]');
  await selected('[data-period-test="all"]');
  assert.equal(await find("#riskMarket").inputValue(), "");
  assert.match(await find("#riskSample").innerText(), /12 markets .*33,583 simulated pairs/i);
  assert.match(await find("#riskClaim").innerText(), /173 losses.*443 gains/i);
  assert.deepEqual(await losses(), ["677", "504"]);
  assert.equal(await delta(), "−0.150¢");

  await checkPlot();
  assert.deepEqual(await find("#riskSvg .end-avoided text, #riskSvg .end-missed text").allTextContents(), [
    "Missed",
    "Avoided",
  ]);

  await slider.press("ArrowRight");
  assert.equal(await slider.inputValue(), "105");
  assert.match(await slider.getAttribute("aria-valuetext"), /^1\.05×/);
  assert.equal(params().weight, "105");
  assert.equal(await find('[data-weight][aria-pressed="true"]').count(), 0);
  await checkPlot();
  await choose(0);
  assert.equal(await delta(), "0.00¢");
  assert.deepEqual(await losses(), ["677", "677"]);
  await slider.scrollIntoViewIfNeeded();
  const track = await slider.boundingBox();
  const y = track.y + track.height / 2;
  await page.mouse.move(track.x + 9, y);
  await page.mouse.down();
  await page.mouse.move(track.x + track.width / 2, y, { steps: 6 });
  assert.equal(await slider.inputValue(), "100");
  await checkPlot();
  await page.mouse.up();
  await choose(200);
  assert.deepEqual(await losses(), ["677", "364"]);
  assert.match(await find("#switchTitle").innerText(), /1,309 switches/i);
  await choose(100);
  assert.deepEqual(await find("#riskOutcomes [data-count]").allInnerTexts(), ["173", "443", "6"]);

  const [file] = await Promise.all([page.waitForEvent("download"), find("#riskCSV").click()]);
  const [header, ...lines] = (await readFile(await file.path(), "utf8")).trim().split(/\r?\n/);
  const { default: report } = await import("../../web/policy-data.mjs");
  assert.equal(lines.length, 41);
  const fields = header.split(",");
  for (const [i, line] of lines.entries()) {
    const cells = line.split(",");
    assert.equal(cells.length, fields.length);
    const row = Object.fromEntries(fields.map((field, j) => [field, cells[j]]));
    assert.equal(row.source_sha256, report.csvSha256);
    assert.equal(row.risk_weight_pct, String(i * 5));
    assert.equal(row.matched, "33583");
    assert(
      Math.abs(
        Number(row.avoided_usd_per_pair) + Number(row.missed_usd_per_pair) - Number(row.change_usd_per_order),
      ) < 1e-10,
    );
    if (i === 20)
      assert.deepEqual([row.quote_losses, row.selected_losses, row.switches], ["677", "504", "622"]);
  }

  await choose(50);
  assert.equal(await delta(), "+0.025¢");
  await find('[data-period-test="early"]').click();
  assert.equal(await delta(), "−0.039¢");
  await find('[data-period-test="late"]').click();
  assert.equal(await delta(), "+0.088¢");
  await find("#riskMarket").selectOption("BTC");
  await find('[data-horizon="250"]').click();
  const filtered = { view: "risk", weight: "50", asset: "BTC", delay: "250", period: "late" };
  assert.deepEqual(params(), filtered);
  const live = new URL(await find("#studyLive").getAttribute("href"), origin);
  assert.deepEqual(Object.fromEntries(live.searchParams), {
    view: "router",
    asset: "BTC",
    delays: "250,250,250,250",
  });

  async function checkFiltered() {
    await slider.waitFor();
    assert.deepEqual(params(), filtered);
    assert.equal(await find("#riskMarket").inputValue(), "BTC");
    await selected('[data-horizon="250"]');
    await selected('[data-period-test="late"]');
    await selected('[data-weight="50"]');
    assert.match(await find("#riskSample").innerText(), /BTC .*712 simulated pairs/i);
    assert.equal(await delta(), "+0.405¢");
    await checkPlot();
  }
  await page.reload();
  await checkFiltered();
  await find('[data-panel="markets"]').click();
  await find("#markets").waitFor();
  assert(await slider.isHidden());
  await page.goBack();
  await checkFiltered();
  await page.goForward();
  await selected('[data-panel="markets"]');
  assert(await slider.isHidden());

  await page.setViewportSize({ width: 320, height: 640 });
  await page.goto(origin + "/policy.html?view=risk&asset=XLM&delay=250&period=late&weight=200");
  await slider.waitFor();
  await selected('[data-weight="200"]');
  assert.match(await find("#riskSample").innerText(), /XLM .*687 simulated pairs/i);
  assert.match(await find("#switchTitle").innerText(), /^0 switches/i);
  assert.equal(await delta(), "0.00¢");
  assert(await find("#riskSvg").isVisible());
  await checkPlot();
  assert(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth));
  assert.deepEqual(errors, []);
  console.log(
    "Risk presets, keyboard, archive export, period reversal, links, history and narrow flat curve passed",
  );
}

run(exercise).catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
