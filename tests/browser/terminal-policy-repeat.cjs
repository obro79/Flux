// node tests/browser/terminal-policy-repeat.cjs http://127.0.0.1:PORT
"use strict";
const assert = require("node:assert/strict");
const { mockMarkets, run } = require("./terminal-router.cjs");

async function exercise(page, origin) {
  const [{ default: first }, { default: second }, { signed }] = await Promise.all([
    import("../../web/policy-data.mjs"),
    import("../../web/policy-repeat.mjs"),
    import("../../web/usd.mjs"),
  ]);
  const { errors } = await mockMarkets(page, origin);
  const archives = [];
  page.on("request", (request) => {
    const path = new URL(request.url()).pathname;
    if (path.endsWith(".csv.gz")) archives.push(path);
  });
  const find = (selector) => page.locator(selector);
  const params = () => new URL(page.url()).searchParams;
  const link = async (selector) => new URL(await find(selector).getAttribute("href"), origin);
  const time = (report) => new Date(report.startedAt).toISOString().slice(11, 16);
  const count = (n) => n.toLocaleString("en-US");
  const sum = (report, key) => report.scenarios.reduce((n, s) => n + s[key], 0);
  const fields = ["asset", "side", "usd", "delay", "profile"];
  const scenario = second.scenarios.find(
    (s) =>
      s.overrides &&
      first.scenarios.some((other) => other.overrides >= 2 && fields.every((key) => s[key] === other[key])),
  );
  assert(scenario, "Need a shared scenario with multiple first-run switches");
  const query = new URLSearchParams(fields.map((key) => [key, scenario[key]]));
  const repeatArchive = "/policy-repeat.csv.gz";
  const originalArchive = "/policy-study.csv.gz";
  assert.notEqual(second.csvSha256, first.csvSha256);
  assert(Date.parse(second.startedAt) > Date.parse(first.recordedAt));

  async function active(report) {
    const repeat = report === second;
    await find((repeat ? "#secondRun" : "#firstRun") + '[aria-current="true"]').waitFor();
    assert.equal(params().get("run"), repeat ? "repeat" : null);
    assert.equal(await find("#digest").textContent(), report.csvSha256);
    assert.equal((await link("#policyDownload")).pathname, repeat ? repeatArchive : originalArchive);
  }

  for (const width of [390, 1440]) {
    archives.length = 0;
    await page.setViewportSize({ width, height: 850 });
    await page.goto(origin + "/policy.html?" + query + "&switch=2");
    await active(first);
    assert.equal(await find("#firstRun").innerText(), time(first));
    assert.equal(await find("#secondRun").innerText(), time(second));
    assert.equal(params().get("switch"), "2");
    await find("#secondRun").click();
    await active(second);
    assert.equal(params().get("switch"), "1");
    const market = find(`#policyRows [data-asset="${scenario.asset}"] button`);
    await market.click();
    const [stamp, , , , , quantity] = scenario.switches[0];
    await find("#record time")
      .filter({ hasText: new Date(stamp).toISOString().slice(11, 23) })
      .waitFor();
    const live = (await link("#studyLive")).searchParams;
    assert.equal(live.get("asset"), scenario.asset);
    assert.equal(Number(live.get("size")), quantity);
    assert(!live.has("run"));
    assert.deepEqual(archives, []);

    await find("#showOrders").click();
    await find("#record .arrival-lines").waitFor();
    await find("#cursor").press("End");
    assert.equal(params().get("order"), String(scenario.n));
    assert.equal((await link("#firstRun")).searchParams.get("order"), "1");
    if (width === 390) {
      await find("#backToTable").click();
      await market.waitFor();
      assert.equal(params().get("run"), "repeat");
      assert.equal(params().get("switch"), "1");
    }
    await find('[data-panel="all"]').click();
    await find("#runComparison").waitFor();
    assert.match(await find("#certainty").innerText(), /−9\.8¢ to \+7\.7¢.*cannot be told from zero.*losses could not rise/);
    for (const [i, report] of [first, second].entries()) {
      const row = find("#runComparison tbody tr").nth(i);
      const value = (key) => sum(report, key);
      const delta = (value("awareTotal") - value("currentTotal")) / value("matched");
      assert.deepEqual(await row.locator("th, td").allTextContents(), [
        time(report),
        count(value("matched")),
        count(value("currentLosses")),
        count(value("awareLosses")),
        signed(delta, true),
        ["−0.29¢ to −0.02¢", "−9.8¢ to +7.7¢"][i],
        count(value("avoided")),
        count(value("missed")),
      ]);
      assert.equal(await row.getAttribute("aria-current"), i === 1 ? "true" : null);
    }

    await find('[data-panel="risk"]').click();
    await find("#riskWeight").waitFor();
    assert.equal(await find("#riskWeight").inputValue(), "100");
    const losses = find("#riskRows tr")
      .filter({ hasText: /^Losses/ })
      .locator("td");
    assert.deepEqual(
      await losses.allInnerTexts(),
      ["currentLosses", "awareLosses"].map((k) => count(sum(second, k))),
    );
    assert.deepEqual(await find("#riskOutcomes [data-count]").allInnerTexts(), [
      count(sum(second, "avoided")),
      count(sum(second, "missed")),
      count(sum(second, "matchedOverrides") - sum(second, "avoided") - sum(second, "missed")),
    ]);
    assert.deepEqual(archives, [repeatArchive]);
    await find("#riskMarket").selectOption("BTC");
    await find('[data-horizon="250"]').click();
    await find('[data-period-test="early"]').click();
    await find('[data-weight="50"]').click();
    await find("#firstRun").click();
    await active(first);
    await find("#riskWeight").waitFor();
    assert.deepEqual(Object.fromEntries(params()), {
      view: "risk",
      asset: "BTC",
      delay: "250",
      period: "early",
      weight: "50",
    });
    assert.equal(await find("#riskWeight").inputValue(), "50");
    assert.deepEqual(archives, [repeatArchive, originalArchive]);
  }
  // On desktop the recording picker stays available beside the order inspector.
  await page.goto(origin + "/policy.html?" + query + "&order=2");
  await find("#record .arrival-lines").waitFor();
  assert.equal(params().get("order"), "2");
  await find("#secondRun").click();
  await active(second);
  await find("#record .arrival-lines").waitFor();
  assert.equal(params().get("order"), "1");
  assert.equal(await find("#position").textContent(), "1 / " + scenario.n);
  assert.deepEqual(errors, []);
  console.log(
    "Recording links, switch and order resets, archive isolation, risk filters and comparison passed",
  );
}

run(exercise).catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
