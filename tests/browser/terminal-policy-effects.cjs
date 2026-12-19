// node tests/browser/terminal-policy-effects.cjs http://127.0.0.1:PORT
"use strict";
const assert = require("node:assert/strict");
const { readFile } = require("node:fs/promises");
const { join } = require("node:path");
const { gunzipSync } = require("node:zlib");
const { mockMarkets, run } = require("./terminal-router.cjs");

const scenario = ["asset", "side", "usd", "profile", "delay"];
const examples = ["#effectAvoided", "#effectMissed"];

async function recording(name) {
  const bytes = await readFile(join(__dirname, "../../web/policy-" + name + ".csv.gz"));
  const [header, ...lines] = gunzipSync(bytes).toString().trim().split(/\r?\n/);
  const keys = header.split(",");
  return lines.map((line) => {
    const cells = line.split(",");
    return Object.fromEntries(keys.map((key, i) => [key, cells[i]]));
  });
}

// At 1× the recorded decisions give an independent check on the risk slider.
// Order numbers include unpaired observations, but effect denominators do not.
function effects(rows, delay) {
  const pairs = rows.filter((r) => r.status === "complete" && (!delay || Number(r.delay) === delay));
  const groups = Array.from({ length: 3 }, () => ({ count: 0, cents: 0, largest: null }));
  for (const row of pairs) {
    if (row.choice !== "single") continue;
    const delta = Number(row.awareSavings) - Number(row.currentSavings);
    const group = groups[delta > 0 ? 0 : delta < 0 ? 1 : 2];
    group.count++;
    group.cents += (100 * delta) / pairs.length;
    if (delta && (!group.largest || Math.abs(delta) > Math.abs(group.largest.delta))) {
      group.largest = { ...row, delta };
    }
  }
  for (const { largest } of groups.slice(0, 2)) {
    assert(largest, "Expected both kinds of switch");
    largest.order =
      1 +
      rows.filter(
        (row) =>
          scenario.every((key) => row[key] === largest[key]) && Number(row.asOf) < Number(largest.asOf),
      ).length;
  }
  return groups;
}

async function exercise(page, origin) {
  const { errors } = await mockMarkets(page, origin);
  const [first, repeat] = await Promise.all([recording("study"), recording("repeat")]);
  const find = (selector) => page.locator(selector);
  const params = () => new URL(page.url()).searchParams;
  const outcomes = find("#riskOutcomes tbody tr");

  async function checkRisk(groups, runName, delay) {
    await outcomes.first().waitFor();
    assert.equal(params().get("view"), "risk");
    assert.equal(params().get("run"), runName);
    assert.equal(await find("#riskWeight").inputValue(), "100");
    assert.equal(
      await find('[data-horizon][aria-pressed="true"]').getAttribute("data-horizon"),
      String(delay),
    );
    assert.equal(await outcomes.count(), groups.length);
    for (const [i, group] of groups.entries()) {
      const row = outcomes.nth(i);
      const count = await row.locator("td[data-count]").innerText();
      assert.equal(Number(count.replaceAll(",", "")), group.count);
      const label = await row.locator("td[data-effect]").innerText();
      assert.match(label, /¢/);
      const value = Number(label.replace("−", "-").replace("¢", "").trim());
      assert(Math.abs(value - group.cents) <= 0.0005, label + " vs " + group.cents + " cents per pair");
    }
  }

  for (const width of [390, 1440]) {
    await page.setViewportSize({ width, height: 850 });
    for (const [runName, rows] of [
      [null, first],
      ["repeat", repeat],
    ]) {
      await page.goto(origin + "/policy.html?view=risk" + (runName ? "&run=repeat" : ""));
      await find("#riskWeight").waitFor();
      for (const delay of [0, 250]) {
        if (delay) await find('[data-horizon="250"]').click();
        const groups = effects(rows, delay);
        await checkRisk(groups, runName, delay);
        for (const [i, selector] of examples.entries()) {
          const row = groups[i].largest;
          const link = find(selector);
          const target = new URL(await link.getAttribute("href"), page.url());
          assert.equal(target.origin, origin);
          assert.equal(target.searchParams.get("run"), runName);
          await link.click();
          const time = new Date(Number(row.asOf)).toISOString().slice(11, 23);
          await find("#record time").filter({ hasText: time }).waitFor();
          if (width === 390) await find("#markets.is-detail #record").waitFor();
          assert.equal(params().get("run"), runName);
          for (const key of [...scenario, "order"]) assert.equal(params().get(key), String(row[key]), key);
          assert.equal(await find("#cursor").inputValue(), String(row.order - 1));
          assert.equal(await find("#showOrders").getAttribute("aria-pressed"), "true");
          const live = new URL(await find("#studyLive").getAttribute("href"), origin);
          assert.equal(Number(live.searchParams.get("size")), Number(row.quantity));
          await page.goBack();
          await checkRisk(groups, runName, delay);
        }
      }
      await find('[data-weight="0"]').click();
      assert.equal(await find("#riskWeight").inputValue(), "0");
      for (const selector of examples) assert(await find(selector).isHidden(), selector);
    }
  }
  assert.deepEqual(errors, []);
  console.log(
    "Risk effects and linked orders matched both recordings and the 250 ms slice at 390 and 1440 px",
  );
}

run(exercise).catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
