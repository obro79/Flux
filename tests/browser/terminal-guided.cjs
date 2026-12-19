// node tests/browser/terminal-guided.cjs http://127.0.0.1:PORT
"use strict";
const assert = require("node:assert/strict");
const { readFile } = require("node:fs/promises");
const { setTimeout: wait } = require("node:timers/promises");
const { mockMarkets, run } = require("./terminal-router.cjs");

async function exercise(page, origin) {
  const { depth, errors } = await mockMarkets(page, origin, Date.now());
  const find = (selector) => page.locator(selector);
  const aware = find('[data-policy="aware"]');
  const price = find('[data-policy="price"]');
  const freeze = find("#routeFreeze");
  const risk = find('#policyState[data-reason="risk"]');
  const params = () => new URL(page.url()).searchParams;
  let sequence = 0;

  function bestAsk(size) {
    const updates = [{ side: "offer", price_level: "10000", new_quantity: String(size) }];
    const events = [{ type: "update", product_id: "BTC-USD", updates }];
    depth.get("coinbase").send(JSON.stringify({ channel: "l2_data", sequence_num: ++sequence, events }));
  }
  async function csv(selector) {
    const [file] = await Promise.all([page.waitForEvent("download"), find(selector).click()]);
    const text = await readFile(await file.path(), "utf8");
    const [header, ...lines] = text.trimEnd().split(/\r?\n/);
    const columns = header.split(",");
    return lines.map((line) => {
      const values = line.split(",");
      assert.equal(values.length, columns.length);
      return Object.fromEntries(columns.map((key, i) => [key, values[i]]));
    });
  }
  async function allocation(coinbase, kraken) {
    assert.equal(await find("#routeSavings").innerText(), coinbase ? "$3.00" : "$0.00");
    for (const [id, expected] of Object.entries({ coinbase, kraken })) {
      const cell = find('#routeRows [data-route-venue="' + id + '"] [data-field="allocation"]');
      assert.equal(await cell.innerText(), String(expected), id + " allocation");
    }
  }

  await page.goto(origin + "/?view=router&asset=BTC&size=3&fees=0,0,0,0&delays=250,250,250,250");
  await find("#routeState").filter({ hasText: /4\s*\/\s*4/ }).waitFor();
  assert.equal(await aware.getAttribute("aria-pressed"), "true");
  const benchmark = new URL(await find("#routeBenchmark").getAttribute("href"), page.url());
  assert.equal(benchmark.origin, origin);
  assert.equal(benchmark.pathname, "/policy.html");
  await allocation(1, 2);

  // BookHistory samples every 125 ms. Removing and restoring the cheap BTC
  // creates repeated $30 moves over a 250 ms horizon, well above the $3 edge.
  for (let i = 0; i < 16; i++) {
    await wait(250);
    bestAsk(i % 2);
  }
  await risk.waitFor();
  await allocation(0, 3);
  const guided = await csv("#routeCSV");
  const fills = guided.filter((row) => row.row_type === "fill");
  assert.deepEqual(fills.map((row) => [row.exchange, row.taken_base]), [["kraken", "3"]]);
  assert.equal(guided[0].savings_usd, "0");
  assert.equal(guided[0].baseline_exchange, "kraken");

  // Hold the same book so only the choice of policy can change the route.
  await freeze.click();
  assert.equal(await freeze.getAttribute("aria-pressed"), "true");
  await price.click();
  assert.equal(await price.getAttribute("aria-pressed"), "true");
  assert.equal(params().get("policy"), "price");
  await allocation(1, 2);
  await aware.click();
  assert.equal(await aware.getAttribute("aria-pressed"), "true");
  assert.equal(params().get("policy") ?? "aware", "aware");
  assert.equal(await freeze.getAttribute("aria-pressed"), "true");
  await risk.waitFor();
  await allocation(0, 3);
  await freeze.click();

  // The trial locks its plan on click. The subsequent price change should
  // hurt the split without moving the Kraken benchmark or guided allocation.
  await find("#routeLatency").click();
  const delay = find('[data-delay="coinbase"]');
  assert.equal(await delay.inputValue(), "250");
  await delay.fill("300");
  assert.deepEqual(errors,[]);
  await page.waitForURL(url=>url.searchParams.get("delays")==="300,250,250,250");
  assert.equal(params().get("delays"), "300,250,250,250");
  await find("#latencyRun").click();
  bestAsk(0);
  await find("#policyTrial").filter({ hasText: /\S/ }).waitFor();
  const rows = await csv("#policyCSV");
  assert.equal(rows.length, 1);
  const trial = rows[0];
  assert.equal(trial.choice, "single");
  assert.equal(trial.reason, "risk");
  assert(Number(trial.risk_usd) > 3);
  assert.equal(trial.coinbase_delay_ms, "300");
  assert.equal(trial.quoted_savings_usd, "3");
  assert.equal(trial.current_savings_usd, "-27");
  assert.equal(trial.aware_savings_usd, "0");
  assert.equal(trial.delta_usd, "27");
  assert.equal(trial.kraken_aware_base, "3");
  await find("#close").click();
  await find("#latencyPanel").waitFor({ state: "hidden" });
  assert.deepEqual(errors, []);
  console.log("Guided route chose Kraken, preserved the frozen price comparison and avoided a $27 loss");
}

run(exercise).catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
