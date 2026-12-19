// node tests/browser/terminal-policy-responsive.cjs http://127.0.0.1:PORT
"use strict";
const assert = require("node:assert/strict");
const { mockMarkets, run } = require("./terminal-router.cjs");

async function exercise(page, origin) {
  const { errors } = await mockMarkets(page, origin);
  const base = origin + "/policy.html";
  const btc = base + "?asset=BTC&delay=250";
  const archive = origin + "/policy-study.csv.gz";
  const find = (q) => page.locator(q);
  const param = (name) => new URL(page.url()).searchParams.get(name);
  const resize = (width) => page.setViewportSize({ width, height: 850 });
  const focused = async (selector) => {
    await find(selector + ":focus").waitFor();
  };
  const rows = () => find("#policyRows tr").evaluateAll((list) => list.map((row) => row.dataset.asset));
  const stamp = () => find("#record time").textContent();

  await page.goto(btc + "&switch=1");
  await find("#policyRows").waitFor();
  await page.evaluate(() => document.fonts.ready);
  const original = await rows();
  for (const key of ["switches", "paired"]) {
    await resize(1440);
    await find("[data-sort=" + key + "]").click();
    const sorted = await rows();
    await resize(320);
    await find("#compactSort").waitFor();
    assert.equal(param("sort"), key + "-desc");
    assert.equal(await find("#marketSort").inputValue(), key + "-desc");
    assert.deepEqual(await rows(), sorted);
    assert.equal(await find("#compactSort span").innerText(), key === "paired" ? "Paired ↓" : "Switches ↓");
    const fits = await find("#compactSort").evaluate((label) => {
      const rect = label.getBoundingClientRect();
      return rect.left >= 0 && rect.right <= innerWidth && label.scrollWidth <= label.clientWidth + 1 &&
        label.parentElement.scrollWidth <= label.parentElement.clientWidth + 1 &&
        document.documentElement.scrollWidth <= innerWidth;
    });
    assert(fits, key + " sort overflows at 320px");
    await find("#marketSort").selectOption({ value: "" });
    assert.equal(param("sort"), null);
    assert.equal(await find("#compactSort span").innerText(), "Sort");
    assert.deepEqual(await rows(), original);
  }

  await page.goto(btc + "&order=43&series=quoted&detail=1");
  await find("#receipt").waitFor();
  const first = await stamp();
  await find("#backToTable").click();
  await focused('#policyRows tr[data-asset="BTC"] button');
  await page.keyboard.press("Enter");
  await find("#receipt").waitFor();
  assert.equal(param("order"), "43");
  assert.equal(param("series"), "quoted");
  assert.equal(await stamp(), first);
  assert.equal(await find("#cursor").inputValue(), "42");
  assert.equal(await find('[data-series="quoted"]').getAttribute("aria-pressed"), "true");

  // Start from a wide URL without the phone detail flag. The focused
  // inspector must stay open when crossing the layout breakpoint.
  await resize(1440);
  await page.goto(btc + "&order=43&series=quoted");
  await find("#cursor").waitFor();
  await find("#cursor").focus();
  await resize(929);
  await find("#markets.is-detail #cursor:focus").waitFor();
  assert.equal(param("detail"), "1");
  await resize(1440);
  await find("#policyRows").waitFor();
  await focused("#cursor");
  await page.keyboard.press("ArrowRight");
  assert.equal(param("order"), "44");

  await page.goto(base + "?view=matrix");
  const cells = find("#matrix td button");
  await cells.first().focus();
  await page.keyboard.press("Control+ArrowDown");
  assert(await cells.first().evaluate((el) => el === document.activeElement));
  await page.keyboard.press("ArrowDown");
  assert(await cells.nth(16).evaluate((el) => el === document.activeElement));

  // Intercept one request at a time, releasing it only after checking the
  // pending UI. This also prevents a fast retry from hiding a focus loss.
  async function holdNext(trigger) {
    const { promise, resolve } = Promise.withResolvers();
    await page.route(archive, (route) => resolve(route), { times: 1 });
    await Promise.all([page.waitForRequest(archive), trigger()]);
    return promise;
  }
  await page.goto(btc + "&switch=3");
  const third = await stamp();
  const route = await holdNext(() => find("#showOrders").click());
  await find("#orderStatus").waitFor();
  await find("#showSwitches").click();
  assert.equal(param("switch"), "3");
  assert.equal(await stamp(), third);
  await route.continue();
  await page.evaluate(async () => {
    const { loadOrders } = await import("/policy-orders.mjs");
    const { default: report } = await import("/policy-data.mjs");
    await loadOrders(report, report.scenarios[0]);
  });
  assert.equal(param("switch"), "3");
  assert.equal(await stamp(), third);
  await find("#showOrders").click();
  await find("#receipt").waitFor();
  assert.equal(param("order"), "131");
  assert.equal(await stamp(), third);

  for (const [url, retry, status, control] of [
    [btc + "&order=43", "#retryOrders", "#orderStatus", "#cursor"],
    [base + "?view=risk", "#riskRetry", "#riskStatus", "#riskWeight"],
  ]) {
    await page.route(archive, (request) => request.fulfill({ status: 404 }), { times: 1 });
    await page.goto(url);
    await find(retry).waitFor();
    await find(retry).focus();
    for (const success of [false, true]) {
      const request = await holdNext(() => page.keyboard.press("Enter"));
      await focused(status);
      if (success) await request.continue();
      else await request.fulfill({ status: 503 });
      await focused(success ? control : retry);
    }
  }
  assert.deepEqual(errors, []);
  console.log("Compact sorting, order selection, resize focus, matrix keys, delayed recording and retry focus passed");
}

run(exercise).catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
