// node tests/browser/terminal-policy-recovery.cjs http://127.0.0.1:PORT
"use strict";
const assert = require("node:assert/strict");
const { readFile } = require("node:fs/promises");
const { join } = require("node:path");
const { gunzipSync, gzipSync } = require("node:zlib");
const { run } = require("./terminal-router.cjs");

async function exercise(page, origin) {
  page.setDefaultTimeout(7000);
  const errors = [];
  const archive = await readFile(join(__dirname, "../../web/policy-study.csv.gz"));
  // Keep the gzip stream and CSV structure intact so only verification detects the edit.
  const csv = gunzipSync(archive);
  const start = csv.indexOf("BTC,");
  assert(start > 0);
  csv[start] = "X".charCodeAt(0);
  const corrupt = gzipSync(csv);
  const replies = [
    (route) => route.fulfill({ status: 404, body: "Missing recording" }),
    (route) => route.abort("internetdisconnected"),
    (route) => route.fulfill({ body: corrupt }),
    (route) => route.fulfill({ body: archive }),
  ];
  let requests = 0;
  page.on("pageerror", (error) => errors.push(error.message));
  await page.routeWebSocket(/.*/, (socket) => {
    errors.push("Unexpected socket " + socket.url());
    return socket.close();
  });
  await page.route("**/*", (route) => {
    const url = new URL(route.request().url());
    if (url.origin === origin && !url.pathname.startsWith("/api/") && route.request().method() === "GET") {
      if (url.pathname !== "/policy-study.csv.gz") return route.continue();
      requests++;
      const reply = replies.shift();
      if (reply) return reply(route);
    }
    errors.push("Unexpected request " + url.href);
    return route.abort();
  });

  const find = (selector) => page.locator(selector);
  const market = (asset) => find('#policyRows tr[data-asset="' + asset + '"] button').click();
  const url = origin + "/policy.html?asset=BTC&delay=250&usd=10000&profile=active&side=buy";
  const params = () => new URL(page.url()).searchParams;
  await page.goto(url + "&switch=1");
  await find("#receipt").waitFor();
  const stamp = await find("#record time").textContent();
  assert.equal(requests, 0, "Switches should load from the summary alone");
  await find("#showOrders").click();
  for (const attempt of [1, 2, 3]) {
    await find("#retryOrders").waitFor();
    assert.equal(requests, attempt);
    assert.match(await find("#orderStatus").innerText(), /verify/i);
    for (const id of ["receipt", "evidence", "tally"]) assert(await find("#" + id).isHidden());
    if (attempt === 2) {
      await find('[data-panel="all"]').click();
      await find("#overallRows tr").last().waitFor();
      assert.match(await find("#overallRows").innerText(), /33,583/);
      await find('[data-panel="markets"]').click();
      assert.equal(await find("#policyRows tr[data-asset]").count(), 12);
      await find("#retryOrders").waitFor();
      assert.equal(requests, attempt, "Changing panels should not silently retry");
    }
    await find("#retryOrders").click();
  }
  await find("#receipt").waitFor();
  assert.equal(requests, 4);
  assert(await find("#orderStatus").isHidden());
  assert.equal(await find("#record time").textContent(), stamp);
  assert.equal(params().get("order"), "43");
  await market("ETH");
  await find("#record").filter({ hasText: "ETH" }).waitFor();
  assert.equal(params().get("switch"), "1");
  assert.equal(requests, 4);

  // Hold the response until the user has moved on. Await the same shared
  // archive promise after release so the assertions cannot beat decompression.
  async function holdRecording() {
    let release;
    const gate = new Promise((resolve) => { release = resolve; });
    replies.push(async (route) => {
      await gate;
      await route.fulfill({ body: archive });
    });
    const started = page.waitForRequest(origin + "/policy-study.csv.gz");
    await page.goto(url + "&order=124&series=quoted");
    await started;
    await find("#orderStatus").waitFor();
    return async () => {
      release();
      await page.evaluate(async () => {
        const { loadOrders } = await import("/policy-orders.mjs");
        const { default: report } = await import("/policy-data.mjs");
        await loadOrders(report, report.scenarios[0]);
      });
    };
  }

  const finishSwitch = await holdRecording();
  await find("#showSwitches").click();
  await find("#next").click();
  await find('[data-series="each"]').click();
  assert.equal(params().get("switch"), "2");
  assert(!params().has("order"));
  const snapshot = () => page.evaluate(() => ({
    url: location.href,
    link: document.querySelector("#studyLive").href,
    text: document.querySelector("#inspect").innerText,
    cursor: document.querySelector("#cursor").getAttribute("aria-valuetext"),
  }));
  const switched = await snapshot();
  await finishSwitch();
  assert.deepEqual(await snapshot(), switched);
  assert.equal(requests, 5);

  const finishMarket = await holdRecording();
  await market("ETH");
  const ethStamp = await find("#record time").textContent();
  await find("#showOrders").click();
  await find("#orderStatus").waitFor();
  await finishMarket();
  await find("#receipt").waitFor();
  assert.equal(params().get("asset"), "ETH");
  assert.equal(params().get("order"), "25");
  assert.equal(await find("#record time").textContent(), ethStamp);
  assert(!params().has("switch"));
  assert.match(await find("#record").innerText(), /ETH/);
  assert.equal(await find("#showOrders").getAttribute("aria-pressed"), "true");
  assert.equal(requests, 6, "Market changes should share a pending download");
  assert.deepEqual(errors, []);
  console.log("Verified optional archive loading, failed downloads, integrity checks, retries and late responses");
}

run(exercise).catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
