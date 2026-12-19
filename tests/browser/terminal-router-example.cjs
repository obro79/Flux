// node tests/browser/terminal-router-example.cjs http://127.0.0.1:PORT
"use strict";
const assert = require("node:assert/strict");
const { readFile } = require("node:fs/promises");
const { join } = require("node:path");
const { run } = require("./terminal-router.cjs");

async function exercise(page, origin) {
  const filename = "router-decision-example.json";
  const bytes = await readFile(join(__dirname, "../../web", filename));
  const { expectedCSV, expectedPolicyCSV } = JSON.parse(bytes);
  const [header, ...lines] = expectedPolicyCSV.trim().split(/\r?\n/).map((line) => line.split(","));
  const rows = lines.map((cells) => Object.fromEntries(header.map((name, i) => [name, cells[i]])));
  assert.deepEqual(rows.map((row) => +row.coinbase_delay_ms), [0, 50, 100, 250, 500, 1000, 2000]);
  const errors = [];
  page.setDefaultTimeout(7000);
  page.on("pageerror", (error) => errors.push(error.message));
  await page.routeWebSocket(/.*/, (socket) => {
    errors.push("Unexpected socket " + socket.url());
    return socket.close();
  });
  await page.route("**/*", (route) => {
    const request = route.request();
    const url = new URL(request.url());
    if (url.origin === origin && request.method() === "GET" && !url.pathname.startsWith("/api/"))
      return route.continue();
    errors.push("Unexpected request " + url.href);
    return route.abort();
  });

  const find = (q) => page.locator(q);
  const study = origin + "/study.html";
  const usd = new Intl.NumberFormat("en-US", { style: "currency", currency: "USD" });
  async function check(row) {
    await find("#policyTrial").waitFor();
    assert.equal(await find('[data-horizon][aria-pressed="true"]').getAttribute("data-horizon"), row.coinbase_delay_ms);
    const why = await find("#policyWhy").innerText();
    assert(why.includes(Number(row.coinbase_delay_ms).toLocaleString("en-US") + " ms"));
    assert.match(why, row.choice === "single" ? /Bitfinex alone/i : /keep the split/i);
    for (const [id, field] of [
      ["priceArrival", "current_savings_usd"],
      ["awareArrival", "aware_savings_usd"],
      ["policyDelta", "delta_usd"],
    ]) {
      const value = (await find("#" + id).innerText()).replace("−", "-").replace(/^\+/, "");
      assert.equal(value, usd.format(Number(row[field])), id + " at " + row.coinbase_delay_ms + " ms");
    }
  }
  async function download(selector) {
    const [file] = await Promise.all([page.waitForEvent("download"), find(selector).click()]);
    return readFile(await file.path());
  }
  async function close() {
    await find("#close").click();
    await find("#sheet").waitFor({ state: "hidden" });
    await page.waitForFunction(() => !location.hash);
  }

  await page.goto(study + "#decision");
  await check(rows[5]);
  assert.match(await find("#replayResult").innerText(), /1 s .*Bitfinex alone avoided a \$0\.86 loss/);
  assert.match(await find("#replayAllocation").innerText(), /82\.3% Bitfinex .*17\.7% Bitstamp/);
  assert.equal(await find("[data-horizon]").count(), 7);
  await find('[data-horizon="1000"]').press("Home");
  for (const [i, row] of rows.entries()) {
    if (i) await page.keyboard.press("ArrowRight");
    await check(row);
    assert.equal(await find("[data-horizon]:focus").getAttribute("data-horizon"), row.coinbase_delay_ms);
  }
  await page.keyboard.press("ArrowLeft");
  await check(rows[5]);
  await find('[data-reprice="entry"]').click();
  assert.match(await find("#replaySource").innerText(), /recalculated scenario/i);
  assert(!(await download("#policyCSV")).equals(Buffer.from(expectedPolicyCSV)));
  await find('[data-reprice="original"]').click();
  await check(rows[5]);
  for (const [selector, expected] of [
    ["#latencyCSV", Buffer.from(expectedCSV)],
    ["#policyCSV", Buffer.from(expectedPolicyCSV)],
    ["#latencyJSON", bytes],
  ]) assert((await download(selector)).equals(expected), selector + " changed the recorded bytes");

  await page.setViewportSize({ width: 320, height: 740 });
  await page.evaluate(() => document.fonts.ready);
  for (const i of [3, 5]) {
    await find('[data-horizon="' + rows[i].coinbase_delay_ms + '"]').click();
    await check(rows[i]);
    if (i === 3) assert.match(await find("#replayResult").innerText(), /250 ms .*both strategies lost \$0\.96/i);
    for (const selector of ["#sheet", "#policyTrial", "#sweepResults", ".replay-finding"])
      assert(await find(selector).evaluate((el) => el.scrollWidth <= el.clientWidth + 1), selector + " overflows");
  }
  await find("#latencyEvidence summary").click();
  assert(await find("#latencyEvidence .test-scroll").evaluate(el => el.scrollWidth <= el.clientWidth));
  await find("#latencyCoverage").evaluate(el => el.scrollIntoView({block:"end"}));
  const titleUncovered = await find(".sheet-head").evaluate(el => {
    const {left, top, width, height} = el.getBoundingClientRect();
    for (let offset = 4; offset < height - 4; offset += 3) {
      for (let x = 4; x < width - 4; x += 4) {
        if (!el.contains(document.elementFromPoint(left+x,top+offset))) return false;
      }
    }
    return true;
  });
  assert(titleUncovered, "A chart marker sits above the sticky title");
  await close();
  await page.route(origin + "/" + filename, (route) => route.fulfill({ status: 404 }), { times: 1 });
  await find("#pairedReplay").click();
  await find("#exampleError").waitFor();
  assert(await find("#sheet").isHidden());
  await find("#pairedReplay").click();
  await check(rows[5]);
  assert.equal(new URL(page.url()).hash, "#decision");
  assert(await find("#exampleError").isHidden());
  await close();
  await page.goto("about:blank");
  await page.goto(study + "#replay");
  await find("#sheet").waitFor();
  assert.match(await find("#sheetTitle").innerText(), /Quote only/i);
  assert(await find("#policyTrial").isHidden());
  assert.equal((await find("#latencySavings").innerText()).replace("−", "-"), "-$4.02");
  await close();
  assert.deepEqual(errors, []);
  console.log("Paired BTC replay, seven delays, keyboard, fees, exports, phone layout and recovery passed");
}

run(exercise).catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
