// node tests/browser/terminal-study-replay.cjs http://127.0.0.1:PORT
"use strict";
const assert = require("node:assert/strict");
const { readFile } = require("node:fs/promises");
const { run } = require("./terminal-router.cjs");

async function exercise(page, origin) {
  const [{ verifyReceipt }, { trialCSV }, { referenceFees }, { quoteFrame }, { evaluateExecution }] =
    await Promise.all([
      import("../../web/router-receipt.mjs"),
      import("../../web/router-trials.mjs"),
      import("../../web/router-fees.mjs"),
      import("../../web/router-experiment.mjs"),
      import("../../web/router-execution.mjs"),
    ]);
  const errors = [];
  let importing = false;
  page.setDefaultTimeout(7000);
  page.on("pageerror", (error) => errors.push(error.message));
  await page.routeWebSocket(/.*/, (socket) => {
    errors.push("Unexpected socket " + socket.url());
    return socket.close();
  });
  await page.route("**/*", async (route) => {
    const request = route.request();
    const url = new URL(request.url());
    // A fragment change can prompt Chromium to reload the favicon even while
    // offline. Inline the test page's icon so every import request is a failure.
    if (
      !importing &&
      url.origin === origin &&
      url.pathname === "/study.html" &&
      request.isNavigationRequest()
    ) {
      const response = await route.fetch();
      const body = (await response.text()).replace('rel="icon" href="/flux.svg"', 'rel="icon" href="data:,"');
      return route.fulfill({ response, body });
    }
    if (
      !importing &&
      url.origin === origin &&
      request.method() === "GET" &&
      !url.pathname.startsWith("/api/")
    )
      return route.continue();
    errors.push("Unexpected request " + request.method() + " " + url.pathname);
    return route.abort();
  });

  const find = (selector) => page.locator(selector);
  const sheet = find("#sheet");
  const input = find('input[type="file"]#openReceipt');
  const usd = new Intl.NumberFormat("en-US", { style: "currency", currency: "USD" });
  async function price(id, amount) {
    const node = find("#" + id);
    await node.waitFor();
    const text = (await node.innerText()).replace("−", "-").replace(/^\+/, "");
    assert.equal(text, amount == null ? "—" : usd.format(amount), id);
  }
  async function original() {
    await sheet.waitFor();
    await price("latencyQuote", 22.8);
    await price("latencySavings", -4.02);
  }
  async function close() {
    await find("#close").click();
    await sheet.waitFor({ state: "hidden" });
  }
  async function download(selector) {
    const [file] = await Promise.all([page.waitForEvent("download"), find(selector).click()]);
    return readFile(await file.path(), "utf8");
  }

  await page.goto(origin + "/study.html#replay");
  await original();
  assert.match(await find("#sheetTitle").innerText(), /Quote only/);
  assert.match(await find("#replayScope").innerText(), /Read-only.*history.*Latency aware/);
  assert.match(await find("#replaySource").innerText(), /Fixed example.*Active fees.*Study filters/);
  assert.equal(await find("#replayStatus").getAttribute("role"), "status");
  await page.evaluate(() => {
    const create = URL.createObjectURL;
    URL.createObjectURL = () => {
      URL.createObjectURL = create;
      throw new Error("Download blocked");
    };
  });
  await find("#latencyJSON").click();
  assert.match(await find("#replayDownloadError").innerText(), /JSON download.*Try again/);
  await original();
  const receipt = await download("#latencyJSON");
  assert.equal(await find("#replayDownloadError").textContent(), "");
  const trials = verifyReceipt(receipt);
  const sample = trials.find((trial) => trial.delays.coinbase === 1000);
  const { frame, arrivals } = sample;
  assert.deepEqual([frame.asset, frame.side, frame.quantity], ["BTC", "buy", 5]);
  assert.equal(await download("#latencyCSV"), trialCSV(trials));
  await find('[data-horizon="250"]').click();
  await price("latencySavings", 4.52);
  await find('[data-horizon="1000"]').click();
  await original();

  // Recompute the decision and the later fills from the exact exported books.
  const enabled = Object.keys(frame.snapshot).filter((id) => frame.snapshot[id].state !== "excluded");
  const zero = Object.fromEntries(Object.keys(frame.fees).map((id) => [id, 0]));
  for (const [profile, fees] of [
    ["entry", referenceFees],
    ["zero", zero],
  ]) {
    await find('[data-reprice="' + profile + '"]').click();
    assert.match(await find("#replaySource").innerText(), /Recalculated scenario/);
    assert.equal(await find("[data-reprice]:focus").getAttribute("aria-pressed"), "true");
    const next = quoteFrame({ ...frame, enabled, fees }, frame.snapshot, frame.asOf);
    const outcome = evaluateExecution(next, arrivals);
    await price("latencyQuote", outcome.quotedSavings);
    await price("latencySavings", outcome.savings);
  }
  await find('[data-reprice="original"]').click();
  await original();

  const delays = { coinbase: 250, kraken: 500, bitstamp: 1000, bitfinex: 100 };
  await find("#mixDelays").click();
  for (const [venue, ms] of Object.entries(delays))
    await find('select[data-mix="' + venue + '"]').selectOption(String(ms));
  await price("latencySavings", -53.77);
  const mixed = verifyReceipt(await download("#latencyJSON"));
  assert.equal(mixed.length, 1);
  assert.deepEqual(mixed[0].delays, delays);
  assert.equal(mixed[0].frame.asOf, frame.asOf);
  assert.equal(usd.format(mixed[0].outcome.savings), "-$53.77");
  for (const [venue, ms] of Object.entries(delays)) {
    const source = trials.find((trial) => trial.delays[venue] === ms);
    assert.deepEqual(mixed[0].arrivals[venue], source.arrivals[venue]);
  }
  await find("#mixReset").click();
  await original();
  await close();

  await find('[data-order="sell-5"]').click();
  await find('[data-profile="zero"]').click();
  for (const width of [390, 320]) {
    await page.setViewportSize({ width, height: width === 320 ? 568 : 844 });
    await find("#studyReplay").click();
    await original();
    assert.equal(await find(".test-intro strong").innerText(), "Buy 5 BTC");
    assert.match(await find(".test-intro > span").innerText(), /Active fees/);
    await find('[data-horizon="250"]').click();
    await price("latencySavings", 4.52);
    assert(
      await sheet.evaluate(
        (el) => document.documentElement.scrollWidth <= innerWidth && el.scrollWidth <= el.clientWidth + 1,
      ),
      "Replay overflow at " + width,
    );
    await find("#mixDelays").click();
    assert.equal(await find("select[data-mix]:focus").count(), 1);
    assert.match(await find("#replaySource").innerText(), /Recalculated scenario/);
    assert(await sheet.evaluate((el) => el.scrollWidth <= el.clientWidth + 1), "Mixed delay overflow");
    await find("#mixReset").click();
    assert.equal(await find("#mixDelays:focus").count(), 1);
    await price("latencySavings", 4.52);
    await close();
    assert.equal(new URL(page.url()).searchParams.get("order"), "sell-5");
    assert.equal(new URL(page.url()).searchParams.get("profile"), "zero");
  }

  // Reject every request during local import except the intercepted favicon.
  await page.evaluate(() => document.fonts.ready);
  importing = true;
  await page.context().setOffline(true);
  const file = { name: "saved.json", mimeType: "application/json", buffer: Buffer.from(receipt) };
  const error = find("#receiptError");
  await input.setInputFiles({ ...file, buffer: Buffer.from("{") });
  await error.filter({ hasText: /Invalid JSON.*saved by Router/ }).waitFor();
  assert(await sheet.isHidden());
  assert.equal(await find("#openFile:focus").count(), 1);
  await page.evaluate(() => {
    const read = File.prototype.text;
    File.prototype.text = async () => {
      File.prototype.text = read;
      throw new Error("Read blocked");
    };
  });
  await input.setInputFiles(file);
  await error.filter({ hasText: /Could not read.*Check access/ }).waitFor();
  await input.setInputFiles(file);
  await original();
  assert(await error.isHidden());
  assert.match(await find("#replaySource").innerText(), /matched.*on this device.*source unverified/);
  await find('[data-reprice="zero"]').click();
  assert.match(await find("#replaySource").innerText(), /Recalculated scenario/);
  assert.match(await find("#replaySource").innerText(), /source unverified/);
  await find('[data-reprice="original"]').click();
  await original();
  await find('[data-horizon="250"]').click();
  await price("latencySavings", 4.52);
  await close();

  const edited = JSON.parse(receipt);
  edited.expectedCSV += "altered";
  await input.setInputFiles({ ...file, name: "edited.json", buffer: Buffer.from(JSON.stringify(edited)) });
  await error.filter({ hasText: /Could not verify.*CSV differs/ }).waitFor();
  assert(await sheet.isHidden());
  await input.setInputFiles(file);
  await original();
  await close();
  assert.deepEqual(errors, []);
  console.log(
    "Recorded BTC replay, fee changes, verified downloads, mobile navigation and offline import passed",
  );
}

run(exercise).catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
