// node tests/browser/terminal-scenario-link.cjs http://127.0.0.1:PORT
"use strict";
const assert = require("node:assert/strict");
const { readFile } = require("node:fs/promises");
const { run } = require("./terminal-router.cjs");

async function exercise(page, origin) {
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
  await page.addInitScript(() => {
    Object.defineProperty(navigator, "clipboard", { value: {
      writeText: async (url) => {
        if (window.denyCopy) throw new Error("Clipboard unavailable");
        window.copiedReplay = url;
      },
    }});
  });

  const find = (selector) => page.locator(selector);
  const copy = find("#sheet #copyReplay");
  const manual = find("#manualReplayLink");
  const selected = find('[data-horizon="250"][aria-pressed="true"]');
  const base = origin + "/study.html";
  async function open(url) {
    // Exercise a fresh visit, even when only the fragment has changed.
    await page.goto("about:blank");
    await page.goto(url);
    await copy.waitFor();
  }
  async function receipt() {
    const [file] = await Promise.all([page.waitForEvent("download"), find("#latencyJSON").click()]);
    return readFile(await file.path());
  }
  async function fallback() {
    await page.evaluate(() => { window.denyCopy = true; });
    await copy.click();
    await manual.waitFor();
    return manual.inputValue();
  }

  for (const [kind, width] of [["decision", 320], ["replay", 1440]]) {
    await page.setViewportSize({ width, height: 780 });
    await open(base + "#" + kind);
    await find('[data-horizon="250"]').click();
    await find('[data-reprice="custom"]').click();
    await find('[data-route-fee="bitstamp"]').fill("18.25");
    await find("#applyFees").click();
    await selected.waitFor();
    const sweep = await receipt();
    await copy.click();
    await page.waitForFunction(() => Boolean(window.copiedReplay));
    const link = await page.evaluate(() => window.copiedReplay);
    assert(link.startsWith(base + "#" + kind + "?delay=250&fees="));
    assert(new URLSearchParams(link.split("?")[1]).get("fees").split(",").includes("18.25"));

    await open(link);
    await selected.waitFor();
    assert.equal(await find("#policyTrial").isVisible(), kind === "decision");
    assert(sweep.equals(await receipt()), "Reopened sweep differs from exported receipt");
    await find("#mixDelays").click();
    await find('[data-mix="coinbase"]').selectOption("off");
    await find('[data-mix="kraken"]').selectOption("50");
    const mixed = await receipt();
    assert(!mixed.equals(sweep));
    const mixedLink = await fallback();
    assert(mixedLink.startsWith(base + "#" + kind + "?"));
    assert.notEqual(mixedLink, link);
    assert(await find("#sheet").evaluate((el) => el.scrollWidth <= el.clientWidth + 1));

    await open(mixedLink);
    assert.equal(await find('[data-mix="coinbase"]').inputValue(), "off");
    assert.equal(await find('[data-mix="kraken"]').inputValue(), "50");
    assert(mixed.equals(await receipt()), "Reopened mixed scenario differs from exported receipt");
    await find("#mixReset").click();
    await selected.waitFor();
    assert.equal(await fallback(), link);
    await find('[data-horizon="500"]').click();
    await manual.waitFor({ state: "hidden" });
    assert.notEqual(await fallback(), link);

    await find("#close").click();
    await find("#sheet").waitFor({ state: "hidden" });
    await find("#openReceipt").setInputFiles({ name: "local.json", mimeType: "application/json", buffer: sweep });
    await find("#replaySource").filter({ hasText: /Local file/i }).waitFor();
    assert.equal(await find("#copyReplay").count(), 0);
  }

  await page.goto("about:blank");
  await page.goto(base + "#decision?delay=37");
  await find("#exampleError").waitFor();
  assert(await find("#sheet").isHidden());
  await find("#pairedReplay").click();
  await copy.waitFor();
  assert(await find("#exampleError").isHidden());
  assert(await find("#policyTrial").isVisible());

  // Another link pasted into this tab, including with nested tiers open.
  await find('[data-reprice="custom"]').click();
  await find('[data-tier="kraken"]').click();
  await find("#tierPicker[open]").waitFor();
  await page.goto(base + "#replay?delay=250");
  await selected.waitFor();
  assert(await find("#policyTrial").isHidden());
  assert.equal(await find("#tierPicker").count(), 0);
  assert.equal(await find(".sheet-back").count(), 0);
  await page.goBack();
  await find("#policyTrial").waitFor();
  assert.equal(new URL(page.url()).hash, "#decision");
  await page.goForward();
  await selected.waitFor();
  assert(await find("#policyTrial").isHidden());
  assert.equal(new URL(page.url()).hash, "#replay?delay=250");

  // Release the older request after the newer link has finished loading.
  let release;
  const held = new Promise((resolve) => { release = resolve; });
  let started;
  const loading = new Promise((resolve) => { started = resolve; });
  await page.route("**/router-decision-example.json", async (route) => {
    started();
    await held;
    await route.fallback();
  }, { times: 1 });
  await page.goto(base + "#decision?delay=500");
  await loading;
  await page.goto(base + "#replay?delay=100");
  const last = find('[data-horizon="100"][aria-pressed="true"]');
  await last.waitFor();
  const response = page.waitForResponse("**/router-decision-example.json");
  release();
  await (await response).finished();
  await page.waitForFunction(() => !document.querySelector("[aria-busy=true]"));
  assert.equal(new URL(page.url()).hash, "#replay?delay=100");
  assert(await last.isVisible());
  assert(await find("#policyTrial").isHidden());
  await page.goto(base);
  await find("#sheet").waitFor({state: "hidden"});
  assert.deepEqual(errors, []);
  console.log("Public replay links, exact receipts, clipboard fallback, local file privacy and recovery passed");
}

run(exercise).catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
