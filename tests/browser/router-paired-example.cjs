// Opt in: node tests/browser/router-paired-example.cjs http://127.0.0.1:PORT /new/path/example.json
// A teaching case, never an estimate of performance. Select on the pre-arrival
// decisions alone. The result can be a gain, loss, tie or missing comparison.
"use strict";
const assert = require("node:assert/strict");
const { writeFile } = require("node:fs/promises");
const { chromium } = require("playwright-core");
const { headers } = require("../../web/vercel.json");

async function capture(seconds) {
  const [{ DepthPool }, { BookHistory }, { planBatch }, { measureHorizons }, { executionReceipt }, { ids }] =
    await Promise.all([
      import("/depth-pool.mjs"),
      import("/router-motion.mjs"),
      import("/policy-experiment.mjs"),
      import("/router-experiment.mjs"),
      import("/router-receipt.mjs"),
      import("/router-settings.mjs"),
    ]);
  const asset = "BTC";
  const pool = new DepthPool();
  const history = new BookHistory(pool);
  const pause = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
  const matches = ({ frame, decision }) => decision.choice === "single" && frame.result.savings >= 0.01;
  let checked = 0, full = 0, changed = 0;
  try {
    pool.sync(asset, ids);
    history.start(asset);
    await pause(25000);
    const stop = Date.now() + seconds * 1000;
    while (Date.now() < stop) {
      await pause(500);
      const now = Date.now();
      const snapshot = pool.latest(now);
      checked++;
      if (checked % 30 === 0) console.log(JSON.stringify({ checked, full, changed,
        states: ids.map((id) => snapshot[id].state) }));
      if (!ids.every((id) => snapshot[id].book)) continue;
      full++;
      // Use the public benchmark's standard sizes, fee tiers, sides and delays.
      const plan = planBatch(asset, snapshot, now, history.snapshot(now, asset)).find(matches);
      if (!plan) continue;
      const { quantity, side, fees } = plan.frame;
      const trials = await measureHorizons(pool, { asset, quantity, side, fees, enabled: ids, history });
      // Reconfirm the choices at the actual lock, before considering any fills.
      const selected = trials.find((t) => t.delays.coinbase === plan.delay);
      if (!ids.every((id) => selected.frame.snapshot[id].book) || !matches(selected)) {
        changed++;
        continue;
      }
      return { text: executionReceipt(trials), checked, full, changed,
        delay: plan.delay, profile: plan.profile, usd: plan.usd, side };
    }
    throw new Error(`No qualifying decision. Checked ${checked}, full ${full}, changed at lock ${changed}.`);
  } finally {
    history.stop();
    pool.stop();
  }
}

async function main() {
  const url = new URL(process.argv[2]);
  const output = process.argv[3];
  const seconds = Number(process.argv[4] ?? 300);
  assert(url.protocol === "http:" && ["127.0.0.1", "localhost"].includes(url.hostname));
  assert(output?.endsWith(".json") && Number.isInteger(seconds) && seconds >= 1 && seconds <= 1800);
  const browser = await chromium.launch({ channel: "chrome", headless: true });
  const timer = setTimeout(() => browser.close().catch(() => {}), (seconds + 65) * 1000);
  try {
    const page = await browser.newPage({ serviceWorkers: "block" });
    page.on("console", (line) => { if (line.type() === "log") console.log(line.text()); });
    const csp = headers[0].headers.find((h) => h.key === "Content-Security-Policy");
    await page.route("**/*", (route) => {
      const request = route.request();
      if (request.url() === url.href && request.isNavigationRequest())
        return route.fulfill({ contentType: "text/html", headers: { [csp.key]: csp.value }, body: "<!doctype html>" });
      const target = new URL(request.url());
      return target.origin === url.origin && /^\/[\w-]+\.mjs$/.test(target.pathname)
        ? route.continue()
        : route.abort();
    });
    await page.goto(url.href);
    const { text, ...selection } = await page.evaluate(capture, seconds);
    const [{ verifyReceipt }, { policyCSV }] = await Promise.all([
      import("../../web/router-receipt.mjs"), import("../../web/router-policy-trials.mjs"),
    ]);
    const trials = verifyReceipt(text);
    assert.equal(trials.length, 7);
    assert(trials.every((t) => t.history && t.decision));
    await writeFile(output, text, { flag: "wx" });
    console.log(JSON.stringify({ ...selection, bytes: Buffer.byteLength(text) }));
    console.log(policyCSV(trials));
  } finally {
    clearTimeout(timer);
    await browser.close();
  }
}

main().catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
