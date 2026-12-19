// Opt in: node tests/browser/policy-study.cjs http://127.0.0.1:4184/ 120 ./new-run [BTC,ETH]
// One page per active asset. No terminal, server API calls, or orders.
"use strict";
const assert = require("node:assert/strict");
const { appendFile, mkdir, rename, writeFile } = require("node:fs/promises");
const { join } = require("node:path");
const { setTimeout: wait } = require("node:timers/promises");
const { chromium } = require("playwright-core");
const { headers } = require("../../web/vercel.json");

async function collect({ asset, seconds, warmup }) {
  const [{ DepthPool }, { BookHistory }, { observeHorizons }, { planBatch, gradeBatch }, { venues }] =
    await Promise.all([
      import("/depth-pool.mjs"),
      import("/router-motion.mjs"),
      import("/router-timing.mjs"),
      import("/policy-experiment.mjs"),
      import("/catalog.mjs"),
    ]);
  const ids = Object.keys(venues);
  const pool = new DepthPool();
  const history = new BookHistory(pool);
  const controller = new AbortController();
  const stats = {
    warmingAt: new Date().toISOString(),
    decisions: 0,
    observations: 0,
    planMs: [],
    skips: 0,
    interrupted: 0,
    missingByVenue: Object.fromEntries(ids.map((id) => [id, 0])),
    final: false,
  };
  let timer;
  try {
    pool.sync(asset, ids);
    history.start(asset);
    await window.persist(stats, []);
    await new Promise((resolve) => setTimeout(resolve, warmup * 1000));
    stats.startedAt = new Date().toISOString();
    const start = performance.now();
    const end = start + seconds * 1000;
    timer = setTimeout(() => controller.abort(), seconds * 1000);
    let nextSave = start;
    const rows = [];
    async function save(final) {
      stats.final = final;
      stats.recordedAt = new Date().toISOString();
      stats.elapsedMs = Math.round(performance.now() - start);
      await window.persist(stats, rows.splice(0));
      nextSave = performance.now() + 15000;
    }
    while (performance.now() + 1000 < end) {
      if (performance.now() >= nextSave) await save(false);
      let plans, samples, planMs;
      try {
        ({ samples } = await observeHorizons(pool, [250, 1000], {
          signal: controller.signal,
          onDecision(snapshot, asOf) {
            const missing = ids.filter((id) => !snapshot[id]?.book);
            if (missing.length) {
              for (const id of missing) stats.missingByVenue[id]++;
              return;
            }
            // Browser wall time for the history read and all 16 plans.
            // Exclude arrival waits, grading, exports and skipped snapshots.
            const began = performance.now();
            plans = planBatch(asset, snapshot, asOf, history.snapshot(asOf, asset));
            planMs = Number((performance.now() - began).toFixed(3));
            if (!Array.isArray(plans)) throw Error("Invalid plan batch");
          },
        }));
      } catch (error) {
        if (controller.signal.aborted && error.name === "AbortError") break;
        if (!error.message.startsWith("Observation interrupted")) throw error;
        stats.interrupted++;
        await new Promise((resolve) => setTimeout(resolve, 250));
        continue;
      }
      if (!plans) {
        stats.skips++;
        continue;
      }
      // A missing arrival belongs in the results. Only the decision requires four healthy books.
      const batch = gradeBatch(plans, samples);
      if (!Array.isArray(batch) || batch.length !== 16)
        throw Error("Expected 16 graded scenarios per decision");
      rows.push(...batch);
      stats.decisions++;
      stats.planMs.push(planMs);
      stats.observations += batch.length;
    }
    await save(true);
  } finally {
    clearTimeout(timer);
    controller.abort();
    history.stop();
    pool.stop();
  }
}

async function runAsset(browser, url, asset, seconds, warmup, persist) {
  const page = await browser.newPage({ serviceWorkers: "block" });
  const watchdog = setTimeout(() => page.close().catch(() => {}), (seconds + warmup + 45) * 1000);
  try {
    await page.exposeFunction("persist", (stats, rows) => persist(asset, stats, rows));
    const csp = headers[0].headers.find((h) => h.key === "Content-Security-Policy");
    await page.route("**/*", (route) => {
      const request = route.request();
      if (request.url() === url.href && request.isNavigationRequest())
        return route.fulfill({
          contentType: "text/html",
          headers: { [csp.key]: csp.value },
          body: `<!doctype html><meta http-equiv="Content-Security-Policy" content="script-src 'self'">`,
        });
      const target = new URL(request.url());
      return target.origin === url.origin && /^\/[\w-]+\.mjs$/.test(target.pathname)
        ? route.continue()
        : route.abort();
    });
    await page.goto(url.href);
    await page.evaluate(collect, { asset, seconds, warmup });
  } finally {
    clearTimeout(watchdog);
    await page.close();
  }
}

async function main() {
  const [site, duration, dir, selection] = process.argv.slice(2);
  const seconds = Number(duration);
  assert.ok(
    site && dir && Number.isInteger(seconds) && seconds >= 2 && seconds <= 7200,
    "Usage: node tests/browser/policy-study.cjs <site_url> <seconds:2-7200> <new_dir> [BTC,ETH,...]",
  );
  const url = new URL(site);
  const local = url.protocol === "http:" && ["localhost", "127.0.0.1", "[::1]"].includes(url.hostname);
  assert.ok(
    url.href === url.origin + "/" && (local || url.origin === "https://flux-markets.vercel.app"),
    "Provide the production Flux origin or a loopback HTTP origin",
  );
  const { symbols } = await import("../../web/catalog.mjs");
  const assets =
    selection === undefined
      ? symbols
      : selection
          .toUpperCase()
          .split(",")
          .map((s) => s.trim());
  assert.ok(
    new Set(assets).size === assets.length && assets.every((s) => symbols.includes(s)),
    "Invalid asset list",
  );
  const warmup = 25;
  const summary = {
    origin: url.origin,
    startedAt: new Date().toISOString(),
    seconds,
    warmup,
    assets: Object.fromEntries(assets.map((asset) => [asset, null])),
    final: false,
  };
  await mkdir(dir, { recursive: true });
  const output = join(dir, "observations.ndjson");
  const report = join(dir, "summary.json");
  await writeFile(output, "", { flag: "wx" });
  await writeFile(report, JSON.stringify(summary, null, 2) + "\n", { flag: "wx" });

  // Serialize checkpoints so three pages cannot interleave NDJSON writes or replace a newer report.
  let writes = Promise.resolve();
  function persist(asset, stats, rows) {
    writes = writes.then(async () => {
      if (rows.length) await appendFile(output, rows.map((row) => JSON.stringify(row)).join("\n") + "\n");
      summary.assets[asset] = stats;
      summary.recordedAt = new Date().toISOString();
      summary.elapsedMs = Date.parse(summary.recordedAt) - Date.parse(summary.startedAt);
      summary.final = Object.values(summary.assets).every((s) => s?.final);
      await writeFile(report + ".tmp", JSON.stringify(summary, null, 2) + "\n");
      await rename(report + ".tmp", report);
      console.log(
        summary.recordedAt,
        asset,
        stats.final ? "finished" : stats.startedAt ? "sampling" : "warming",
        stats.decisions,
        "decisions,",
        stats.skips,
        "skips,",
        stats.interrupted,
        "interrupted",
      );
    });
    return writes;
  }

  const browser = await chromium.launch({ channel: "chrome", headless: true });
  try {
    const queue = [...assets];
    let nextStart = Date.now();
    async function worker() {
      while (queue.length) {
        const asset = queue.shift();
        const launchAt = Math.max(nextStart, Date.now());
        nextStart = launchAt + 2500;
        await wait(launchAt - Date.now());
        await runAsset(browser, url, asset, seconds, warmup, persist);
      }
    }
    await Promise.all(Array.from({ length: Math.min(assets.length, 3) }, worker));
    await writes;
    assert.ok(summary.final, "Missing asset checkpoint");
    const empty = assets.filter((asset) => !summary.assets[asset].decisions);
    if (empty.length) console.warn("No healthy paired decisions for", empty.join(", "));
  } finally {
    await browser.close();
  }
}

main().catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
