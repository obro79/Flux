// Opt in: node tests/browser/router-study.cjs https://flux-markets.vercel.app/ 120 ./new-run
// One public depth subscription per venue. No terminal, API requests or orders.
"use strict";
const assert = require("node:assert/strict");
const { appendFile, mkdir, rename, writeFile } = require("node:fs/promises");
const { join } = require("node:path");
const { chromium } = require("playwright-core");
const { headers } = require("../../web/vercel.json");

async function study({ seconds, warmup }) {
  const [
    { DepthPool },
    { observeArrival },
    { routeImpact },
    { evaluateExecution },
    { trialCSV, summarizeTrials },
    { referenceFees, takerBps },
  ] = await Promise.all([
    import("/depth-pool.mjs"),
    import("/router-timing.mjs"),
    import("/router.mjs"),
    import("/router-execution.mjs"),
    import("/router-trials.mjs"),
    import("/router-fees.mjs"),
  ]);
  const ids = ["coinbase", "kraken", "bitstamp", "bitfinex"];
  const map = (fn) => Object.fromEntries(ids.map((id) => [id, fn(id)]));
  const profiles = { zero: map(() => 0), reference: referenceFees, active: map((id) => takerBps(id, 1e6)) };
  if (!ids.every((id) => Number.isFinite(referenceFees[id]))) throw Error("Missing reference fees");
  const orders = [
    ["buy", 1],
    ["buy", 5],
    ["sell", 5],
    ["buy", 10],
    ["buy", 15],
  ];
  const pool = new DepthPool();
  const healthy = (snapshot) => ids.every((id) => snapshot[id]?.book);
  const wait = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
  const controller = new AbortController();
  const stats = { pairs: 0, interrupted: 0, unhealthy: 0, recoveryPolls: 0 };
  const groups = {},
    examples = {},
    rows = [];
  let timer, start, startedAt, nextSave;

  // Reprice the original allocations against each arrival independently of the router.
  function verify({ frame, arrivals, outcome }) {
    const { result, side, quantity, fees } = frame;
    const sign = side === "buy" ? 1 : -1;
    function check(actual, expected) {
      if (!Number.isFinite(actual) || !Number.isFinite(expected) || Math.abs(actual - expected) > 1e-7)
        throw Error(`Repricing mismatch: ${actual} vs ${expected}`);
    }
    function cost(id, amount) {
      let value = 0;
      for (const [price, available] of arrivals[id].book[sign === 1 ? "asks" : "bids"]) {
        const take = Math.min(amount, available);
        value += price * take;
        amount -= take;
      }
      check(amount, 0);
      return value * (1 + (sign * fees[id]) / 10000);
    }
    if (outcome.status === "invalid" || outcome.baseline !== result.baseline)
      throw Error("Invalid execution");
    if (outcome.status !== "complete") {
      if (outcome.savings != null || outcome.change != null) throw Error("Incomplete comparison");
      return;
    }
    const split = Object.entries(result.allocations).reduce((n, [id, amount]) => n + cost(id, amount), 0);
    const single = cost(result.baseline, quantity);
    check(outcome.route.net, split);
    check(outcome.single.net, single);
    check(outcome.savings, sign * (single - split));
    check(outcome.quotedSavings, result.savings);
    check(outcome.change, outcome.savings - result.savings);
  }

  function record({ snapshot, asOf, delays, arrivals, elapsedMs }, side, quantity, profile) {
    const fees = profiles[profile];
    const result = routeImpact(
      map((id) => snapshot[id].book),
      quantity,
      side,
      fees,
    );
    if (!result || Object.keys(result.singles).length !== ids.length) throw Error("Unusable decision book");
    const frame = { asset: "BTC", side, quantity, fees, asOf, snapshot, result };
    const outcome = evaluateExecution(frame, arrivals);
    const trial = { frame, delays, arrivals, outcome };
    verify(trial);
    const { status, savings, quotedSavings, retainedPct, change, baseline, grossSavings } = outcome;
    const delay = delays.coinbase;
    const legs = Object.keys(result.allocations).length;
    const key = [side, quantity, profile, delay].join("-");
    const group = (groups[key] ??= { side, quantity, profile, delay, split: 0, trials: [] });
    if (legs > 1) group.split++;
    group.trials.push({ outcome: { status, savings, quotedSavings, retainedPct, change } });
    const updates = ids.filter((id) => arrivals[id]?.book && arrivals[id].seen > asOf).length;
    rows.push(
      [
        stats.pairs,
        new Date(asOf).toISOString(),
        side,
        quantity,
        profile,
        delay,
        elapsedMs,
        status,
        baseline,
        legs,
        grossSavings,
        quotedSavings,
        savings,
        change,
        retainedPct,
        updates,
        outcome.slippage,
        outcome.baselineSlippage,
      ].join(","),
    );
    const sample = profile + "-" + status;
    if (!examples[sample] || examples[sample].legs < legs) {
      examples[sample] = {
        legs,
        csv: trialCSV([trial]),
        data: {
          pair: stats.pairs,
          profile,
          asOf,
          side,
          quantity,
          asset: "BTC",
          fees,
          delays,
          elapsedMs,
          snapshot,
          arrivals,
          allocations: result.allocations,
          baseline,
          status,
          savings,
          quotedSavings,
        },
      };
    }
  }

  async function save(final) {
    const scenarios = Object.values(groups).map(({ trials, ...config }) => {
      const summary = summarizeTrials(trials);
      if (
        summary.total !== stats.pairs ||
        summary.complete !== summary.wins + summary.losses + summary.ties ||
        summary.total !== summary.complete + summary.partial + summary.unavailable + summary.noBaseline
      )
        throw Error("Inconsistent summary counts");
      const complete = trials.filter(({ outcome }) => outcome.status === "complete");
      if (complete.length !== summary.complete) throw Error("Inconsistent complete count");
      for (const [key, mean] of [
        ["savings", summary.meanSavings],
        ["quotedSavings", summary.meanQuotedSavings],
      ]) {
        const total = complete.reduce((sum, { outcome }) => sum + outcome[key], 0);
        if (
          complete.length
            ? !Number.isFinite(mean) || Math.abs(total / complete.length - mean) > 1e-8
            : mean !== null
        )
          throw Error(`Incorrect complete-only mean: ${key}`);
      }
      return { ...config, ...summary };
    });
    const summary = {
      final,
      startedAt,
      recordedAt: new Date().toISOString(),
      seconds,
      elapsedMs: Math.round(performance.now() - start),
      profiles,
      ...stats,
      scenarios,
    };
    await window.checkpoint({ summary, examples, rows: rows.splice(0).join("\n") });
    nextSave = performance.now() + 60000;
  }

  try {
    pool.sync("BTC", ids);
    const readyBy = performance.now() + warmup * 1000;
    while (!healthy(pool.snapshot())) {
      if (performance.now() >= readyBy)
        throw Error("Warmup failed: " + JSON.stringify(map((id) => pool.snapshot()[id].state)));
      await wait(100);
    }
    startedAt = new Date().toISOString();
    start = performance.now();
    nextSave = start + 60000;
    const end = start + seconds * 1000;
    timer = setTimeout(() => controller.abort(), seconds * 1000);
    while (performance.now() + 1000 < end) {
      if (performance.now() >= nextSave) await save(false);
      if (!healthy(pool.snapshot())) {
        stats.recoveryPolls++;
        await wait(250);
        continue;
      }
      // Both observers register synchronously, before the next WebSocket event.
      const pair = await Promise.allSettled(
        [250, 1000].map((ms) =>
          observeArrival(
            pool,
            map(() => ms),
            { signal: controller.signal },
          ),
        ),
      );
      if (controller.signal.aborted) break;
      const failed = pair.filter((item) => item.status === "rejected");
      if (failed.length) {
        for (const { reason } of failed) if (!/interrupted/i.test(reason.message)) throw reason;
        stats.interrupted++;
        await wait(100);
        continue;
      }
      const samples = pair.map((item) => item.value);
      if (
        !samples.every(({ snapshot }) => healthy(snapshot)) ||
        !ids.every((id) => samples[0].snapshot[id].book === samples[1].snapshot[id].book)
      ) {
        stats.unhealthy++;
        continue;
      }
      stats.pairs++;
      for (const sample of samples)
        for (const [side, quantity] of orders)
          for (const profile of Object.keys(profiles)) record(sample, side, quantity, profile);
    }
    await save(true);
    if (!stats.pairs) throw Error("No healthy paired observations");
  } finally {
    clearTimeout(timer);
    controller.abort();
    pool.stop();
  }
}

async function main() {
  const [site, duration, dir] = process.argv.slice(2);
  const seconds = Number(duration),
    warmup = Number(process.env.FLUX_STUDY_WARMUP_SECONDS ?? 30);
  assert.ok(
    site && dir && Number.isInteger(seconds) && seconds >= 2 && seconds <= 7200,
    "Usage: node tests/browser/router-study.cjs <site_url> <seconds:2-7200> <new_output_dir>",
  );
  assert.ok(Number.isInteger(warmup) && warmup >= 1 && warmup <= 60, "Warmup must be 1–60 seconds");
  const url = new URL(site);
  const local = url.protocol === "http:" && ["localhost", "127.0.0.1", "[::1]"].includes(url.hostname);
  assert.ok(
    url.href === url.origin + "/" && (local || url.origin === "https://flux-markets.vercel.app"),
    "Provide the production Flux origin or a loopback HTTP origin",
  );
  await mkdir(dir, { recursive: true });
  const csv = join(dir, "observations.csv");
  await writeFile(
    csv,
    "pair,decision_at_utc,side,requested_base,profile,delay_ms,elapsed_ms,status," +
      "baseline_exchange,legs,gross_savings_usd,quoted_savings_usd,savings_usd,change_usd,retained_pct,updated_feeds,route_slip_usd,single_slip_usd\n",
    { flag: "wx" },
  );
  async function replace(name, data) {
    const path = join(dir, name);
    await writeFile(path + ".tmp", typeof data === "string" ? data : JSON.stringify(data, null, 2) + "\n");
    await rename(path + ".tmp", path);
  }
  const browser = await chromium.launch({ channel: "chrome", headless: true });
  const watchdog = setTimeout(() => browser.close(), (seconds + warmup + 45) * 1000);
  try {
    const page = await browser.newPage({ serviceWorkers: "block" });
    await page.exposeFunction("checkpoint", async ({ summary, examples, rows }) => {
      if (rows) await appendFile(csv, rows + "\n");
      for (const [status, { csv, data }] of Object.entries(examples)) {
        assert.match(status, /^(zero|active|reference)-(complete|partial|no-baseline|unavailable)$/);
        await replace(`example-${status}.csv`, csv);
        await replace(`example-${status}.json`, data);
      }
      await replace("summary.json", { origin: url.origin, ...summary });
      console.log(
        summary.recordedAt,
        summary.pairs,
        "pairs,",
        summary.interrupted,
        "interrupted",
        summary.final ? "finished" : "checkpoint",
      );
    });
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
    await page.evaluate(study, { seconds, warmup });
  } finally {
    clearTimeout(watchdog);
    await browser.close();
  }
}

main().catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
