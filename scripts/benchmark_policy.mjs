// Offline decision CPU work only. No sockets, arrival waits, grading or rendering.
// Run from the repository root with node scripts/benchmark_policy.mjs --runs 200
import assert from "node:assert/strict";
import { cpus } from "node:os";
import { parseArgs } from "node:util";
import { planBatch } from "../web/policy-experiment.mjs";
import { quoteFrame } from "../web/router-experiment.mjs";
import { takerBps } from "../web/router-fees.mjs";
import { chooseRoute } from "../web/router-policy.mjs";
import { ids, perVenue } from "../web/router-settings.mjs";

const { values } = parseArgs({ options: { runs: { type: "string", default: "200" } } });
const runs = Number(values.runs);
assert(Number.isSafeInteger(runs) && runs > 0, "Expected --runs to be a positive integer");
const warmup = 25;
const asOf = Date.UTC(2026, 0, 1);
const cadence = 125;
const levels = 25;
const intervals = 25_000 / cadence;

// Different venue motions and widening depth create fee-sensitive splits.
// A wider spread on the zero-fee venue keeps both fee profiles competitive.
function book(id, step) {
  const index = ids.indexOf(id);
  const mid = 50_000 + 20 * Math.sin(step * (0.13 + index * 0.03));
  const spread = id === "bitfinex" ? 192 : 1 + index;
  const side = (sign) =>
    Object.freeze(
      Array.from({ length: levels }, (_, i) => {
        const price = mid + sign * (spread + 10 * i);
        const size = (4000 + ((i * 137 + index * 521 + step * 79) % 1000)) / 100000;
        return Object.freeze([Number(price.toFixed(2)), size]);
      }),
    );
  return { bids: side(-1), asks: side(1), received: asOf - step * cadence };
}

const history = Array.from({ length: intervals + 1 }, (_, i) => {
  const step = intervals - i;
  return { time: asOf - step * cadence, books: perVenue((id) => book(id, step)) };
});
const snapshot = perVenue((id) => ({ state: "open", seen: asOf, book: history.at(-1).books[id] }));
const settings = {
  asset: "BTC",
  side: "buy",
  quantity: 1,
  enabled: ids,
  fees: perVenue((id) => takerBps(id, 1e6)),
};
const delays = perVenue(() => 250);
const quote = () => quoteFrame(settings, snapshot, asOf);
const guided = () => chooseRoute(quote(), delays, history);
const batch = () => planBatch(settings.asset, snapshot, asOf, history);

// Fail if a fixture change accidentally benchmarks the single-venue or cold path.
const plans = batch();
assert.equal(plans.length, 16);
for (const { decision } of plans) assert(decision.samples >= 16 && decision.riskUsd > 0);
const decision = guided();
assert(decision.samples >= 16 && decision.riskUsd > 0);

const tasks = { quoteFrame: quote, quoteFrameAndChooseRoute: guided, planBatch16: batch };
const timings = Object.fromEntries(Object.keys(tasks).map((key) => [key, []]));
for (let i = -warmup; i < runs; i++) {
  for (const [name, run] of Object.entries(tasks)) {
    const start = performance.now();
    run();
    const elapsed = performance.now() - start;
    if (i >= 0) timings[name].push(elapsed);
  }
}

function percentiles(samples) {
  samples.sort((a, b) => a - b);
  const at = (p) => Number(samples[Math.ceil(p * samples.length) - 1].toFixed(4));
  return { p50: at(0.5), p95: at(0.95), p99: at(0.99) };
}

const report = {
  workload: "Synthetic BTC/USD decisions, no network or arrival waits",
  node: process.version,
  cpu: cpus()[0]?.model,
  runs,
  warmup,
  venues: ids.length,
  levelsPerSide: levels,
  historySamples: history.length,
  cadenceMs: cadence,
  singleDecision: {
    quantity: settings.quantity,
    delayMs: delays.coinbase,
    legs: Object.keys(quote().result.allocations).length,
    ...decision,
  },
  batchRiskDecisions: plans.length,
  milliseconds: Object.fromEntries(
    Object.entries(timings).map(([name, times]) => [name, percentiles(times)]),
  ),
};
console.log(JSON.stringify(report, null, 2));
