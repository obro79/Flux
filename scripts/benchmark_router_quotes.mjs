// Offline Router quote and curve benchmark. Run with node scripts/benchmark_router_quotes.mjs --runs 5
import assert from "node:assert/strict";
import { cpus } from "node:os";
import { pathToFileURL } from "node:url";
import { parseArgs } from "node:util";
import { symbols } from "../web/catalog.mjs";
import { referenceFees, takerBps } from "../web/router-fees.mjs";
import { priceBooks } from "../web/router-quote.mjs";
import { ids, perVenue } from "../web/router-settings.mjs";

const activeFees = perVenue((id) => takerBps(id, 1e6));
const levels = 25;
const mixed = [
  "start",
  "receipt",
  "resize",
  "update",
  "receipt",
  "side",
  "fees",
  "exclude",
  "include",
  "receipt",
];
const scenarios = ["receipt", "resize", "update", "mixed", "opposite"];

// Synthetic price scales, not exchange observations. Vary the asset units
// while keeping available dollar depth comparable across the catalog.
function frames(scenario) {
  return symbols.flatMap((asset, index) => {
    const unit = 10 ** (index % 6);
    const revisions = perVenue(() => 0);
    let quantity = unit,
      side = "buy",
      fees = activeFees,
      excluded = false;
    return mixed.map((event, step) => {
      const action = scenario === "mixed" ? event : step ? scenario : "start";
      if (action === "resize") quantity = (unit * (4 + step)) / 10;
      if (action === "update" || action === "opposite") revisions[ids[(step - 1) % ids.length]]++;
      if (action === "side") side = "sell";
      if (action === "fees") fees = referenceFees;
      if (action === "exclude") excluded = true;
      if (action === "include") excluded = false;
      const asOf = Date.UTC(2026, 0, 1) + (index * mixed.length + step) * 125;
      const snapshot = perVenue((id) => {
        if (excluded && id === ids[0]) return { state: "excluded", seen: null, book: null };
        const venue = ids.indexOf(id);
        // The opposite-side workload moves bids down and leaves asks intact.
        const shift = (sign) => (scenario === "opposite" ? (sign < 0 ? -revisions[id] : 0) : revisions[id]);
        const ladder = (sign) =>
          Array.from({ length: levels }, (_, i) => [
            (50000 + shift(sign) + sign * (1 + venue + 10 * i)) / unit,
            ((60 + ((i * 7 + venue) % 25)) * unit) / 1000,
          ]);
        // New arrays on each receipt exercise price/size comparisons.
        return { state: "open", seen: asOf, book: { bids: ladder(-1), asks: ladder(1), received: asOf } };
      });
      return { asset, asOf, quantity, side, fees, snapshot };
    });
  });
}

function verify(input) {
  let previous;
  const counts = { checked: 0, reused_result: 0, reused_curve: 0 };
  for (const frame of input) {
    const fresh = priceBooks(frame);
    const next = priceBooks(frame, previous?.quoted, previous?.curve);
    assert.ok(fresh.curve && fresh.quoted.result?.savings != null);
    assert.deepEqual(next, fresh);
    if (next.quoted.result === previous?.quoted.result) counts.reused_result++;
    if (next.curve === previous?.curve) counts.reused_curve++;
    counts.checked++;
    previous = next;
  }
  return counts;
}

function measure(input, cached) {
  let previous;
  const start = performance.now();
  for (const frame of input) {
    previous = cached ? priceBooks(frame, previous?.quoted, previous?.curve) : priceBooks(frame);
  }
  return ((performance.now() - start) * 1000) / input.length;
}

function median(values) {
  const sorted = [...values].sort((a, b) => a - b);
  return (sorted[Math.floor((values.length - 1) / 2)] + sorted[Math.floor(values.length / 2)]) / 2;
}

export function benchmark({ runs = 5 } = {}) {
  if (!Number.isSafeInteger(runs) || runs < 1) throw new Error("runs must be a positive integer");
  const results = {};
  for (const scenario of scenarios) {
    const input = frames(scenario);
    const verified = verify(input);
    const fresh = [],
      cached = [];
    for (let i = -1; i < runs; i++) {
      for (const reuse of i % 2 ? [true, false] : [false, true]) {
        const elapsed = measure(input, reuse);
        if (i >= 0) (reuse ? cached : fresh).push(elapsed);
      }
    }
    results[scenario] = {
      verified,
      mean_us_per_frame_by_run: { fresh, cached },
      median_us_per_frame: { fresh: median(fresh), cached: median(cached) },
      fresh_over_cached: median(fresh) / median(cached),
    };
  }
  return {
    runtime: { node: process.version, cpu: cpus()[0]?.model, arch: process.arch, platform: process.platform },
    runs,
    assets: symbols,
    venues: ids,
    levels_per_side: levels,
    frames_per_asset: mixed.length,
    mixed,
    scope:
      "Synthetic priceBooks loop only. One cold start per asset. One warmup pass per path, alternating order. Excludes fixture generation, validation, network, policy and rendering.",
    results,
  };
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  const { values } = parseArgs({ options: { runs: { type: "string", default: "5" } } });
  console.log(JSON.stringify(benchmark({ runs: Number(values.runs) }), null, 2));
}
