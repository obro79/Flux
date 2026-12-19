import { loadOrders } from "./policy-orders.mjs";
import { decimalUnits } from "./impact.mjs";

const indexes = new WeakMap();
const stepsPerUnit = 20; // 0.05× increments up to 2×.
const windowMs = 30_000;
const cutoffs = Array.from({ length: 2 * stepsPerUnit + 1 }, (_, i) => (i * 100) / stepsPerUnit);

function cohort(asset, delay, period, start) {
  return {
    asset,
    delay,
    period,
    start,
    windows: new Map(),
    matched: 0,
    currentTotal: 0,
    currentLosses: 0,
    switches: cutoffs.map(() => ({
      saved: 0,
      avoided: 0,
      missed: 0,
      tied: 0,
      avoidedTotal: 0,
      missedTotal: 0,
      largestAvoided: null,
      largestMissed: null,
    })),
  };
}

// Return the first nonzero weight where the risk covers the edge.
// Decimal equality matters here. In binary floats 0.05 × 0.29 sits just
// below 0.0145. Compute the ceiling on the same integer grid as the quotes.
function firstSwitch(quote, riskUsd) {
  if (quote === 0) return 1;
  if (riskUsd === 0) return null;
  const {
    integers: [edge, risk],
  } = decimalUnits([quote, riskUsd]);
  return Number((edge * BigInt(stepsPerUnit) + risk - 1n) / risk);
}

// Keep report order as the final tiebreaker, even across different buckets.
function largest(best, candidate) {
  if (!best || !candidate) return best ?? candidate;
  const a = best.detail,
    b = candidate.detail;
  if (a.amount !== b.amount) return a.amount > b.amount ? best : candidate;
  if (a.asOf !== b.asOf) return a.asOf < b.asOf ? best : candidate;
  return best.scenario <= candidate.scenario ? best : candidate;
}

function record(group, row, scenario, order) {
  const { status, currentSavings, reason, quote, riskUsd } = row;
  if (status !== "complete") return;
  group.matched++;
  group.currentTotal += currentSavings;
  if (currentSavings < 0) group.currentLosses++;
  const key = group.start + Math.floor((row.asOf - group.start) / windowMs) * windowMs;
  if (!group.windows.has(key)) group.windows.set(key, { matched: 0, steps: cutoffs.map(() => 0) });
  const block = group.windows.get(key);
  block.matched++;
  if (reason !== "edge" && reason !== "risk") return;

  const index = firstSwitch(quote, riskUsd);
  if (index == null || index >= cutoffs.length) return;
  const bucket = group.switches[index];
  block.steps[index] -= currentSavings;
  bucket.saved -= currentSavings;
  if (currentSavings === 0) {
    bucket.tied++;
    return;
  }
  const { asset, side, usd, profile, delay, asOf, baseline, choice } = row;
  const amount = Math.abs(currentSavings);
  const detail = { asset, side, usd, profile, delay, order, asOf, amount, quote, riskUsd, baseline, choice };
  if (currentSavings < 0) {
    bucket.avoided++;
    bucket.avoidedTotal += amount;
    bucket.largestAvoided = largest(bucket.largestAvoided, { scenario, detail });
  } else {
    bucket.missed++;
    bucket.missedTotal += amount;
    bucket.largestMissed = largest(bucket.largestMissed, { scenario, detail });
  }
}

function select(groups, { asset = "", delay = 0, period = "all" } = {}) {
  return groups.filter(
    (g) =>
      (!asset || asset === g.asset) &&
      (!delay || delay === g.delay) &&
      (period === "all" || period === g.period),
  );
}

// Omit whole markets or fixed time windows. Accumulate the first-switch
// increments before taking the prefix sum for each group's 41 weights.
function omissions(groups, catalog, filters = {}) {
  const parts = new Map();
  for (const group of select(groups, filters)) {
    for (const [start, block] of group.windows) {
      const key = filters.asset ? start : group.asset;
      if (!parts.has(key)) parts.set(key, { key, matched: 0, deltas: cutoffs.map(() => 0) });
      const part = parts.get(key);
      part.matched += block.matched;
      for (let i = 1; i < cutoffs.length; i++) part.deltas[i] += block.steps[i];
    }
  }
  const keys = filters.asset ? [...parts.keys()].sort((a, b) => a - b) : catalog;
  for (const { deltas } of parts.values()) {
    for (let i = 1; i < cutoffs.length; i++) deltas[i] += deltas[i - 1];
  }
  return keys.filter((key) => parts.has(key)).map((key) => parts.get(key));
}

function series(groups, filters) {
  const selected = select(groups, filters);
  let matched = 0,
    currentTotal = 0,
    currentLosses = 0;
  for (const g of selected) {
    matched += g.matched;
    currentTotal += g.currentTotal;
    currentLosses += g.currentLosses;
  }
  let saved = 0,
    avoided = 0,
    missed = 0,
    tied = 0;
  let avoidedTotal = 0,
    missedTotal = 0,
    largestAvoided = null,
    largestMissed = null;
  return cutoffs.map((percent, i) => {
    for (const g of selected) {
      const bucket = g.switches[i];
      saved += bucket.saved;
      avoided += bucket.avoided;
      missed += bucket.missed;
      tied += bucket.tied;
      avoidedTotal += bucket.avoidedTotal;
      missedTotal += bucket.missedTotal;
      largestAvoided = largest(largestAvoided, bucket.largestAvoided);
      largestMissed = largest(largestMissed, bucket.largestMissed);
    }
    return {
      percent,
      matched,
      currentTotal,
      awareTotal: currentTotal + saved,
      currentLosses,
      awareLosses: currentLosses - avoided,
      overrides: avoided + missed + tied,
      avoided,
      missed,
      tied,
      avoidedTotal,
      missedTotal,
      largestAvoided: largestAvoided ? { ...largestAvoided.detail } : null,
      largestMissed: largestMissed ? { ...largestMissed.detail } : null,
    };
  });
}

async function buildIndex(report) {
  const groups = new Map();
  const starts = new Map((report.assets ?? []).map(({ asset, startedAt }) => [asset, Date.parse(startedAt)]));
  for (const [i, scenario] of report.scenarios.entries()) {
    if (i && i % 8 === 0) await new Promise((resolve) => setTimeout(resolve, 0));
    const { asset, delay } = scenario;
    const key = asset + "," + delay;
    const orders = await loadOrders(report, scenario);
    if (!Number.isFinite(starts.get(asset))) starts.set(asset, orders[0]?.asOf ?? 0);
    if (!groups.has(key)) {
      groups.set(
        key,
        ["early", "late"].map((period) => cohort(asset, delay, period, starts.get(asset))),
      );
    }
    const [early, late] = groups.get(key);
    // Split before excluding incomplete comparisons so both delays stay aligned.
    const midpoint = Math.floor(orders.length / 2);
    orders.forEach((row, j) => record(j < midpoint ? early : late, row, i, j + 1));
  }
  const cohorts = Array.from(groups.values()).flat();
  const catalog = [...starts.keys()];
  return {
    series: (filters) => series(cohorts, filters),
    omissions: (filters) => omissions(cohorts, catalog, filters),
  };
}

export async function loadSensitivity(report) {
  if (!indexes.has(report)) {
    indexes.set(
      report,
      buildIndex(report).catch((error) => {
        indexes.delete(report);
        throw error;
      }),
    );
  }
  return indexes.get(report);
}
