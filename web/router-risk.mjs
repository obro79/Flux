import { decimalUnits } from "./impact.mjs";
import { validBps } from "./router.mjs";

const LOOKBACK_MS = 25_000;
const SAMPLE_MS = 125;
const unavailable = { samples: 0, attempts: 0, riskUsd: null, p20: null, median: null };
const unchanged = { samples: 0, attempts: 0, riskUsd: 0, p20: 0, median: 0 };

function quantile(sorted, p) {
  const index = (sorted.length - 1) * p;
  const fraction = index - Math.floor(index);
  return sorted[Math.floor(index)] * (1 - fraction) + sorted[Math.ceil(index)] * fraction;
}

// On the baseline venue both hypothetical orders consume the same first
// allocated units. Only the remaining depth contributes to their difference.
// Subtract a fixed price from every level to avoid differencing large totals.
function marginalCost(rows, skip, target, anchor) {
  if (!rows?.length) return NaN;
  let filled = 0;
  let value = 0;
  for (const [price, size] of rows) {
    const end = Math.min(target, filled + size);
    if (end > skip) value += (price - anchor) * (end - Math.max(skip, filled));
    if (end >= target) return value;
    filled = end;
  }
  // Allow only the rounding error accumulated while adding visible sizes.
  return target - filled <= target * Number.EPSILON * rows.length ? value : NaN;
}

// Each pass prices a venue once per sample, then walks the sorted timestamps
// with a forward cursor. Missing depth invalidates the window, never the plan.
function visitWindows(samples, attempts, delay, visit) {
  let j = 0;
  for (let i = 0; i < attempts; i++) {
    const start = samples[i].time;
    const cutoff = start + delay;
    j = Math.max(j, delay ? i + 1 : i);
    while (
      j + 1 < samples.length &&
      Math.abs(samples[j + 1].time - cutoff) < Math.abs(samples[j].time - cutoff)
    )
      j++;
    if (j >= samples.length || Math.abs(samples[j].time - cutoff) > SAMPLE_MS) {
      visit(i, -1, 0);
      continue;
    }
    // A shorter delay than the sample cadence has no direct observation.
    // Approximate its movement by square-root-of-time scaling.
    const elapsed = samples[j].time - start;
    const scale = delay > 0 && delay < SAMPLE_MS && elapsed > delay ? Math.sqrt(delay / elapsed) : 1;
    visit(i, j, scale);
  }
}

// Only reprice close calls. Use the decimal inputs as in the quote sweep,
// including the observed short-delay scales. Rounding the final risk or
// widening the policy comparison would discard genuine sub-cent edges.
function decimalChanges(samples, attempts, legs) {
  const values = new Set([0, 1]);
  for (const { depth, skip, target, delay } of legs) {
    values.add(skip).add(target);
    for (const rows of depth) {
      for (const [price, size] of rows ?? []) values.add(price).add(size);
    }
    visitWindows(samples, attempts, delay, (_, __, scale) => values.add(scale));
  }
  const inputs = [...values];
  const { integers, power } = decimalUnits(inputs);
  const units = new Map(inputs.map((value, i) => [value, integers[i]]));

  const changes = Array(attempts).fill(0n);
  for (const { depth, skip, target, delay, multiplier } of legs) {
    const ppm = BigInt(Math.round(multiplier * 1_000_000));
    const start = units.get(skip);
    const end = units.get(target);
    const costs = depth.map((rows) => {
      let filled = 0n;
      let cost = 0n;
      for (const [price, size] of rows ?? []) {
        const left = filled > start ? filled : start;
        filled += units.get(size);
        const right = filled < end ? filled : end;
        if (right > left) cost += units.get(price) * (right - left);
        if (filled >= end) return cost;
      }
      return null;
    });
    visitWindows(samples, attempts, delay, (i, j, scale) => {
      if (changes[i] == null || costs[i] == null || costs[j] == null) changes[i] = null;
      else changes[i] += ppm * units.get(scale) * (costs[j] - costs[i]);
    });
  }
  const sorted = changes.filter((v) => v != null).sort((a, b) => (a < b ? -1 : a > b ? 1 : 0));
  // Price, size and time scale each carry one power. Fees carry six
  // decimals. Interpolate in tenths before converting dollars to Number.
  function percentile(tenths) {
    const index = (sorted.length - 1) * tenths;
    const weight = BigInt(index % 10);
    const total = (10n - weight) * sorted[Math.floor(index / 10)] + weight * sorted[Math.ceil(index / 10)];
    return Number(`${total}e${3 * power - 7}`);
  }
  return { count: sorted.length, percentile };
}

export function splitRisk(frame, delays, history) {
  const { result, asOf, quantity, side, fees } = frame ?? {};
  const { baseline, allocations } = result ?? {};
  if (!baseline || !allocations || !result.route?.complete) return { ...unavailable };
  const venues = [...new Set([...Object.keys(allocations), baseline])];
  if (venues.length === 1) return { ...unchanged };
  for (const id of venues) {
    const delay = delays?.[id];
    if (!Number.isInteger(delay) || delay < 0 || delay > 5000 || !validBps(fees?.[id] ?? 0))
      return { ...unavailable };
  }
  const duration = Math.max(...venues.map((id) => delays[id]));
  if (!duration) return { ...unchanged };
  if (!Array.isArray(history)) return { ...unavailable };
  const samples = history.filter(({ time }) => time >= asOf - LOOKBACK_MS && time <= asOf);
  // A partial horizon at the end of the history must not become a zero move.
  const attempts = samples.filter(({ time }) => time + duration <= asOf).length;
  if (!attempts) return { ...unavailable };
  const changes = new Float64Array(attempts);
  const sign = side === "buy" ? 1 : -1;
  const legs = venues.map((id) => {
    const allocated = allocations[id] ?? 0;
    const single = id === baseline;
    const direction = single ? sign : -sign;
    const bps = fees?.[id] ?? 0;
    const multiplier = direction * (1 + (sign * bps) / 10_000);
    const depth = samples.map((s) => s.books[id]?.[side === "buy" ? "asks" : "bids"]);
    return {
      depth,
      skip: single ? allocated : 0,
      target: single ? quantity : allocated,
      delay: delays[id],
      multiplier,
    };
  });
  let notionalBound = 0;
  for (const { depth, skip, target, delay, multiplier } of legs) {
    const anchor = depth.find(Boolean)?.[0]?.[0];
    let maxPrice = 0;
    const costs = depth.map((rows) => {
      if (rows?.length) maxPrice = Math.max(maxPrice, rows[0][0], rows[rows.length - 1][0]);
      return marginalCost(rows, skip, target, anchor);
    });
    notionalBound += maxPrice * target;
    visitWindows(samples, attempts, delay, (i, j, scale) => {
      if (j < 0) changes[i] = NaN;
      else changes[i] += multiplier * scale * (costs[j] - costs[i]);
    });
  }
  const sorted = changes.filter(Number.isFinite).sort();
  let count = sorted.length;
  if (count < 16 || count < attempts * 0.6) return { ...unavailable, attempts, samples: count };
  let p20 = quantile(sorted, 0.2);
  let median = quantile(sorted, 0.5);
  // Allow for accumulated error across the 25 depth levels. This gate
  // selects the arithmetic only. The policy still switches on equality.
  if (Math.abs(result.savings + p20) <= 128 * Number.EPSILON * notionalBound) {
    const exact = decimalChanges(samples, attempts, legs);
    count = exact.count;
    if (count < 16 || count < attempts * 0.6) return { ...unavailable, attempts, samples: count };
    p20 = exact.percentile(2);
    median = exact.percentile(5);
  }
  return { samples: count, attempts, riskUsd: Math.max(0, -p20), p20, median };
}
