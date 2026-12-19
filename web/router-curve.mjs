import { ratio } from "./impact.mjs";
import { rankedDepth, routeImpact } from "./router.mjs";

const compare = (a, b) => (a < b ? -1 : a > b ? 1 : 0);
const minimum = (a, b) => (a < b ? a : b);

// Costs are signed so that a lower cost is better for either side.
function ladder(rows) {
  let end = 0n;
  let cost = 0n;
  const segments = rows.map(({ size, rate }) => {
    const intercept = cost - end * rate;
    end += size;
    cost += size * rate;
    return { end, rate, intercept };
  });
  let index = 0;
  return {
    capacity: end,
    at(x) {
      while (segments[index]?.end <= x) index++;
      return segments[index];
    },
  };
}

// Over one interval every venue's savings relative to the route is linear.
// The cheapest single is the lower envelope, which can switch mid-interval.
function crossings(lines, width) {
  const hits = [];
  for (const a of lines) {
    for (const b of lines) {
      if (a.start >= b.start || a.end <= b.end) continue;
      const n = b.start - a.start;
      const d = n + a.end - b.end;
      const value = a.start * (d - n) + a.end * n;
      if (lines.some((line) => line.start * (d - n) + line.end * n < value)) continue;
      hits.push({ offset: width * n, value, d });
    }
  }
  return hits.sort((a, b) => compare(a.offset * b.d, b.offset * a.d));
}

export function savingsCurve(books, side, fees = {}) {
  // Force the eight-decimal input step into the shared integer scale.
  const prepared = rankedDepth(books, 1e-8, side, fees);
  if (!prepared || Object.keys(prepared.byVenue).length < 2) return null;
  const { candidates, byVenue, scale, usd, amount, dollars } = prepared;
  const singles = Object.values(byVenue).map(ladder);
  const route = ladder(candidates);

  const step = 10n ** BigInt(-8 - scale);
  const capacity = singles.reduce((largest, { capacity }) => (capacity > largest ? capacity : largest), 0n);
  const steps = minimum(capacity / step, 1_000_000_000n * 100_000_000n);
  if (!steps) return null;
  // Near 1e9, adjacent input steps can round to the same JS number.
  let input = steps;
  let max = Number(`${input}e-8`);
  const inputSteps = (size) => {
    if (size < 1) return BigInt(Math.round(size * 1e8));
    const [whole, fraction = ""] = String(size).split(".");
    return BigInt(whole + fraction.padEnd(8, "0"));
  };
  while (inputSteps(max) > steps) max = Number(`${--input}e-8`);
  const limit = inputSteps(max) * step;
  const points = [];
  function add(quantity, savings) {
    const last = points.at(-1);
    if (last?.quantity !== quantity || last.savings !== savings) points.push({ quantity, savings });
  }

  let x = 0n;
  while (x < limit) {
    const routed = route.at(x);
    const active = singles.map((single) => single.at(x)).filter(Boolean);
    const end = active.reduce((stop, row) => minimum(stop, row.end), minimum(limit, routed.end));
    const lines = active.map((row) => {
      const gap = (q) => row.intercept - routed.intercept + (row.rate - routed.rate) * q;
      return { start: gap(x), end: gap(end) };
    });
    // At exhaustion the old and new best single can have different costs at x.
    add(amount(x), dollars(lines.map((line) => line.start).reduce(minimum)));
    for (const { offset, value, d } of crossings(lines, end - x))
      add(ratio(x * d + offset, d, scale), ratio(value, d, usd));
    add(amount(end), dollars(lines.map((line) => line.end).reduce(minimum)));
    x = end;
  }
  if (!points.every((point) => Number.isFinite(point.savings))) return null;
  const curve = { max, points };
  // A large venue's last size can round UP to an input it cannot fill.
  // Keep the visual jump but price the ambiguous coordinate exactly once.
  for (const { capacity } of singles) {
    if (capacity >= limit) continue;
    const size = amount(capacity);
    if (size !== Number(size.toFixed(8)) || inputSteps(size) * step <= capacity) continue;
    curve.boundaryPrice ??= new Map();
    curve.boundaryPrice.set(size, routeImpact(books, size, side, fees)?.savings ?? null);
  }
  return curve;
}
