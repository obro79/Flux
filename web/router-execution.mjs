import { venues } from "./catalog.mjs";
import { prepareSweep, ratio, validBook } from "./impact.mjs";
import { rankedDepth, routeImpact } from "./router.mjs";

function booksAt(snapshot) {
  const books = {};
  for (const id of Object.keys(venues)) {
    const book = snapshot?.[id]?.book;
    if (validBook(book)) books[id] = book;
  }
  return books;
}

function empty() {
  return {
    status: "invalid",
    grossSavings: null,
    quotedSavings: null,
    savings: null,
    savingsBps: null,
    change: null,
    retainedPct: null,
    slippage: null,
    baselineSlippage: null,
    baseline: null,
    route: null,
    single: null,
    legs: {},
  };
}

// Cap the available size of the final row without changing its displayed depth.
function capped(rows, target) {
  const depth = [];
  let left = target;
  for (const row of rows) {
    if (left === 0n) break;
    const size = row.size < left ? row.size : left;
    depth.push({ ...row, size });
    left -= size;
  }
  return { depth, left };
}

function signedRatio(delta, total, exponent) {
  return delta < 0n ? -ratio(-delta, total, exponent) : ratio(delta, total, exponent);
}

export function evaluateExecution(frame, arrivals) {
  if (!frame?.result?.allocations || !frame.snapshot) return empty();
  const { quantity, side, fees = {}, result } = frame;
  const buy = side === "buy";
  const decision = booksAt(frame.snapshot);
  const quote = rankedDepth(decision, quantity, side, fees);
  if (!quote) return empty();
  const arrival = rankedDepth(booksAt(arrivals), quantity, side, fees);
  const { baseline, allocations } = result;
  if (baseline !== null && !Object.hasOwn(quote.byVenue, baseline)) return empty();

  // Use a common decimal scale for quote and arrival. Subtract integer
  // notionals before rounding to preserve differences smaller than a USD tick.
  const { candidates, sweep, requested, amount, dollars } = prepareSweep(
    [...quote.candidates, ...(arrival?.candidates ?? [])],
    quantity,
    buy,
  );
  const before = candidates.slice(0, quote.candidates.length);
  const after = candidates.slice(quote.candidates.length);

  // Recover the exact planned lots, including fractional final fills. Only
  // the quote-time ranks determine the split. Arrival ranks never move lots.
  const planned = {};
  for (const row of capped(before, requested).depth)
    planned[row.venue] = (planned[row.venue] ?? 0n) + row.size;
  if (Object.keys(planned).length !== Object.keys(allocations).length) return empty();
  for (const [id, size] of Object.entries(planned)) if (amount(size) !== allocations[id]) return empty();

  const quoted = sweep(before);
  const reference = baseline && sweep(before.filter((row) => row.venue === baseline));
  if (!quoted || (baseline && !reference?.summary.complete)) return empty();
  const direction = buy ? 1n : -1n;
  const quotedDelta =
    reference && Object.keys(quote.byVenue).length >= 2 ? direction * (reference.net - quoted.net) : null;
  if (result.savings !== (quotedDelta === null ? null : dollars(quotedDelta))) return empty();
  const out = empty();
  out.grossSavings = routeImpact(decision, quantity, side)?.savings ?? null;
  out.quotedSavings = result.savings;
  out.baseline = baseline;
  const fills = [];
  let missing = false;
  for (const [id, size] of Object.entries(planned)) {
    const { depth, left } = capped(
      after.filter((row) => row.venue === id),
      size,
    );
    if (!depth.length) {
      missing = true;
      out.legs[id] = null;
      continue;
    }
    const leg = sweep(depth);
    if (!leg) return empty();
    out.legs[id] = { ...leg.summary, remaining: amount(left), complete: left === 0n };
    fills.push(...depth);
  }
  const route = fills.length ? sweep(fills) : null;
  if (fills.length && !route) return empty();
  if (route) {
    const { filled, remaining, net, fee, netVwap, complete } = route.summary;
    out.route = { filled, remaining, net, fee, netVwap, complete };
    if (complete && quoted.summary.complete) out.slippage = dollars(direction * (route.net - quoted.net));
  } else {
    out.route = { filled: 0, remaining: quantity, net: 0, fee: 0, netVwap: null, complete: false };
  }

  // A single-venue alternative uses the same original venue for the entire
  // quantity. It does not share liquidity with the hypothetical split.
  const source = after.filter((row) => row.venue === baseline);
  const single = source.length ? sweep(source) : null;
  if (source.length && !single) return empty();
  out.single = single?.summary ?? null;
  if (out.single?.complete) out.baselineSlippage = dollars(direction * (single.net - reference.net));

  if (missing || (baseline && !single)) out.status = "unavailable";
  else if (!out.route.complete || (single && !out.single.complete)) out.status = "partial";
  else if (!baseline || result.savings === null) out.status = "no-baseline";
  else {
    out.status = "complete";
    const delta = direction * (single.net - route.net);
    out.savings = dollars(delta);
    out.savingsBps = signedRatio(delta, single.net, 4);
    out.change = dollars(delta - quotedDelta);
    if (quotedDelta > 0n) out.retainedPct = signedRatio(delta, quotedDelta, 2);
    if (![out.savingsBps, out.change, out.retainedPct ?? 0].every(Number.isFinite)) return empty();
  }
  return out;
}
