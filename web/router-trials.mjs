import { validBps } from "./router.mjs";
import { validBook } from "./impact.mjs";
import { symbols, venues } from "./catalog.mjs";

const exchanges = Object.keys(venues);
const statuses = ["complete", "partial", "unavailable", "no-baseline", "invalid"];
const states = ["open", "stale", "connecting", "offline", "unavailable", "retrying", "excluded"];

function number(value, minimum = -Infinity) {
  if (!Number.isFinite(value) || value < minimum) throw new Error("Invalid trial number");
  return value;
}

function checkOutcome(outcome) {
  if (!statuses.includes(outcome.status)) throw new Error("Invalid trial status");
  if (outcome.status === "complete") {
    number(outcome.savings);
    number(outcome.quotedSavings);
    number(outcome.change);
    if (outcome.retainedPct != null) number(outcome.retainedPct);
  }
}

// Linearly interpolate between adjacent observations at (n - 1) * p.
function quantile(sorted, p) {
  if (!sorted.length) return null;
  const position = (sorted.length - 1) * p;
  const lo = Math.floor(position);
  const fraction = position - lo;
  return sorted[lo] * (1 - fraction) + sorted[Math.ceil(position)] * fraction;
}

const ascending = (a, b) => a - b;
const mean = (values) => (values.length ? values.reduce((sum, n) => sum + n, 0) / values.length : null);

export function summarizeTrials(trials) {
  const savings = [],
    quoted = [],
    changes = [],
    retained = [];
  let partial = 0,
    unavailable = 0,
    noBaseline = 0,
    wins = 0,
    losses = 0,
    ties = 0;
  for (const { outcome } of trials) {
    checkOutcome(outcome);
    if (outcome.status === "partial") partial++;
    else if (outcome.status === "no-baseline") noBaseline++;
    else if (outcome.status !== "complete") unavailable++;
    else {
      savings.push(outcome.savings);
      quoted.push(outcome.quotedSavings);
      changes.push(outcome.change);
      if (outcome.retainedPct != null) retained.push(outcome.retainedPct);
      if (outcome.savings > 0) wins++;
      else if (outcome.savings < 0) losses++;
      else ties++;
    }
  }
  savings.sort(ascending);
  return {
    total: trials.length,
    complete: savings.length,
    partial,
    unavailable,
    noBaseline,
    wins,
    losses,
    ties,
    medianSavings: quantile(savings, 0.5),
    p10Savings: quantile(savings, 0.1),
    p90Savings: quantile(savings, 0.9),
    medianChange: quantile(changes.sort(ascending), 0.5),
    medianRetainedPct: quantile(retained.sort(ascending), 0.5),
    meanSavings: mean(savings),
    meanQuotedSavings: mean(quoted),
  };
}

const orders = ["quoted_route", "quoted_single", "route", "single"];
const metrics = [
  "grossSavings",
  "quotedSavings",
  "savings",
  "savingsBps",
  "change",
  "retainedPct",
  "slippage",
  "baselineSlippage",
];
const header = [
  "kind",
  "trial",
  "decision_at_utc",
  "product_id",
  "side",
  "requested_base",
  "status",
  "baseline_exchange",
  "gross_savings_usd",
  "quoted_savings_usd",
  "savings_usd",
  "savings_bps",
  "change_usd",
  "retained_pct",
  "slippage_usd",
  "baseline_slippage_usd",
  ...orders.flatMap((name) =>
    ["filled_base", "fee_usd", "net_usd", "net_vwap_usd"].map((key) => name + "_" + key),
  ),
  ...exchanges.flatMap((venue) =>
    [
      "fee_bps",
      "delay_ms",
      "target_at_utc",
      "allocated_base",
      "filled_base",
      "decision_state",
      "decision_seen_at_utc",
      "decision_best_usd",
      "arrival_state",
      "arrival_seen_at_utc",
      "arrival_best_usd",
      "bids_change",
      "asks_change",
    ].map((key) => venue + "_" + key),
  ),
];

function validateTime(ms, limit) {
  if (!Number.isSafeInteger(ms) || ms < 0 || ms > limit || ms >= Date.UTC(10000, 0, 1))
    throw new Error("Invalid trial timestamp");
}

function time(ms, limit = Infinity) {
  validateTime(ms, limit);
  return new Date(ms).toISOString();
}

function observation(entry, limit, side) {
  if (!entry) return ["", "", ""];
  const { state, seen, book } = entry;
  if (!states.includes(state)) throw new Error("Invalid trial venue state");
  if (book) {
    validateTime(book.received, limit);
    if (!validBook(book)) throw new Error("Invalid trial depth");
  }
  return [
    state,
    seen == null ? "" : time(seen, limit),
    book ? book[side === "buy" ? "asks" : "bids"][0][0] : "",
  ];
}

// Compare visible endpoints only. A packet refresh can leave every level intact.
// Compare sizes only when the same prices are present at both endpoints.
function depthChange(before, after) {
  if (!before || !after) return "unavailable";
  if (before.length !== after.length) return "level-count";
  if (before.some(([price], i) => price !== after[i][0])) return "price";
  return before.some(([, size], i) => size !== after[i][1]) ? "size" : "unchanged";
}

function venueFields({ frame, delays, arrivals, outcome }, venue) {
  const fee = frame.fees?.[venue] ?? 0;
  const delay = delays[venue];
  if (!validBps(fee)) throw new Error("Invalid trial fee");
  if (!Number.isSafeInteger(delay) || delay < 0 || delay > 5000) throw new Error("Invalid trial delay");
  const target = frame.asOf + delay;
  const allocated = number(frame.result?.allocations?.[venue] ?? 0, 0);
  const leg = outcome.legs?.[venue];
  return [
    fee,
    delay,
    time(target),
    allocated,
    leg ? number(leg.filled, 0) : allocated ? "" : 0,
    ...observation(frame.snapshot[venue], frame.asOf, frame.side),
    ...observation(arrivals[venue], target, frame.side),
    ...["bids", "asks"].map((side) =>
      depthChange(frame.snapshot[venue]?.book?.[side], arrivals[venue]?.book?.[side]),
    ),
  ];
}

function orderFields(order) {
  if (!order) return ["", "", "", ""];
  return [
    number(order.filled, 0),
    number(order.fee, 0),
    number(order.net, 0),
    order.netVwap == null ? "" : number(order.netVwap, 0),
  ];
}

// No untrusted strings are copied into cells. Signed metrics must be finite numbers.
export function trialCSV(trials) {
  const rows = [header.join(",")];
  for (const trial of trials) {
    const { frame, outcome } = trial;
    const { asset, side, quantity, asOf, result } = frame;
    checkOutcome(outcome);
    if (!symbols.includes(asset) || !["buy", "sell"].includes(side)) throw new Error("Invalid trial market");
    const baseline = outcome.baseline ?? result?.baseline;
    if (baseline != null && !exchanges.includes(baseline)) throw new Error("Invalid trial baseline");
    // A missing leg leaves only a subtotal. A visible partial fill still has known totals.
    const route = Object.values(outcome.legs ?? {}).includes(null) ? null : outcome.route;
    rows.push(
      [
        "simulated",
        rows.length,
        time(asOf),
        asset + "-USD",
        side,
        number(quantity, Number.MIN_VALUE),
        outcome.status,
        baseline ?? "",
        ...metrics.map((key) => (outcome[key] == null ? "" : number(outcome[key]))),
        ...[result?.route, result?.singles?.[baseline], route, outcome.single].flatMap(orderFields),
        ...exchanges.flatMap((venue) => venueFields(trial, venue)),
      ].join(","),
    );
  }
  return rows.join("\r\n") + "\r\n";
}
