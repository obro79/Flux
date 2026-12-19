import { symbols, venues } from "./catalog.mjs";
import { scoreChoice } from "./router-policy.mjs";
import { validBps } from "./router.mjs";

const ids = Object.keys(venues);
const statuses = ["complete", "partial", "unavailable", "no-baseline", "invalid"];
const reasons = ["risk", "edge", "cold", "partial", "single", "capacity"];

function score({ decision, outcome }) {
  outcome ??= {};
  if (decision && !["keep", "single"].includes(decision.choice)) throw new Error("Unknown route choice");
  const override = decision?.choice === "single";
  const current = Object.values(outcome.legs ?? {}).includes(null) ? null : outcome.route;
  if (!decision) return { current, matched: false, override };
  const scored = scoreChoice(decision, outcome);
  const aware = override ? outcome.single : current;
  const matched =
    outcome.status === "complete" &&
    Boolean(current) &&
    scored.currentFull &&
    scored.singleFull &&
    scored.awareFull &&
    Number.isFinite(scored.currentSavings) &&
    Number.isFinite(scored.awareSavings);
  // Taking the baseline makes its advantage exactly zero. Never recover a
  // small improvement by subtracting two independently rounded dollar totals.
  const delta = matched ? (override ? -scored.currentSavings : 0) : null;
  return { ...scored, current, aware, matched, override, delta };
}

export function trialComparison(trials) {
  let matched = 0,
    overrides = 0,
    avoided = 0,
    missed = 0,
    currentLosses = 0,
    awareLosses = 0;
  let current = 0,
    aware = 0,
    delta = 0;
  for (const trial of trials) {
    const row = score(trial);
    if (row.override) overrides++;
    if (!row.matched) continue;
    matched++;
    current += row.currentSavings;
    aware += row.awareSavings;
    delta += row.delta;
    if (row.currentSavings < 0) currentLosses++;
    if (row.awareSavings < 0) awareLosses++;
    if (row.delta > 0) avoided++;
    if (row.delta < 0) missed++;
  }
  return {
    matched,
    overrides,
    avoided,
    missed,
    currentMean: matched ? current / matched : null,
    awareMean: matched ? aware / matched : null,
    deltaMean: matched ? delta / matched : null,
    currentLosses,
    awareLosses,
  };
}

const header = [
  "kind",
  "trial",
  "decision_at_utc",
  "product_id",
  "side",
  "requested_base",
  "baseline_exchange",
  "choice",
  "reason",
  "risk_usd",
  "samples",
  "attempts",
  "status",
  "matched",
  "quoted_savings_usd",
  "current_savings_usd",
  "aware_savings_usd",
  "delta_usd",
  ...["current", "aware", "single"].flatMap((name) =>
    ["full", "filled_base", "fee_usd", "net_usd"].map((field) => name + "_" + field),
  ),
  ...ids.flatMap((id) =>
    ["delay_ms", "fee_bps", "current_base", "aware_base"].map((field) => id + "_" + field),
  ),
];

function optional(value, valid) {
  if (value == null) return "";
  if (!valid(value)) throw new Error("Invalid policy CSV field");
  return value;
}

const nonnegative = (value) => Number.isFinite(value) && value >= 0;
const count = (value) => Number.isSafeInteger(value) && value >= 0;

function fill(order) {
  if (!order) return ["", "", "", ""];
  return [
    optional(order.complete, (v) => typeof v === "boolean"),
    optional(order.filled, nonnegative),
    optional(order.fee, nonnegative),
    optional(order.net, nonnegative),
  ];
}

export function policyCSV(trials) {
  const rows = [header.join(",")];
  for (const trial of trials) {
    const { frame, decision, delays } = trial;
    const outcome = trial.outcome ?? {};
    const { asset, side, asOf, quantity, result, fees } = frame;
    if (
      !symbols.includes(asset) ||
      !["buy", "sell"].includes(side) ||
      !nonnegative(quantity) ||
      !quantity ||
      !count(asOf) ||
      asOf >= Date.UTC(10000, 0, 1)
    )
      throw new Error("Invalid policy trial");
    const row = score(trial);
    const baseline = optional(result?.baseline ?? outcome.baseline, (id) => ids.includes(id));
    rows.push(
      [
        "simulated",
        rows.length,
        new Date(asOf).toISOString(),
        asset + "-USD",
        side,
        quantity,
        baseline,
        decision?.choice ?? "",
        optional(decision?.reason, (v) => reasons.includes(v)),
        optional(decision?.riskUsd, nonnegative),
        optional(decision?.samples, count),
        optional(decision?.attempts, count),
        optional(outcome.status, (v) => statuses.includes(v)),
        row.matched,
        optional(outcome.quotedSavings ?? result?.savings, nonnegative),
        row.matched ? row.currentSavings : "",
        row.matched ? row.awareSavings : "",
        row.delta ?? "",
        ...fill(row.current),
        ...fill(row.aware),
        ...fill(outcome.single),
        ...ids.flatMap((id) => {
          const allocation = result?.allocations ? (result.allocations[id] ?? 0) : null;
          const selected = row.override ? (baseline ? (baseline === id ? quantity : 0) : null) : allocation;
          return [
            optional(delays?.[id], (v) => count(v) && v <= 5000),
            optional(fees?.[id], validBps),
            optional(allocation, nonnegative),
            decision ? optional(selected, nonnegative) : "",
          ];
        }),
      ].join(","),
    );
  }
  return rows.join("\r\n") + "\r\n";
}
