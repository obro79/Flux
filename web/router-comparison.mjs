import { venues } from "./catalog.mjs";
import { decisionText } from "./router-decision.mjs";
import { trialComparison } from "./router-policy-trials.mjs";
import { money } from "./router-results.mjs";

const $ = (id) => document.getElementById(id);

const share = new Intl.NumberFormat("en-US", { style: "percent", maximumFractionDigits: 1 });

function quoteShare(amount, requested) {
  const fraction = amount / requested;
  if (fraction > 0 && fraction < 0.001) return "<0.1%";
  if (fraction > 0.999 && fraction < 1) return ">99.9%";
  return share.format(fraction);
}

// Explain the selected horizon against the same fixed venue used by the CSV.
// A missed gain is different from a loss. The single route breaks even.
export function replayFinding(trial) {
  const { frame, outcome, decision, delays } = trial;
  const { currentMean, deltaMean, matched } = trialComparison([trial]);
  const venue = venues[outcome.baseline];
  const legs = Object.entries(frame.result.allocations);
  const times = new Set(
    Object.keys(delays).filter((id) => frame.snapshot[id].state !== "excluded").map((id) => delays[id]),
  );
  const delay = times.size === 1 ? [...times][0] : null;
  const prefix = delay == null ? "Mixed delays" : delay >= 1000 ? delay / 1000 + " s" : delay + " ms";
  let result;
  if (!matched) result = "No complete comparison";
  else if (deltaMean > 0) result = `${venue} alone avoided a ${money(deltaMean)} loss`;
  else if (deltaMean < 0) result = `${venue} alone missed a ${money(-deltaMean)} gain`;
  else if (legs.length === 1) result = `Both strategies chose ${venue}`;
  else if (currentMean === 0) result = `The split tied ${venue}`;
  else result = `Both strategies ${currentMean > 0 ? "saved" : "lost"} ${money(Math.abs(currentMean))} vs ${venue}`;
  const quote = legs.map(([id, amount]) => quoteShare(amount, frame.quantity) + " " + venues[id]);
  const label = decision.choice === "single" ? "Quote only" : "Both strategies";
  const split = quote.length > 1 || (quote.length && !matched) ? label + " · " + quote.join(" + ") : "";
  return { headline: prefix + " · " + result, split };
}

function explain({ decision, frame, delays }) {
  if (decision.reason === "cold") {
    const n = decision.samples;
    const covered = decision.attempts ? `${n} of ${decision.attempts} windows usable` : "No full history window";
    return `Kept the split. ${covered} at this delay.`;
  }
  return decisionText({ ...frame, aware: true, delays, decision, priceQuote: frame.result.savings });
}

// Live and reopened tests use the same pair eligibility and baseline as the CSV.
export function showPolicy(trials, trial, sweepMode) {
  $("policyTrial").hidden = !trial.decision;
  if (!trial.decision) return;
  const { currentMean, awareMean, deltaMean } = trialComparison([trial]);
  $("policyBaseline").textContent = venues[trial.outcome.baseline] ?? "single venue";
  $("priceArrival").textContent = money(currentMean);
  $("awareArrival").textContent = money(awareMean);
  $("policyDelta").textContent = money(deltaMean);
  $("policyDelta").className = deltaMean > 0 ? "up" : deltaMean < 0 ? "down" : "";
  const batch = !sweepMode && trials.length > 1;
  const selected = sweepMode
    ? trial.delays.coinbase.toLocaleString("en-US") + " ms · "
    : batch ? "Trial " + (trials.indexOf(trial) + 1) + " · " : "";
  $("policyWhy").textContent = selected + explain(trial);
  $("policyBatch").hidden = !batch;
  if (!batch) return;
  const { matched, deltaMean: change, avoided, missed } = trialComparison(trials);
  $("policyBatch").textContent =
    `${matched} of ${trials.length} comparable · Mean difference ${money(change)} · ` +
    `${avoided} losses avoided · ${missed} gains missed. Too few trials to generalize.`;
}
