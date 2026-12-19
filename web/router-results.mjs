import { usd as preciseUSD } from "./usd.mjs";
import { formatMarketPrice, venues } from "./catalog.mjs";
import { units } from "./order-size.mjs";
import { summarizeTrials } from "./router-trials.mjs";

const $ = (id) => document.getElementById(id);
const usd = new Intl.NumberFormat("en-US", { style: "currency", currency: "USD" });
const pct = new Intl.NumberFormat("en-US", { maximumFractionDigits: 1 });
const clock = (time) => new Date(time).toISOString().slice(11, 23);
const color = (n) => (n > 0 ? "up" : n < 0 ? "down" : "");
const rate = (n) => (n == null ? "—" : pct.format(n) + "%");
export const money = (n) => {
  if (n == null) return "—";
  if (Math.abs(n) < 0.01) return preciseUSD(n, true);
  return usd.format(n);
};

const reasons = {
  "no-baseline": "No single exchange could quote the full size.",
  partial: "The visible books could not fill both orders. No savings comparison.",
  unavailable: "A required book became unavailable. No savings comparison.",
};

function outcomeText({ frame, outcome }) {
  if (outcome.status !== "complete") return reasons[outcome.status];
  const name = venues[outcome.baseline];
  const legs = Object.keys(frame.result.allocations).length;
  if (legs === 1) return "The whole order went to " + name + ". Both orders hit the same book.";
  if (outcome.savings === 0) return "Both orders had the same net value at arrival.";
  const diff = money(Math.abs(outcome.savings));
  return outcome.savings > 0
    ? `The split beat ${name} alone by ${diff}.`
    : `The split lost ${diff} against ${name} alone.`;
}

function bookPrice(entry, frame) {
  if (!entry?.book) return "—";
  const [price] = (frame.side === "buy" ? entry.book.asks : entry.book.bids)[0];
  return formatMarketPrice(price, frame.asset, "$");
}

function stage(id, value) {
  $(id).textContent = money(value);
  $(id).className = color(value);
}

// Receipts can contain two distinct validated books in one clock tick.
// Compare values because replay deserializes identical books separately.
export function feedUpdated(before, arrival) {
  if (!arrival.book) return false;
  if (arrival.seen !== before.seen || arrival.book.received !== before.book?.received) return true;
  return ["bids", "asks"].some(
    (side) =>
      arrival.book[side].length !== before.book[side].length ||
      arrival.book[side].some(([price, size], i) => {
        const level = before.book[side][i];
        return price !== level[0] || size !== level[1];
      }),
  );
}

// A held receipt is a counterfactual. A feed with no intervening packets
// may simply be quiet. Keep its age distinct from trading latency.
export function showTrial(trial) {
  const { frame, arrivals, outcome, delays } = trial;
  const { route, single, baseline, retainedPct, slippage, baselineSlippage } = outcome;
  const name = venues[baseline] ?? "No single";
  $("latencyResult").hidden = false;
  $("latencyGross").textContent = money(outcome.grossSavings);
  $("latencyQuote").textContent = money(outcome.quotedSavings);
  stage("latencySavings", outcome.savings);
  $("latencyDelta").textContent =
    outcome.change == null
      ? "No comparison"
      : outcome.change === 0
        ? "Unchanged"
        : money(outcome.change) + " vs quote";
  // If the sign changed, the loss and dollar change tell the story more
  // clearly than a negative percentage of the original advantage.
  $("retentionText").hidden = retainedPct == null || retainedPct < 0 || outcome.change === 0;
  $("latencyRetained").textContent = retainedPct == null ? "—" : rate(retainedPct);
  $("latencyVerdict").textContent = outcomeText(trial);
  $("latencyDecision").textContent = clock(frame.asOf) + " UTC";
  $("latencySlip").textContent = money(slippage);
  $("latencySingleSlip").textContent = money(baselineSlippage);
  $("latencySingleName").textContent = name;
  const lost = Object.values(outcome.legs).includes(null);
  $("latencyRouteTotal").textContent = lost
    ? "Unknown"
    : route.complete
      ? money(route.net)
      : units(route.filled) + " filled";
  $("latencySingleTotal").textContent = !single
    ? "—"
    : single.complete
      ? money(single.net)
      : units(single.filled) + " filled";
  $("latencyRouteFee").textContent = lost ? "—" : money(route.fee);
  $("latencySingleFee").textContent = money(single?.fee);
  let confirmed = 0;
  for (const row of document.querySelectorAll("#latencyVenues [data-observation]")) {
    const id = row.dataset.observation;
    const arrival = arrivals[id];
    const amount = frame.result.allocations[id] ?? 0;
    const leg = outcome.legs[id];
    const age = frame.asOf + delays[id] - arrival.seen;
    const fresh = feedUpdated(frame.snapshot[id], arrival);
    if (fresh) confirmed++;
    const status = !arrival.book ? arrival.state : fresh ? "Update" : "Held";
    const values = {
      before: bookPrice(frame.snapshot[id], frame),
      after: bookPrice(arrival, frame),
      feed: status + (arrival.book ? " · " + age + " ms" : ""),
      split: amount ? units(amount) : "—",
      filled: leg ? units(leg.filled) : "—",
    };
    for (const [key, value] of Object.entries(values))
      row.querySelector("[data-value=" + key + "]").textContent = value;
    row.classList.toggle("allocated", amount > 0);
  }
  $("latencyCoverage").textContent =
    confirmed +
    " of " +
    document.querySelectorAll("[data-observation]").length +
    " feeds show an update since the quote. Held books use the last visible price and size.";
}

export function showBatch(trials, selected, onSelect) {
  $("latencyBatch").hidden = trials.length < 2;
  if (trials.length < 2) return;
  const summary = summarizeTrials(trials);
  const complete = summary.complete;
  $("batchPaired").textContent = "Quote only · " + complete + " of " + trials.length + " comparable";
  $("batchMean").textContent = money(summary.meanSavings);
  $("batchQuote").textContent = money(summary.meanQuotedSavings);
  $("batchCounts").textContent = `${summary.wins} wins · ${summary.losses} losses · ${summary.ties} ties`;
  $("batchMissing").textContent =
    `${summary.partial} partial · ${summary.noBaseline} no baseline · ${summary.unavailable} unavailable`;
  const range = $("batchRange");
  range.closest(".batch-detail").hidden = complete < 2;
  range.textContent = complete < 2 ? "" : money(summary.p10Savings) + " to " + money(summary.p90Savings);
  // Only count paired orders that had a positive advantage to retain.
  const quoted = trials.map((t) => t.outcome).filter((o) => o.status === "complete" && o.quotedSavings > 0);
  const sum = (field) => quoted.reduce((n, o) => n + o[field], 0);
  $("batchRetained").textContent = quoted.length ? rate((100 * sum("savings")) / sum("quotedSavings")) : "—";
  $("batchSample").textContent = complete
    ? quoted.length + " of " + complete + " with positive savings at quote"
    : "No comparable trials";
  const list = $("trialList");
  while (list.children.length < trials.length) {
    const index = list.children.length;
    const button = document.createElement("button");
    const { outcome } = trials[index];
    button.type = "button";
    button.className = color(outcome.savings);
    const result = outcome.savings == null ? reasons[outcome.status] : money(outcome.savings);
    button.textContent = String(index + 1);
    button.title = "Trial " + (index + 1) + " · " + result;
    button.setAttribute("aria-label", button.title);
    button.onclick = () => onSelect(index);
    list.append(button);
  }
  Array.from(list.children).forEach((el, i) => el.setAttribute("aria-pressed", i === selected));
}
