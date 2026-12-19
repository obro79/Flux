import { mark, venues } from "./marks.mjs";
import { hue, signed, usd } from "./policy-metrics.mjs";
const amount = new Intl.NumberFormat("en-US", { maximumFractionDigits: 8 });

function orderLine(side, quantity, asset, stamp) {
  return `<div class="order-detail">
    <span>${side === "buy" ? "Buy" : "Sell"} ${amount.format(quantity)} ${asset}</span>
    <time>${new Date(stamp).toISOString().slice(11, 23)} UTC</time>
    </div>`;
}

export function switchReceipt(scenario, index) {
  const [stamp, quote, downside, baseline, savings, quantity, samples, attempts, status] =
    scenario.switches[index];
  const label =
    savings == null ? "Unpaired" : savings < 0 ? "Loss avoided" : savings > 0 ? "Gain missed" : "No change";
  const delta = savings == null ? null : -savings || 0;
  const width = downside > 0 ? (quote / downside) * 100 : 0;
  const value = savings == null ? status : signed(delta, true);
  const html = `${orderLine(scenario.side, quantity, scenario.asset, stamp)}
    <dl class="risk-scale">
      <dt>Quoted split saving</dt><dd>${usd(quote, true)}</dd>
      <dt>Estimated downside</dt><dd>${usd(downside, true)}</dd>
    </dl>
    <div class="ruler" aria-hidden="true"><span style="width:${Math.min(100, width)}%"></span></div>
    <dl class="fill">
      <dt>Chosen exchange</dt><dd>${mark(baseline)}${venues[baseline]}</dd>
      <dt>History used</dt><dd>${samples} of ${attempts} windows</dd>
      <dt>${label}</dt><dd class="${hue(delta)}">${value}</dd>
    </dl>`;
  return { quantity, html, description: label + " " + value };
}

const full = (ok) => ok ? "Filled" : "Partial";
function reason(row) {
  const name = venues[row.baseline];
  switch (row.reason) {
    case "single": return "Both routers used the same single exchange. Splitting offered no advantage.";
    case "risk": return `The split’s quoted savings didn’t cover its estimated downside. Flux chose ${name} alone.`;
    case "edge": return `Savings exceeded the downside estimate. Both routers split across ${row.legs} venues.`;
    case "cold": return `Only ${row.samples} of ${row.attempts} windows were usable. Both routers kept the quoted split.`;
    case "capacity": return "No single venue could quote this size.";
    default: return "The available depth covered only part of the order.";
  }
}

export function orderReceipt(row) {
  const { baseline, quantity, side, asset, asOf, currentSavings, awareSavings, status } = row;
  const complete = status === "complete";
  const vendor = baseline ? mark(baseline) + venues[baseline] : "Unavailable";
  const risk = row.reason === "cold" ? "Too little history" : usd(row.riskUsd, true);
  const result = complete ?
    `<dt>Quote only</dt><dd class="${hue(currentSavings)}">${signed(currentSavings, true)}</dd>
     <dt>Latency aware</dt><dd class="${hue(awareSavings)}">${signed(awareSavings, true)}</dd>` :
    `<dt>Single exchange</dt><dd>${baseline ? full(row.singleFull) : "Unavailable"}</dd>
     <dt>Quote only</dt><dd>${full(row.currentFull)}</dd>
     <dt>Latency aware</dt><dd>${full(row.awareFull)}</dd>`;
  const html = `${orderLine(side, quantity, asset, asOf)}
    <dl class="plan-lines">
      <dt>Best single quote</dt><dd>${vendor}</dd>
      ${row.reason === "single" ? "" : `<dt>Quoted split saving</dt><dd>${usd(row.quote, true)}</dd>
      <dt>Estimated downside</dt><dd>${risk}</dd>`}
    </dl>
    <p class="plan-note">${reason(row)}</p>
    <h3>${complete ? "Savings vs. " + venues[baseline] + " at arrival" : "Incomplete comparison"}</h3>
    <dl class="arrival-lines">${result}</dl>`;
  const description = complete
    ? `Quote only ${signed(currentSavings, true)}. Latency aware ${signed(awareSavings, true)}.`
    : `Unpaired. Quote only ${full(row.currentFull)}. Latency aware ${full(row.awareFull)}.`;
  return { quantity, html, description };
}
