import { decisionText } from "./router-decision.mjs";
import { formatMarketPrice, venues } from "./catalog.mjs";
import { icon } from "./marks.mjs";

const amount = new Intl.NumberFormat("en-US", { maximumFractionDigits: 8 });
const usd = new Intl.NumberFormat("en-US", { style: "currency", currency: "USD" });
const units = (n) => (n > 0 && n < 1e-8 ? n.toExponential(3) : amount.format(n));
const money = (n) => (n > 0 && n < 1 ? "$" + units(n) : usd.format(n));

function comparison({ route, baseline, savings, savingsBps, singles, allocations }) {
  if (!route.complete) return "Savings unavailable. The combined books cover only part of this order.";
  if (Object.keys(singles).length < 2) return "Savings unavailable. Only one venue has a usable book.";
  if (!baseline) return "Savings unavailable. No single venue can fill the entire order.";
  if (savings === 0 && allocations[baseline] && Object.keys(allocations).length === 1)
    return `${venues[baseline]} fills the order alone for <b>${money(route.net)}</b> after fees. This is the single-venue baseline.`;
  if (savings === 0)
    return `The chosen route and ${venues[baseline]} alone have the same net value of <b>${money(route.net)}</b> after fees.`;
  const bps = savingsBps > 0 && savingsBps < 0.005 ? "&lt;0.01" : savingsBps.toFixed(2);
  return `Chosen route is quoted <b>${money(savings)}</b> (${bps} bps) better than ${venues[baseline]} alone at ${money(singles[baseline].net)} after fees.`;
}

const exclusions = {
  excluded: "Off in Fees",
  connecting: "Waiting for book",
  retrying: "Reconnecting",
  stale: "Stale book",
  offline: "Offline",
  unavailable: "Unavailable",
};

function sourceRows({ snapshot, fees, asOf, result, quotedResult }, switched) {
  return Object.entries(venues)
    .map(([id, name]) => {
      const entry = snapshot[id];
      const age = Number.isFinite(entry?.seen) ? amount.format(asOf - entry.seen) + " ms" : "—";
      const single = result.singles[id];
      const reason = single ? "" : `<small>Excluded · ${exclusions[entry?.state] ?? "Invalid book"}</small>`;
      const part = (quote) => (single ? units(quote.allocations[id] ?? 0) : "—");
      return `<tr data-source="${id}">
        <th scope="row">${name}${reason}</th>
        <td data-cell="chosen">${part(result)}</td>
        ${switched ? `<td data-cell="quote">${part(quotedResult)}</td>` : ""}
        <td data-cell="alone">${single ? units(single.filled) : "—"}</td>
        <td>${fees[id]} bps</td>
        <td data-cell="age">${age}</td>
      </tr>`;
    })
    .join("");
}

export function inspectRoute(showSheet, frame, save) {
  const { result, asset, quantity, side, asOf, held, decision, aware, quotedResult } = frame;
  const { route } = result;
  const buy = side === "buy";
  const timestamp = new Date(asOf).toISOString();
  const switched = aware && decision?.choice === "single" && quotedResult;
  const rows = route.levels
    .map(
      (step) => `<tr>
    <th scope="row">${venues[step.venue]} <span>#${step.level}</span></th>
    <td data-cell="price" title="${step.price}">${formatMarketPrice(step.price, asset, "$")}</td>
    <td data-cell="taken" title="${step.taken}">${units(step.taken)}</td>
    <td data-cell="cumulative" title="${step.cumulative}">${units(step.cumulative)}</td>
    <td data-cell="subtotal" title="${step.subtotal}">${money(step.subtotal)}</td>
    <td data-cell="fee" title="${step.fee}">${money(step.fee)}</td>
    <td data-cell="net" title="${step.net}">${money(step.net)}</td>
  </tr>`,
    )
    .join("");
  showSheet(
    "Inspect route",
    `<section id="routeDetails" data-side="${side}">
      <div class="route-receipt">
        <div>
          <strong>${buy ? "Buy" : "Sell"} ${units(quantity)} ${asset}/USD</strong>
          <time datetime="${timestamp}">${held ? "Frozen" : "Snapshot"} · ${timestamp.slice(0, -1).replace("T", " ")} UTC</time>
        </div>
        <button id="routeSnapshotCSV" title="Export this route snapshot" aria-label="Export route snapshot as CSV">${icon("download")} CSV</button>
      </div>
      <dl class="route-totals">
        <div><dt>Filled</dt><dd>${units(route.filled)} ${asset}</dd></div>
        ${route.complete ? "" : `<div class="unfilled"><dt>Unfilled</dt><dd>${units(route.remaining)} ${asset}</dd></div>`}
        <div><dt>Taker fees</dt><dd>${money(route.fee)}</dd></div>
        <div><dt>Net ${buy ? "cost" : "proceeds"}</dt><dd>${money(route.net)}</dd></div>
      </dl>
      <p>${comparison(result)}</p>
      ${decision && route.complete ? `<p>${decisionText(frame)}</p>` : ""}
      <h3>Venue allocation · ${asset}</h3>
      <div class="route-steps" tabindex="0" role="region" aria-label="Venue allocation">
        <table id="routeSources" aria-label="Allocation in ${asset}">
          <thead><tr>
            <th scope="col">Venue</th><th scope="col">Chosen</th>
            ${switched ? '<th scope="col">Quoted split</th>' : ""}<th scope="col">Alone</th>
            <th scope="col">Fee</th><th scope="col">Age at snapshot</th>
          </tr></thead>
          <tbody>${sourceRows(frame, switched)}</tbody>
        </table>
      </div>
      <p>Alone shows how much each venue could fill independently. Chosen shows its share of the simulated order.</p>
      <h3>Chosen fills · USD</h3>
      <div class="route-steps" tabindex="0" role="region" aria-label="Simulated fills in route order">
        <table id="routeLevels" aria-label="Simulated fills in USD">
          <thead><tr>
            <th scope="col">Venue · level</th><th scope="col">Price</th>
            <th scope="col">Fill (${asset})</th><th scope="col">Cumulative (${asset})</th>
            <th scope="col">Value</th><th scope="col">Fee</th><th scope="col">Net ${buy ? "cost" : "proceeds"}</th>
          </tr></thead>
          <tbody>${rows}</tbody>
        </table>
      </div>
      <p>Flux ranks up to 25 levels per venue after fees. Book age is measured at the snapshot. Books at least 10 seconds old are excluded. Prices may change before arrival. No orders are sent.</p>
    </section>`,
  );
  document.getElementById("routeSnapshotCSV").onclick = () => save(frame);
}
