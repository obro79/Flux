import { venues, formatPrice } from "./catalog.mjs";
import { icon } from "./marks.mjs";

const amount = new Intl.NumberFormat("en-US", { maximumFractionDigits: 8 });
const usd = new Intl.NumberFormat("en-US", { style: "currency", currency: "USD" });
const units = (n) => (n > 0 && n < 1e-8 ? "<0.00000001" : amount.format(n));
const money = (n) => (n > 0 && n < 0.005 ? "<$0.01" : usd.format(n));

// Close over a single delivery. The terminal can keep receiving books while
// someone reconciles the rows or exports both sides of this snapshot.
export function inspectFills(showSheet, snapshot, save) {
  const { venue, asset, quantity, result, received, digits } = snapshot;
  const timestamp = new Date(received).toISOString().slice(0, 23).replace("T", " ");
  showSheet(
    "Simulated fills",
    `<section id="fillDetails">
      <div class="fill-market">
        <strong>${venues[venue]} · ${asset}/USD</strong>
        <time>${timestamp} UTC</time>
      </div>
      <div class="fill-controls">
        <button data-fill-side="sell">Sell into bids</button>
        <button data-fill-side="buy">Buy from asks</button>
        <button id="snapshotCSV" title="Save both sides of this snapshot">${icon("download")} CSV</button>
      </div>
      <div id="fillSummary" role="status"></div>
      <div class="fill-table" tabindex="0" role="region" aria-label="Fills by level">
        <table id="impactLevels">
          <thead><tr>
            <th scope="col">Price (USD)</th><th scope="col">Fill (${asset})</th>
            <th scope="col">Cumulative (${asset})</th><th scope="col">Value (USD)</th>
          </tr></thead>
          <tbody></tbody>
        </table>
      </div>
      <div id="fillTotal"></div>
      <p>VWAP is the total value divided by the filled size. Impact measures how far that average moved from the best quote on the same side. One basis point is 0.01%.</p>
      <p>This snapshot uses up to 25 visible levels per side. It excludes fees and later book changes. No orders are placed.</p>
    </section>`,
  );
  const root = document.getElementById("fillDetails");
  const buttons = root.querySelectorAll("[data-fill-side]");
  const table = root.querySelector("table");
  function display(side) {
    const fill = result[side];
    const price = (value) => formatPrice(value, asset, "$", digits);
    for (const button of buttons) button.setAttribute("aria-pressed", button.dataset.fillSide === side);
    root.dataset.side = side;
    const summary = units(fill.filled) + " of " + units(quantity) + " " + asset + " filled";
    root.querySelector("#fillSummary").textContent = fill.complete
      ? summary
      : summary + " · " + units(fill.remaining) + " unfilled";
    table.setAttribute("aria-label", side === "sell" ? "Simulated sale" : "Simulated purchase");
    const body = table.tBodies[0];
    body.replaceChildren();
    for (const level of fill.levels) {
      const row = body.insertRow();
      const cells = {
        price: price(level.price),
        taken: units(level.taken),
        cumulative: units(level.cumulative),
        subtotal: money(level.subtotal),
      };
      for (const [key, value] of Object.entries(cells)) {
        const cell = row.insertCell();
        cell.dataset.cell = key;
        cell.textContent = value;
        cell.title = String(level[key]);
      }
      row.style.setProperty("--progress", (level.cumulative / fill.filled) * 100 + "%");
    }
    root.querySelector(".fill-table").scrollTop = 0;
    root.querySelector("#fillTotal").textContent =
      "Total " + money(fill.notional) + "  ·  VWAP " + price(fill.vwap);
  }
  for (const button of buttons) button.onclick = () => display(button.dataset.fillSide);
  root.querySelector("#snapshotCSV").onclick = () => save(snapshot);
  display("sell");
}
