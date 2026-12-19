import { symbols } from "./catalog.mjs";
import { venues, mark } from "./marks.mjs";
import { feedSnapshot } from "./telemetry.mjs";

const exchanges = Object.keys(venues);
const integer = new Intl.NumberFormat("en-US", { maximumFractionDigits: 0 });
const compact = new Intl.NumberFormat("en-US", { notation: "compact", maximumFractionDigits: 1 });
const states = {
  connecting: "Connecting",
  open: "Connected",
  retrying: "Retrying",
  offline: "Offline",
  partial: "Partial",
};

// Construct the 48 buttons once. Price ticks never replace a focused control.
export function openFeedView({ showSheet, store, status, rejected, quoteTime, choose }) {
  const sockets = exchanges
    .map(
      (key) => `<div class="feed-row">
    <span><i class="venue">${mark(key)}</i>${venues[key]}</span>
    <span></span><span></span><span class="detail"><i class="dot"></i><span></span></span>
  </div>`,
    )
    .join("");
  const columns = exchanges
    .map((key) => `<th scope="col"><i class="venue">${mark(key)}</i><span>${venues[key]}</span></th>`)
    .join("");
  const markets = symbols
    .map(
      (symbol) => `<tr>
    <th scope="row">${symbol}</th>
    ${exchanges.map((key) => `<td><button type="button" data-market="${key}" data-symbol="${symbol}"></button></td>`).join("")}
  </tr>`,
    )
    .join("");
  showSheet(
    "Exchange feeds",
    `<div id="feedStats">
    <div class="feed-row feed-head"><span>Venue</span><span>Trades</span><span>p95 lag</span><span>Socket</span></div>
    ${sockets}
    <div id="rejected" hidden></div>
    <div class="coverage"><strong>Trades by market</strong><span id="observed"></span></div>
    <table id="activity" aria-label="Accepted trades since opening this tab. Choose a count to open the market.">
      <thead><tr><th scope="col">USD</th>${columns}</tr></thead><tbody>${markets}</tbody>
    </table>
    <p id="quality"></p>
    <details><summary>How to read these counts</summary>
      <p>Select a count to open the market. A dash means no trades have arrived in this tab. Quiet markets can have a working connection.</p>
      <p>Lag measures receipt time minus exchange time for the last 256 trades per venue. Clock differences can make it negative. The trade rate covers about five seconds.</p>
      <p>Last quote for the selected market <span id="quoteAge"></span>. Dotted prices are cached and excluded from the price gap. Bids, asks and daily statistics refresh separately.</p>
    </details>
  </div>`,
  );
  const view = document.getElementById("feedStats");
  const rows = view.querySelectorAll(".feed-row:not(.feed-head)");
  const cells = view.querySelectorAll("[data-market]");
  const warning = view.querySelector("#rejected");
  for (const cell of cells) {
    cell.onclick = () => choose({ venue: cell.dataset.market, asset: cell.dataset.symbol });
  }
  function refresh() {
    let duplicates = 0,
      conflicts = 0,
      invalid = 0,
      seen = 0;
    const failures = [];
    rows.forEach((row, i) => {
      const key = exchanges[i];
      const stats = feedSnapshot(store, key, symbols);
      duplicates += stats.duplicate;
      conflicts += stats.conflict;
      invalid += stats.invalid;
      const failed = rejected.get(key);
      if (failed?.size) failures.push(venues[key] + " " + [...failed].join(", "));
      const state = failed?.size ? "partial" : (status.get(key) ?? "connecting");
      row.dataset.state = state;
      row.children[1].textContent = integer.format(stats.new);
      row.children[2].textContent = stats.p95 == null ? "—" : integer.format(stats.p95) + " ms";
      row.lastElementChild.lastElementChild.textContent = states[state];
    });
    warning.hidden = !failures.length;
    warning.textContent = failures.length ? "Trade feed unavailable for " + failures.join(" · ") : "";
    for (const cell of cells) {
      const { market, symbol } = cell.dataset;
      const count = store.stats(market, symbol).new;
      if (count) seen++;
      const unavailable = rejected.get(market)?.has(symbol);
      const label = integer.format(count) + " trades on " + venues[market] + " " + symbol + "/USD";
      cell.title = unavailable ? label + " · Feed rejected" : label;
      cell.setAttribute("aria-label", cell.title);
      cell.classList.toggle("missing", !!unavailable);
      const value = unavailable ? "N/A" : !count ? "—" : (count >= 10000 ? compact : integer).format(count);
      if (cell.textContent !== value) cell.textContent = value;
    }
    view.querySelector("#quality").textContent =
      duplicates + " duplicates · " + conflicts + " ID conflicts · " + invalid + " invalid";
    view.querySelector("#observed").textContent = seen + " / " + cells.length + " with trades";
    const last = quoteTime();
    view.querySelector("#quoteAge").textContent = last
      ? Math.max(0, Math.round((Date.now() - last) / 1000)) + "s ago"
      : "unavailable";
  }
  refresh();
  return refresh;
}
