import { candleDigits, formatPrice, priceDecimals, priceDigits, symbols } from "./catalog.mjs";
import { venues, mark } from "./marks.mjs";

const id = (key) => document.getElementById(key);
const quantity = new Intl.NumberFormat("en-US", { maximumFractionDigits: 10 });
const percent = new Intl.NumberFormat("en-US", {
  style: "percent",
  signDisplay: "exceptZero",
  minimumFractionDigits: 2,
  maximumFractionDigits: 4,
});
const filter = id("assetFilter");
const prices = id("prices");
const priceList = prices.closest(".scroll");
const blank = prices.firstElementChild;
const rows = new Map();
const marketCapacity = symbols.length * Object.keys(venues).length;
for (const symbol of symbols) filter.add(new Option(symbol, symbol));

for (const controls of document.querySelectorAll(".column-controls")) {
  const buttons = controls.querySelectorAll("button");
  for (const button of buttons) {
    button.addEventListener("click", () => {
      controls.closest("section").dataset.columns = button.dataset.columns;
      for (const item of buttons) item.setAttribute("aria-pressed", String(item === button));
    });
  }
}

// On phones let users scroll the page instead of a second long list.
const expandPrices = document.createElement("button");
expandPrices.id = "expandPrices";
expandPrices.type = "button";
expandPrices.setAttribute("aria-controls", "prices");
expandPrices.hidden = true;
function setExpanded(expanded) {
  expandPrices.setAttribute("aria-expanded", expanded);
  expandPrices.textContent = expanded ? "Show fewer" : "Show all";
  priceList.classList.toggle("expanded", expanded);
}
setExpanded(false);
expandPrices.onclick = () => setExpanded(!priceList.classList.contains("expanded"));
id("snapshots").querySelector(".column-controls").append(expandPrices);

function filterRows() {
  let visible = 0;
  for (const row of rows.values()) {
    row.hidden = !!filter.value && row.dataset.symbol !== filter.value;
    if (!row.hidden) visible++;
  }
  id("marketCount").textContent =
    visible + " / " + (filter.value ? Object.keys(venues).length : marketCapacity) + " markets";
  // The compact view holds ten rows plus the sticky column headings.
  expandPrices.hidden = visible <= 10;
  if (expandPrices.hidden && priceList.classList.contains("expanded")) setExpanded(false);
  if (visible) blank.remove();
  else if (!blank.isConnected) prices.append(blank);
  blank.cells[0].textContent = filter.value
    ? "No " + filter.value + " trades in this sample."
    : "Prices and indicators appear as trades arrive.";
}
filter.addEventListener("change", () => {
  filterRows();
  priceList.scrollTop = 0;
});

function addMarket(venue, symbol) {
  const row = prices.insertRow();
  row.dataset.symbol = symbol;
  const exchange = row.insertCell();
  exchange.title = venues[venue];
  exchange.innerHTML = '<i class="venue">' + mark(venue) + "</i><span>" + venues[venue] + "</span>";
  const link = document.createElement("a");
  link.href = "/?asset=" + symbol + "&venue=" + venue;
  link.textContent = symbol + "/USD";
  link.setAttribute("aria-label", "Open " + symbol + "/USD on " + venues[venue]);
  row.insertCell().append(link);
  for (let i = 0; i < 5; i++) row.insertCell();
  return row;
}

// Keep existing links and scroll position in place while fresh quotes arrive.
function drawPrices(markets) {
  const stale = new Set(rows.keys());
  for (const m of markets) {
    const symbol = m.asset.split("-")[0];
    if (!symbols.includes(symbol) || !Object.hasOwn(venues, m.venue)) continue;
    const key = m.venue + ":" + symbol;
    stale.delete(key);
    if (!rows.has(key)) rows.set(key, addMarket(m.venue, symbol));
    const row = rows.get(key);
    const digits = priceDigits(m.price, priceDecimals(symbol));
    const values = [
      formatPrice(m.price, symbol, "", digits),
      Number.isFinite(m.size) ? quantity.format(m.size) : "—",
      formatPrice(m.sma5, symbol, "", digits),
      Number.isFinite(m.rsi14) ? m.rsi14.toFixed(2) : "—",
      // Until 12 trades have arrived the worker passes the last price on as EMA 12.
      m.rsi14 == null && m.ema12 === m.price ? "—" : formatPrice(m.ema12, symbol, "", digits),
    ];
    values.forEach((value, i) => {
      const cell = row.cells[i + 2];
      if (cell.textContent !== value) cell.textContent = value;
    });
  }
  for (const key of stale) {
    rows.get(key).remove();
    rows.delete(key);
  }
  filterRows();
}

function drawCandle(candle) {
  const symbol = candle?.asset.split("-")[0];
  id("candleMarket").textContent = candle ? venues[candle.venue] + " · " + symbol + "/USD" : "—";
  id("candleTime").textContent = candle
    ? new Date(candle.time).toISOString().slice(11, 19) + " UTC"
    : "Awaiting a closed minute";
  const digits = candle && candleDigits(candle, priceDecimals(symbol));
  for (const cell of document.querySelectorAll("[data-candle]")) {
    const key = cell.dataset.candle;
    const value = candle?.[key];
    cell.textContent =
      Number.isFinite(value) && (key === "volume" || key === "trades")
        ? quantity.format(value)
        : formatPrice(value, symbol, "", digits);
  }
  const range = document.querySelector(".candle-range");
  range.hidden = !candle;
  if (!candle) return;
  const { open, high, low, close } = candle;
  const span = high - low;
  const size = span ? Math.abs(close - open) / span : 0;
  const offset = span ? (high - Math.max(open, close)) / span : 0.5;
  const body = id("candleBody");
  body.style.top = offset * 100 + "%";
  body.style.height = size * 100 + "%";
  range.dataset.move = close > open ? "up" : close < open ? "down" : "flat";
  range.classList.toggle("flat", !span);
  id("candleMove").textContent = open ? percent.format((close - open) / open) : "—";
}

export function drawOutputs(markets, candle) {
  drawPrices(markets);
  drawCandle(candle);
}
