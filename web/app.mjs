import { openPicker } from "./market-picker.mjs";
import { fitSheetToKeyboard } from "./sheet-viewport.mjs";
import { formatMarketPrice, formatPriceGap, marketKey, symbols } from "./catalog.mjs";
import { BookView } from "./book-view.mjs";
import { ImpactView } from "./impact-view.mjs";
import { DepthPlot } from "./depth-plot.mjs";
import { DepthPool } from "./depth-pool.mjs";
import { OrderSize } from "./order-size.mjs";
import { RouterView } from "./router-view.mjs";
import { attachPriceChart } from "./chart-workspace.mjs";
import { assets, venues, mark, icon, markCached, markChange } from "./marks.mjs";
import { subscribeTrades } from "./feeds.mjs";
import { openFeedView } from "./feed-view.mjs";
import { TradeMeter } from "./telemetry.mjs";
import { LiveStore } from "./live-store.mjs";
import { chartMinutes } from "./chart-intervals.mjs";
import { chartTypes } from "./chart-controls.mjs";
import { drawMini } from "./sparklines.mjs";
import { MarketData } from "./market-data.mjs";
import { downloadCSV, saveReplay, tradesCSV } from "./capture.mjs";

const $ = (id) => document.getElementById(id);
const all = (selector) => document.querySelectorAll(selector);
const setText = (el, text) => {
  if (el.textContent !== text) el.textContent = text;
};
const volume = new Intl.NumberFormat("en-US", { maximumFractionDigits: 2 });
const compact = new Intl.NumberFormat("en-US", { notation: "compact", maximumFractionDigits: 2 });
const showVolume = (v) => (v >= 1_000_000 ? compact : volume).format(v);
function tradeSize(value) {
  if (value < 0.00001) return "&lt;0.00001";
  if (value >= 1_000_000) return compact.format(value);
  const digits = Math.max(0, Math.floor(Math.log10(value)));
  return value.toFixed(Math.min(5, 7 - digits));
}
const whole = new Intl.NumberFormat("en-US", { maximumFractionDigits: 0 });
const dollars = (value, prefix = "") => formatMarketPrice(value, asset, prefix);
const utc = (time) => new Date(time).toISOString().slice(11, 19);
const venueIcon = (key) => '<i class="venue">' + mark(key) + "</i>";
const pageSize = 4;
const pageCount = Math.ceil(symbols.length / pageSize);
const exchanges = Object.keys(venues);
const params = new URLSearchParams(location.search);
const initialPanel = location.hash;
const selected = (name, valid, defaultValue) =>
  valid.includes(params.get(name)) ? params.get(name) : defaultValue;
let asset = selected("asset", symbols, "BTC");
let venue = selected("venue", exchanges, "coinbase");
let minutes = Number(selected("minutes", chartMinutes.map(String), "5"));
let kind = selected("style", chartTypes, "candle");
let view = selected("view", ["price", "depth", "impact", "router"], "price");
const store = new LiveStore();
const data = new MarketData(({ chartChanged }) => {
  changed = true;
  if (chartChanged) chartDirty = true;
});
const status = new Map();
const rejected = new Map();
const lastTrade = new Map();
const activeTrades = new Set();
const chart = attachPriceChart({
  params,
  store,
  data,
  showSheet,
  updateLink,
  message,
  getMarket: () => ({ venue, asset, minutes, view, kind }),
  changeStyle(next) {
    kind = next;
  },
  onManual() {
    if (activeSpan !== null) {
      setSpan(null);
      updateLink();
    }
  },
  onRelease() {
    chartDirty = true;
  },
  onPan: updateMode,
  render: renderPlot,
});
const { plot, replay } = chart;
const ladder = new BookView($("book"));
const depthChart = new DepthPlot($("depthChart"));
const order = new OrderSize(params.get("size"), () => {
  if (view === "impact") impact.render();
  if (view === "router") router.render();
  updateLink();
});
const impact = new ImpactView({ order, message, showSheet });
const pool = new DepthPool({
  onBook(source, book) {
    if (source === venue) updateBook(book);
  },
  onStatus(source, state) {
    if (source === venue && state !== "open") updateBook(null, state);
  },
});
const router = new RouterView({ order, pool, params, showSheet, message, updateLink });
let depthMarket, topQuote, bookStale = false;
let frozen = null,
  tapeDirty = true,
  chartDirty = true,
  changed = true;
const meter = new TradeMeter();
let messageTimer,
  chartFocused = false;

function message(text) {
  clearTimeout(messageTimer);
  $("message").hidden = false;
  $("message").textContent = text;
  messageTimer = setTimeout(() => ($("message").hidden = true), 3500);
}

let watchPage = Math.floor(symbols.indexOf(asset) / pageSize);
function refreshHistory() {
  data.refresh(venue, asset, minutes);
  chart.refreshComparison();
  if (data.history(venue, asset, minutes).failed) chartDirty = true;
  // Only load sparkline history for the active page and the selected quote.
  const visible = symbols.slice(watchPage * pageSize, (watchPage + 1) * pageSize);
  data.refreshSparklines(venue, [asset, ...visible]);
}

function showWatchPage(page) {
  watchPage = (page + pageCount) % pageCount;
  Array.from(all(".watch-button")).forEach((row, i) => {
    row.hidden = Math.floor(i / pageSize) !== watchPage;
  });
  setText($("pageLabel"), watchPage + 1 + " / " + pageCount);
  refreshHistory();
  renderWatchlist();
}

function updateBook(book, state) {
  if (book) {
    topQuote = { bid: book.bids[0][0], ask: book.asks[0][0] };
    ladder.update(book);
    renderVenues();
  } else {
    topQuote = null;
    ladder.status(state);
    changed = true;
  }
  depthChart.update(book, state);
  impact.update(book, state);
  updateBookAge();
}

function connectDepth() {
  const switched = depthMarket !== venue + asset;
  if (switched) {
    depthMarket = venue + asset;
    order.setAsset(asset);
    impact.setMarket(venue, asset);
    ladder.setMarket(venue, asset);
  }
  pool.sync(asset, view === "router" ? exchanges : [venue]);
  // Switching the selected venue in Router reuses its existing socket.
  if (switched) {
    const { book, state } = pool.snapshot()[venue];
    updateBook(book, state);
  }
  router.show(view === "router");
}

function syncMarket() {
  chart.syncMarket();
  depthChart.setAsset(asset);
  connectDepth();
  $("coin").innerHTML = mark(asset);
  $("symbol").innerHTML = asset + "<span>/USD</span>";
  $("origin").textContent = venues[venue];
  $("expandedSymbol").textContent = asset + "/USD";
  $("expandedVenue").textContent = venues[venue];
  $("watchOrigin").textContent = venues[venue] + " · 24h";
  $("tradeUnit").textContent = "Size (" + asset + ")";
  $("volumeTitle").textContent = "24h vol. (" + asset + ")";
  document.title = asset + "/USD · " + venues[venue] + " · Flux";
  for (const el of all("[data-asset]")) el.setAttribute("aria-pressed", el.dataset.asset === asset);
  for (const el of all("tr[data-venue]")) el.setAttribute("aria-current", el.dataset.venue === venue);
  for (const el of all("[data-minutes]"))
    el.setAttribute("aria-pressed", Number(el.dataset.minutes) === minutes);
  setSpan(null);
  showWatchPage(watchPage);
  chartDirty = true;
  changed = true;
  paint();
}

function select(next) {
  replay.close();
  if (next.asset && next.asset !== asset) freeze(false);
  asset = next.asset ?? asset;
  if (next.asset) watchPage = Math.floor(symbols.indexOf(asset) / pageSize);
  venue = next.venue ?? venue;
  minutes = next.minutes ?? minutes;
  syncMarket();
  updateLink();
}

function updateLink() {
  const query = new URLSearchParams({ asset, venue, minutes, style: kind });
  chart.writeParams(query);
  if (activeSpan) query.set("range", activeSpan);
  if (view !== "price") query.set("view", view);
  if (["router", "impact"].includes(view) && order.size) query.set("size", order.size);
  if (view === "router") router.writeParams(query);
  history.replaceState(null, "", "/?" + query);
}

function tick(market, ticker) {
  const key = marketKey(market, ticker);
  const current =
    activeTrades.has(key) && status.get(market) === "open" && !rejected.get(market)?.has(ticker);
  return data.observe(market, ticker, lastTrade.get(key), current);
}

// Cursor frames can run between incoming trades and the next batched paint.
// Keep the status tied to the price actually visible in the header.
let displayedQuote = {};
function updateMode(panned = plot.end != null) {
  const { fresh, cached, price, state } = displayedQuote;
  let mode = "Waiting";
  if (replay.active) mode = "Replay";
  else if (panned && $("depthChart").hidden) mode = "To latest";
  else if (fresh) mode = view === "depth" && bookStale ? "Stale" : "Live";
  else if (state === "offline") mode = "Offline";
  else if (cached) mode = "Cached";
  else if (price) mode = "Snapshot";
  else if (state === "retrying") mode = "Retrying";
  if ($("mode").textContent !== mode) {
    setText($("mode"), mode);
    $("follow").setAttribute("aria-label", mode + ". Return to latest price");
  }
  const indicator =
    panned || replay.active || mode === "Stale" ? "" : fresh ? "open" : state === "offline" ? "offline" : "retrying";
  if ($("follow").dataset.state !== indicator) $("follow").dataset.state = indicator;
  updateCandleClock();
}

// A live socket can still be showing the previous bucket on a quiet market.
// Only count down a candle we have actually observed.
function updateCandleClock() {
  const clock = $("candleClock");
  const start = plot.bars.at(-1)?.time;
  const age = Date.now() - start;
  const remaining = Math.ceil((minutes * 60_000 - age) / 1000);
  const active =
    view === "price" &&
    !replay.active &&
    ["candle", "heikin", "bar"].includes(kind) &&
    displayedQuote.fresh &&
    plot.end == null;
  const visible = Boolean(active && age >= 0 && remaining > 0);
  if (clock.hidden === visible) clock.hidden = !visible;
  if (!visible) return;
  const text =
    remaining >= 3600 && minutes === 1440
      ? Math.floor(remaining / 3600) + "h " + String(Math.floor(remaining / 60) % 60).padStart(2, "0") + "m"
      : String(Math.floor(remaining / 60)).padStart(2, "0") + ":" + String(remaining % 60).padStart(2, "0");
  if (clock.textContent !== text) {
    clock.dateTime = "PT" + remaining + "S";
    clock.textContent = text;
    clock.setAttribute(
      "aria-label",
      "Candle closes in " + remaining + (remaining === 1 ? " second" : " seconds"),
    );
  }
}

function renderPlot() {
  // A context action uses the price that was on screen when its menu opened.
  if (plot.pinnedTime != null) return;
  const frame = replay.current();
  const { snapshot, failed } = frame ? {} : data.history(venue, asset, minutes);
  const bars = frame?.bars ?? store.bars(venue, asset, minutes, snapshot);
  // A lone session candle can precede the initial history response.
  const ready = !!frame || bars.length > 1 || (bars.length === 1 && (snapshot != null || failed));
  $("placeholder").hidden = ready;
  if (!ready)
    setText(
      $("placeholder"),
      !failed ? "Loading market history…"
        : "History unavailable. " + (connected() ? "Waiting for trades…" : "No exchange connected. Retrying…"),
    );
  const retry = $("retryHistory");
  const busy = failed && data.refreshingHistory;
  const detail = chart.setBars(bars);
  let notice = snapshot && bars.length === 1 ? "One candle available" : detail;
  if (failed) notice = snapshot ? "History refresh delayed" : bars.length ? "Session only" : "No history";
  if (bars.some((bar) => bar.partial)) notice = "Partial candle · history gap";
  setText($("chartNotice"), busy ? "Refreshing history…" : notice);
  if (!failed && document.activeElement === retry) $("chart").focus({ preventScroll: true });
  retry.hidden = !failed;
  if (failed) {
    retry.setAttribute("aria-disabled", String(busy));
    const collected = snapshot ? "Last snapshot at " + utc(snapshot.asOf) + " UTC. " : "";
    retry.title = collected + "History retries automatically every 30 seconds while visible.";
  }
  updateMode();
}

function renderWatchlist() {
  const now = Date.now();
  for (const el of all(".watch-button")) {
    const ticker = el.dataset.asset;
    if (el.hidden && ticker !== asset) continue;
    const market = tick(venue, ticker);
    const { price, quote, cached, delta } = market;
    if (!el.hidden) {
      const history = data.history(venue, ticker, 15).snapshot;
      const label = el.querySelector(".quote b");
      setText(label, formatMarketPrice(price, ticker, "$"));
      markCached(label, cached);
      markChange(el.querySelector("output"), market);
      drawMini(el.querySelector(".mini"), history, delta, now);
    }
    if (ticker !== asset) continue;
    setText($("price"), dollars(price, "$"));
    markCached($("price"), cached);
    setText($("expandedPrice"), $("price").textContent);
    markCached($("expandedPrice"), cached);
    const state = rejected.get(venue)?.has(asset) ? "offline" : status.get(venue);
    displayedQuote = { fresh: market.fresh, cached, price, state };
    updateMode();
    markChange($("change"), market);
    setText($("high"), dollars(quote?.high));
    setText($("low"), dollars(quote?.low));
    const position = (price - quote?.low) / (quote?.high - quote?.low);
    const validRange = price > 0 && quote?.high > quote?.low && Number.isFinite(position);
    $("rangeTrack").classList.toggle("known", validRange);
    if (validRange)
      $("rangeTrack").style.setProperty("--position", Math.max(0, Math.min(1, position)) * 100 + "%");
    setText($("volume"), quote?.volume != null ? showVolume(quote.volume) + " " + asset : "—");
  }
}

function renderVenues() {
  const prices = [];
  const books = view === "router" ? pool.snapshot() : null;
  for (const row of all("#venueRows tr")) {
    const { price, quote: q, age, trade, cached } = tick(row.dataset.venue, asset);
    markCached(row.cells[1], cached);
    if (price != null && !cached) prices.push(price);
    const when = !trade
      ? "—"
      : age < 1
        ? "now"
        : age < 60
          ? Math.floor(age) + "s ago"
          : age < 3600
            ? Math.floor(age / 60) + "m ago"
            : Math.floor(age / 3600) + "h ago";
    const depth = books?.[row.dataset.venue]?.book;
    const top = depth
      ? { bid: depth.bids[0][0], ask: depth.asks[0][0] }
      : row.dataset.venue === venue && topQuote
        ? topQuote
        : q;
    const fields = [
      dollars(price),
      dollars(top?.bid),
      dollars(top?.ask),
      formatPriceGap(top?.ask, top?.bid, asset),
      q?.volume != null ? showVolume(q.volume) : "—",
      when,
    ];
    fields.forEach((v, i) => setText(row.cells[i + 1], v));
  }
  setText(
    $("gapTitle"),
    prices.length > 1
      ? formatPriceGap(Math.max(...prices), Math.min(...prices), asset, "$") + " last-price gap"
      : prices.length
        ? "One current price"
        : "Awaiting prices",
  );
}

function buildLists() {
  $("assets").innerHTML = symbols
    .map(
      (key) =>
        `<button class="watch-button" data-asset="${key}"><span class="coin">${mark(key)}</span><span><b>${assets[key]}</b>${assets[key].toUpperCase() === key ? "" : "<small>" + key + "</small>"}</span><svg class="mini" viewBox="0 0 90 34" preserveAspectRatio="none" aria-hidden="true"></svg><span class="quote"><b>—</b><output>—</output></span></button>`,
    )
    .join("");
  $("venueRows").innerHTML = exchanges
    .map(
      (key) =>
        `<tr data-venue="${key}"><td><button>${venueIcon(key)}${venues[key]}</button></td><td></td><td class="up"></td><td class="down"></td><td></td><td></td><td></td></tr>`,
    )
    .join("");
  $("prevPage").onclick = () => showWatchPage(watchPage - 1);
  $("nextPage").onclick = () => showWatchPage(watchPage + 1);
  for (const el of all(".watch-button")) el.onclick = () => select({ asset: el.dataset.asset });
  for (const el of all("#venueRows tr")) el.onclick = () => select({ venue: el.dataset.venue });
}

function tape(limit = 4096) {
  const key = $("filter").value;
  return frozen?.slice(0, limit) ?? store.recent(key === "all" ? null : key, asset, limit);
}

function freeze(enabled) {
  frozen = enabled ? tape() : null;
  const btn = $("pause");
  btn.setAttribute("aria-pressed", enabled);
  btn.innerHTML = icon(enabled ? "play" : "pause");
  btn.title = enabled ? "Resume trades" : "Freeze trade tape";
  btn.setAttribute("aria-label", btn.title);
  $("tapeTitle").textContent = enabled ? "Paused" : "Trade history";
  $("prints").scrollTop = 0;
  tapeDirty = true;
}

function createPrint(t) {
  const direction = t.side === "BUY" ? "up" : "down";
  const el = document.createElement("div");
  el.className = "print tape-cols";
  el.style.setProperty("--tint", "var(--" + direction + ")");
  const label = (t.side === "BUY" ? "Buy" : "Sell") + " at " + t.price + " USD";
  el.innerHTML = `<span title="${venues[t.venue]}">${venueIcon(t.venue)}<span class="exchange-name">${venues[t.venue]}</span></span><span class="${direction}" data-side="${t.side[0]}" role="img" aria-label="${label}" title="${label}">${dollars(t.price)}</span><span class="size" title="${t.size} ${asset}">${tradeSize(t.size)}</span><span>${utc(t.time)}</span>`;
  return el;
}

// The rings merge in receipt order. Filtering or resuming never reorders
// retained trade objects, so only new arrivals need a DOM insertion.
let previousRows = new Map();
let previousMax = 0;
function renderTape() {
  const rows = tape(80);
  const list = $("prints");
  const empty = rows.length === 0;
  for (const id of ["quickCapture", "capture", "save", "pause"]) {
    const button = $(id);
    if (button.disabled !== empty) button.disabled = empty;
  }
  if (empty) {
    previousRows.clear();
    previousMax = 0;
    list.innerHTML = connected()
      ? '<div class="empty">Waiting for ' + asset + " trades…</div>"
      : '<div class="empty">No exchange connected. Retrying…</div>';
    return;
  }
  if (!previousRows.size) list.replaceChildren();
  const max = Math.max(...rows.map((t) => t.size));
  const nextRows = new Map();
  let anchor = list.firstElementChild;
  for (const trade of rows) {
    const existing = previousRows.get(trade);
    const el = existing ?? createPrint(trade);
    if (existing) anchor = el.nextElementSibling;
    else list.insertBefore(el, anchor);
    if (!existing || previousMax !== max)
      el.style.setProperty("--ratio", ((trade.size / max) * 100).toFixed(2) + "%");
    nextRows.set(trade, el);
  }
  // Prune after insertion so a scrolled list never shrinks between ticks.
  for (const [trade, el] of previousRows) {
    if (!nextRows.has(trade)) el.remove();
  }
  previousRows = nextRows;
  previousMax = max;
}

function exportTrades(replay) {
  try {
    const trades = tape();
    if (replay) {
      const market = venues[$("filter").value] ?? "All venues";
      saveReplay(trades, "Live capture · " + asset + "/USD · " + market);
      location.assign("/lab.html#capture");
      return;
    }
    downloadCSV(tradesCSV(trades), "flux-" + asset.toLowerCase() + "-" + Date.now() + ".csv");
    message(whole.format(trades.length) + " trades exported");
  } catch (e) {
    message(e.message);
  }
}

function showSheet(title, body) {
  $("sheetTitle").textContent = title;
  $("sheetBody").innerHTML = body;
  $("sheet").showModal();
  fitSheetToKeyboard($("sheet"));
}

let refreshSheet;
function chooseMarket() {
  refreshSheet = openPicker({ showSheet, asset, venue, tick, select });
}

let activeSpan = null;
function setSpan(hours) {
  activeSpan = hours;
  for (const button of all("[data-span]")) {
    button.hidden = (minutes === 1440) !== Number(button.dataset.span) > 168;
    button.setAttribute("aria-pressed", Number(button.dataset.span) === hours);
  }
}
const spanInterval = (hours) =>
  hours <= 4 ? 1 : hours <= 12 ? 5 : hours <= 24 ? 15 : hours <= 168 ? 60 : 1440;
function changeSpan(hours) {
  const next = spanInterval(hours);
  if (next !== minutes) select({ minutes: next });
  else plot.reset();
  plot.count = (hours * 60) / minutes;
  setSpan(hours);
  updateLink();
  plot.redraw();
}

function changeView(next) {
  view = next;
  chart.closeMenu();
  if (view !== "price") {
    replay.close();
    plot.cancelDrawing();
  }
  chart.refreshComparison();
  updateCandleClock();
  $("stage").classList.toggle("depth-mode", view !== "price");
  $("depthChart").hidden = view !== "depth";
  $("chart").hidden = view !== "price";
  $("follow").hidden = view === "impact" || view === "router";
  connectDepth();
  impact.show(view === "impact");
  for (const button of all("[data-view]")) button.setAttribute("aria-pressed", button.dataset.view === view);
  if (view === "price") {
    if (chartDirty) paint();
    else plot.redraw();
  }
}

function bindActions() {
  $("retryHistory").onclick = () => {
    if (data.refreshingHistory || !data.history(venue, asset, minutes).failed) return;
    data.refresh(venue, asset, minutes, 0);
    renderPlot();
  };
  const panels = [...all(".mobile-views button")];
  const compactPanels = matchMedia("(max-width: 555px)");
  const desk = document.querySelector(".desk");
  function activatePanel(tab) {
    desk.dataset.panel = tab.dataset.panel;
    for (const other of panels) other.setAttribute("aria-pressed", tab === other);
  }
  // Keep the visible phone panel in sync before a resize can hide a focused control.
  let focusedTab;
  for (const tab of panels) {
    const panel = $(tab.dataset.panel);
    panel.addEventListener("focusin", () => {
      if (!compactPanels.matches && !chartFocused) activatePanel(tab);
    });
    tab.onfocus = () => {
      focusedTab = tab;
    };
    tab.onblur = () => {
      if (compactPanels.matches) focusedTab = null;
    };
    tab.onclick = () => {
      activatePanel(tab);
      if (tab.dataset.panel === "tape") $("prints").scrollTop = 0;
    };
  }
  compactPanels.addEventListener("change", () => {
    if (compactPanels.matches || !focusedTab) return;
    const panel = $(focusedTab.dataset.panel);
    focusedTab = null;
    panel.querySelector("input:checked, button:enabled, select, [tabindex='0']")?.focus();
  });
  for (const btn of all("[data-view]")) {
    btn.onclick = () => {
      changeView(btn.dataset.view);
      updateLink();
    };
  }
  for (const btn of all("[data-span]")) btn.onclick = () => changeSpan(Number(btn.dataset.span));
  $("railAbout").onclick = () => $("about").click();
  $("venueStats").onclick = () => $("health").click();
  for (const el of all("[data-icon]")) el.innerHTML = icon(el.dataset.icon);
  for (const btn of all("[data-minutes]"))
    btn.onclick = () => select({ minutes: Number(btn.dataset.minutes) });
  $("plus").onclick = () => {
    plot.zoom(0.8);
  };
  $("minus").onclick = () => {
    plot.zoom(1.25);
  };
  $("follow").onclick = () => (replay.active ? replay.close() : $("reset").click());
  $("reset").onclick = () => {
    setSpan(null);
    plot.reset();
    updateLink();
  };
  $("expand").onclick = () => {
    chartFocused = $("stage").classList.toggle("expanded");
    const btn = $("expand");
    btn.innerHTML = icon(chartFocused ? "shrink" : "expand");
    btn.title = chartFocused ? "Exit expanded chart" : "Expand chart";
    btn.setAttribute("aria-label", btn.title);
    btn.setAttribute("aria-pressed", chartFocused);
    document.body.style.overflow = chartFocused ? "hidden" : "";
    for (const el of all("header, .overview, .intro, .mobile-views, .watch, .venues, .tape, .book, footer"))
      el.inert = chartFocused;
  };
  const drawToggle = $("drawToggle");
  matchMedia("(max-width: 655px)").addEventListener("change", ({ matches }) => {
    if (matches && drawToggle.getAttribute("aria-expanded") === "false" && plot.drawing) plot.cancelDrawing();
  });
  drawToggle.onclick = () => {
    const open = drawToggle.getAttribute("aria-expanded") !== "true";
    drawToggle.setAttribute("aria-expanded", String(open));
    if (!open && plot.drawing) plot.cancelDrawing();
  };
  document.addEventListener("keydown", (e) => {
    if (e.defaultPrevented || e.key !== "Escape" || $("sheet").open) return;
    if (chart.closeMenu(true)) return;
    if (drawToggle.offsetWidth && drawToggle.getAttribute("aria-expanded") === "true") {
      drawToggle.click();
      drawToggle.focus();
    } else if (replay.active) replay.close();
    else if (chartFocused) $("expand").click();
  });
  $("filter").onchange = () => {
    freeze(false);
    paint();
  };
  $("pause").onclick = () => {
    freeze(!frozen);
    paint();
  };
  $("save").onclick = () => exportTrades(false);
  $("quickCapture").onclick = $("capture").onclick = () => exportTrades(true);
  $("pair").onclick = chooseMarket;
  document.addEventListener("keydown", (event) => {
    if (
      event.key !== "/" ||
      event.metaKey ||
      event.ctrlKey ||
      event.altKey ||
      $("sheet").open ||
      chartFocused
    )
      return;
    if (event.target.closest("input,select,textarea,[contenteditable]")) return;
    event.preventDefault();
    chooseMarket();
    $("sheet").querySelector("input")?.focus();
  });
  $("sharing").onclick = async () => {
    const simulation = view === "impact" || view === "router";
    if (simulation) {
      if (view === "router" && (!router.fees || !router.enabled)) {
        $("routeFees").click();
        return;
      }
      if (!order.size) {
        $(view === "router" ? "routeSize" : "impactSize").focus();
        return message("Enter a valid size to share this market");
      }
      if (view === "router" && !router.delays) {
        $("routeLatency").click();
        return;
      }
      updateLink();
    }
    try {
      await navigator.clipboard.writeText(location.href);
      message(simulation || replay.active ? "Link copied · Opens current market data" : "Market link copied");
    } catch {
      showSheet(
        "Share market",
        '<p>Select and copy this market link.</p><input readonly style="width:100%">',
      );
      const input = $("sheetBody").querySelector("input");
      input.value = location.href;
      input.select();
    }
  };
  $("health").onclick = $("telemetry").onclick = () => {
    refreshSheet = openFeedView({
      showSheet,
      store,
      status,
      rejected,
      quoteTime: () => data.quoteAsOf(venue, asset),
      choose(next) {
        $("sheet").close();
        select(next);
      },
    });
  };
  $("sheet").onclose = () => {
    refreshSheet = null;
    if (location.hash === "#fees") history.replaceState(null, "", location.pathname + location.search);
    $("sheetBody").replaceChildren();
  };
  $("close").onclick = () => $("sheet").close();
  $("sheet").onclick = (e) => {
    if (
      e.target === $("sheet") &&
      (e.target.getBoundingClientRect().left > e.clientX ||
        e.target.getBoundingClientRect().right < e.clientX ||
        e.target.getBoundingClientRect().top > e.clientY ||
        e.target.getBoundingClientRect().bottom < e.clientY)
    )
      $("sheet").close();
  };
  $("help").onclick = () =>
    showSheet(
      "Chart controls",
      "<p><strong>Inspect.</strong> Point at a candle or tap it. With the chart focused, use ← and → to step through candles. Home goes to the start of the loaded history. End returns to the latest candle.</p>" +
        "<p><strong>Candle actions.</strong> Right-click a candle, press Enter or Shift+F10, or tap a candle and open the three dots. Replay from that point, mark the close or anchor VWAP there. Choose All bars under Indicators to remove the anchor.</p>" +
        "<p><strong>Navigate.</strong> Drag to pan. Use + and − in settings, or hold Shift and scroll to zoom around the pointer. Double-click to reset. All times are UTC.</p>" +
        "<p><strong>Range stats.</strong> Open the bar chart beside the time ranges or choose Range stats in settings. See the largest drop between candle closes and replay it from its peak.</p>" +
        "<p><strong>Draw.</strong> On phones, open the pen. Choose a tool and tap to place points. With a keyboard, move with the arrows, press Enter to place each point or Esc to cancel. The magnet snaps to candle prices. Drag to edit or press Delete to remove. Drawings stay in this browser for each market when storage is available.</p>" +
        "<p><strong>Compare.</strong> Spread shows peer closes in basis points relative to the selected exchange. Only matching candle times are compared. Closes may come from different instants.</p>" +
        "<p><strong>Replay.</strong> Step through a frozen copy of the loaded candles. The ticker, book and tape stay live. Exit replay to resume chart updates. Shared links open live.</p>" +
        "<p><strong>Settings.</strong> Choose a scale, save an image or export the visible candles and studies as CSV. Indicators use the original prices, even on Heikin-Ashi.</p>",
    );
  $("about").onclick = () =>
    showSheet(
      "About Flux",
      "<p>Flux shows spot trades in US dollars. Choose an exchange to change the chart. The tape combines all venues unless you filter it. Depth shows the visible levels of the selected exchange only. It can reset when the connection drops. Green marks buyer-initiated trades and red marks seller-initiated trades.</p><p>Pause the tape to hold a sample. Replay or download up to 4,096 trades from this tab. Your CSV stays in the browser. Replay opens a synthetic example when you launch it from the navigation.</p><p>This site uses public exchange sockets and cached snapshots. Prices can be delayed. Gaps can occur during reconnects and at the boundary between snapshots and live trades.</p><p><a href='/pipeline.html'>Start a three-minute Kafka run</a> to watch the backend process a separate stream of public trades. Benchmarks and the crash test are recordings. Router and Market impact are simulations, and no order is ever sent. <a href='https://github.com/obro79/Flux' target='_blank' rel='noreferrer'>View Flux on GitHub</a></p>",
    );
}

function onTrade(trade) {
  // Even a replayed print proves the subscription has recovered. It cannot
  // refresh the last price or increase the accepted count.
  const failed = rejected.get(trade.venue);
  if (failed?.delete(trade.asset)) {
    if (!failed.size) rejected.delete(trade.venue);
    updateHealth();
  }
  if (store.add(trade) !== "new") return;
  meter.add();
  const key = marketKey(trade.venue, trade.asset);
  if (!lastTrade.has(key) || lastTrade.get(key).time <= trade.time) {
    lastTrade.set(key, trade);
    activeTrades.add(key);
  }
  changed = true;
  if (trade.asset !== asset) return;
  if (!replay.active && (venue === trade.venue || chart.comparing())) chartDirty = true;
  if (!frozen && ($("filter").value === "all" || $("filter").value === trade.venue)) tapeDirty = true;
}

function onStatus(key, state) {
  for (const symbol of symbols) activeTrades.delete(marketKey(key, symbol));
  rejected.delete(key);
  status.set(key, state);
  updateHealth();
}

function onSubscriptionError(key, symbol) {
  activeTrades.delete(marketKey(key, symbol));
  if (!rejected.has(key)) rejected.set(key, new Set());
  rejected.get(key).add(symbol);
  updateHealth();
}

const connected = () => [...status.values()].includes("open");

function updateHealth() {
  const n = [...status.values()].filter((v) => v === "open").length;
  $("health").dataset.state = rejected.size
    ? "partial"
    : n === 4
      ? "open"
      : !navigator.onLine
        ? "offline"
        : "retrying";
  setText($("connection"), !navigator.onLine ? "Offline" : rejected.size ? "Partial" : n + "/4 feeds");
  changed = true;
  // The empty tape and chart say whether anything is connected.
  if (!store.recent(null, asset, 1).length) tapeDirty = chartDirty = true;
}

function paint() {
  if (document.hidden) return;
  if (view === "router") router.refresh();
  if (changed) {
    const { total, rate } = meter.read();
    setText($("total"), whole.format(total) + (total === 1 ? " trade" : " trades"));
    setText($("rate"), (rate == null || !connected() ? "—" : rate.toFixed(1)) + " trades/s");
    renderWatchlist();
    renderVenues();
    changed = false;
  }
  if (chartDirty && !$("chart").hidden) {
    renderPlot();
    chartDirty = false;
  }
  if (tapeDirty) {
    renderTape();
    tapeDirty = false;
  }
}

// Dashes and "Retrying" do not say that the page has nothing to show. After a
// few seconds without any price, say so and point at the recorded pages.
let silentSince = Date.now();
function updateIntro(now) {
  const heard = data.quoteTime || meter.read().total;
  if (displayedQuote.price != null || topQuote || (connected() && heard)) silentSince = now;
  const silent = now - silentSince > 8000;
  if ($("introSilent").hidden === silent) $("introSilent").hidden = !silent;
  if ($("introText").hidden !== silent) $("introText").hidden = silent;
}

// The levels stay on screen after an exchange goes quiet, but not as "Live".
// The router stops using a book at the same age.
function updateBookAge() {
  const stale = Boolean(topQuote) && pool.snapshot()[venue]?.state === "stale";
  if (stale === bookStale) return;
  bookStale = stale;
  ladder.age(stale);
  impact.age(stale);
  updateMode();
}

function pulse() {
  const now = Date.now();
  if (document.hidden) return;
  updateBookAge();
  updateIntro(now);
  setText($("now"), utc(now) + " UTC");
  if ($("sheet").open) refreshSheet?.();
  changed = true;
}

function refresh() {
  if (document.hidden) return;
  data.refreshQuotes();
  refreshHistory();
}

buildLists();
bindActions();
pulse();
syncMarket();
const requestedSpan = Number(params.get("range"));
if (
  spanInterval(requestedSpan) === minutes &&
  [...all("[data-span]")].some((b) => Number(b.dataset.span) === requestedSpan)
)
  changeSpan(requestedSpan);
if (view !== "price") changeView(view);
if (view === "router" && initialPanel === "#fees") $("routeFees").click();
data.refreshQuotes();
const listeners = {
  onStatus,
  onTrade,
  onSubscriptionError,
  onTicker(ticker) {
    if (data.recordTicker(ticker)) changed = true;
  },
};
let stop = subscribeTrades(listeners);
setInterval(paint, 280);
setInterval(pulse, 1000);
setInterval(refresh, 30000);
window.addEventListener("pagehide", () => {
  stop();
  pool.stop();
  router.show(false);
  impact.update(null);
  depthMarket = null;
});
window.addEventListener("pageshow", (e) => {
  if (e.persisted) {
    connectDepth();
    stop = subscribeTrades(listeners);
    refresh();
  }
});
document.addEventListener("visibilitychange", () => {
  if (!document.hidden) {
    changed = chartDirty = tapeDirty = true;
    paint();
    if (Date.now() - data.quoteTime > 30000) data.refreshQuotes();
    refreshHistory();
  }
});
