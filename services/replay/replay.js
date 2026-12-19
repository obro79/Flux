"use strict";
const $ = (id) => document.getElementById(id);
const originalReport = JSON.parse($("data").textContent);
const { evidence, example: exampleCSV, check: checkExample } = originalReport;
let { markets, sample, grace } = originalReport;
let sourceName = sample ? "Synthetic data" : "CSV replay";
let exampleLoaded = false;
const paths = {
  compare: "M8 4H3v16h5M16 4h5v16h-5M12 2v20M5 8h3m8 7h3",
  bars: "M6 2v4m0 8v7M3.5 6h5v8h-5zM17 2v8m0 8v4m-2.5-12h5v8h-5z",
  line: "M2 18l6-8 5 3 8-9M16 4h5v5",
  speed: "M3 18a10 10 0 1 1 18 0H3zm9-4 5-6M6 12h1m5-6v1",
  nodes: "M2 9h6v6H2zm14-6h6v6h-6zm0 12h6v6h-6zM8 12h4V6h4m-4 6v6h4",
  file: "M5 3h9l5 5v13H5zM14 3v6h5M8 13h8m-8 4h5",
  code: "M7 6l-6 6 6 6m10-12 6 6-6 6m-3-15-4 18",
  download: "M12 2v13m-5-5 5 5 5-5M4 15v5h16v-5",
  down: "M6 9l6 6 6-6",
  arrow: "M4 12h16m-6-6 6 6-6 6",
  prev: "M15 5l-7 7 7 7",
  next: "M9 5l7 7-7 7",
  fork: "M3 12h7V4h11m-11 8v8h11",
  play: "M6 4l13 8-13 8z",
  pause: "M8 5v14m8-14v14",
  step: "M5 5l10 7L5 19zM19 5v14",
  restart: "M4 4v6h6M4 10a8 8 0 1 1 1 7",
  close: "M5 5l14 14M19 5 5 19",
};
function icon(name) {
  return (
    '<svg aria-hidden="true" viewBox="0 0 24 24"><path d="' +
    paths[name] +
    '" ' +
    (name === "play" ? 'style="fill:currentColor"' : name === "pause" ? 'style="stroke-width:4"' : "") +
    "/></svg>"
  );
}
document.querySelectorAll("[data-icon]").forEach((el) => (el.innerHTML = icon(el.dataset.icon)));
const { format, compact, tapeSize } = FluxPrecision;
const clock = (t) => (t ? t.slice(11, -1) : "—");
const label = (tag, value, cls = "") => {
  const el = document.createElement(tag);
  el.textContent = value;
  el.className = cls;
  return el;
};
let market,
  events,
  index,
  candles = [],
  rejected = [],
  showRejected = false,
  playing = false,
  showVWAP = true;
let line = false,
  timer,
  digits,
  minutes,
  series,
  interval = 1,
  originals = new Map(),
  counts = [];
const types = ["accepted", "duplicate", "late", "invalid"];
const fmtPrice = (value) => FluxPrecision.price(value, digits);
function toggleGroup(id, chosen) {
  [...$(id).children].forEach((btn, i) => btn.setAttribute("aria-pressed", i === chosen));
}
function loadMarket(n) {
  pause();
  market = markets[n];
  events = market.events;
  $("product").textContent = market.product;
  $("venue").textContent = market.exchange;
  $("source").textContent = sourceName;
  $("source").title = sourceName;
  const [asset, quote] = market.product.split("-");
  $("priceHeading").textContent = quote && quote.length <= 5 ? "Price (" + quote + ")" : "Price";
  $("sizeHeading").textContent = asset.length <= 5 ? "Size (" + asset + ")" : "Size";
  $("market").title = market.product + " · " + market.exchange;
  $("sizeHeading").title = "Bars show trade size relative to the largest trade in the displayed tape.";
  $("foot").textContent =
    "Event-time candles · " +
    grace +
    "s grace · " +
    (sample ? "Seeded sample" : exampleLoaded ? "Synthetic example" : "Local CSV");
  $("asset").style.background =
    market.product === "BTC-USD" ? "#f29924" : market.product === "ETH-USD" ? "#696fe5" : "#367764";
  $("asset").textContent = market.product[0].toUpperCase();
  if (market.product === "BTC-USD")
    $("asset").innerHTML =
      '<svg viewBox="0 0 24 24" fill="white" aria-hidden="true"><g transform="rotate(13 12 12)"><path d="M5 4h10q5 0 5 4 0 3-3 3.7 4 .6 4 4.1 0 4.2-6 4.2H5v-2h2V6H5zm6 2.4v4.1h3q2 0 2-2t-2.5-2.1zm0 6.4v4.7h3q3 0 3-2.3t-3.3-2.4z" fill-rule="evenodd"/><path stroke="white" stroke-width="1.8" d="M10 1v4m4-4v4m-4 14v4m4-4v4"/></g></svg>';
  rejected = [];
  counts = [];
  const total = { accepted: 0, duplicate: 0, late: 0, invalid: 0 };
  minutes = FluxSeries.build(events, 1);
  series = interval === 1 ? minutes : FluxSeries.build(events, interval);
  originals = new Map();
  events.forEach((e, i) => {
    total[e.status]++;
    const previous = counts.at(-1);
    counts.push({
      ...total,
      indicators: e.indicators ?? previous?.indicators,
      digits: FluxPrecision.priceDigits(e.status === "invalid" ? null : e.price, previous?.digits),
    });
    if (e.projection === "new") originals.set(e.time.slice(0, 16) + ":" + e.id, i);
    if (!e.candle) rejected.push(i);
  });
  $("download").disabled = !minutes.all.length;
  $("seek").max = events.length - 1;
  $("seek").disabled = events.length < 2;
  $("jump").disabled = !rejected.length;
  $("play").disabled = events.length < 2;
  $("ticks").replaceChildren();
  const step = Math.max(1, Math.ceil(rejected.length / 200));
  for (let j = 0; j < rejected.length; j += step) {
    const i = rejected[j],
      mark = label("span", "", events[i].status);
    mark.style.left = (100 * i) / Math.max(1, events.length - 1) + "%";
    $("ticks").append(mark);
  }
  showRejected = false;
  toggleGroup("filters", 0);
  seek(sample ? (rejected.find((i) => i >= events.length * 0.76) ?? events.length - 1) : events.length - 1);
}
function drawIndicators() {
  if ($("indicators").hidden) return;
  const values = counts[index]?.indicators || {};
  const names = {
    sma_5: "SMA 5",
    ema_12: "EMA 12",
    rsi_14: "RSI 14",
    volatility_20: "Volatility 20",
    macd: "MACD",
    macd_signal: "Signal",
    macd_histogram: "Histogram",
    bb_lower_20: "Lower band",
    bb_middle_20: "Mid band",
    bb_upper_20: "Upper band",
  };
  $("values").replaceChildren(
    ...Object.entries(names).map(([key, title]) => {
      const item = label("div", ""),
        v = values[key];
      const rendered =
        key === "volatility_20" && v != null
          ? format(v * 100, 4) + "%"
          : format(v, key === "rsi_14" ? 2 : digits);
      item.append(label("span", title, "sub"), label("strong", rendered));
      return item;
    }),
  );
}
$("signals").onclick = () => {
  $("indicators").hidden = !$("indicators").hidden;
  $("signals").setAttribute("aria-expanded", !$("indicators").hidden);
  drawIndicators();
};
function seek(i) {
  index = Math.max(0, Math.min(i, events.length - 1));
  digits = counts[index].digits || 2;
  candles = series.at(index);
  const last = candles.at(-1);
  $("price").textContent = (last && market.product.endsWith("-USD") ? "$" : "") + fmtPrice(last?.close);
  const open = series.openAt(index);
  const delta = last ? (last.close / open - 1) * 100 : null;
  $("change").textContent = FluxPrecision.change(delta);
  $("change").className = !delta ? "" : delta > 0 ? "up" : "down";
  for (const type of types) $(type).textContent = format(counts[index][type]);
  $("position").replaceChildren(label("b", format(index + 1)), " / " + format(events.length));
  $("seek").value = index;
  $("seek").setAttribute("aria-valuetext", index + 1 + " of " + events.length + ", " + events[index].status);
  $("seek").style.setProperty("--progress", (100 * index) / Math.max(events.length - 1, 1) + "%");
  $("next").disabled = index === events.length - 1;
  const e = events[index];
  const date = e.time || last?.timestamp;
  $("date").textContent = date ? date.slice(0, 10) + " · UTC" : "UTC";
  $("lineNumber").textContent = "Trade · line " + e.row;
  $("lag").textContent = e.time ? lagLabel(e) : "—";
  $("tradeID").textContent = e.id ? "#" + e.id : "Row " + e.row;
  $("tradeID").title = "CSV line " + e.row + " · " + e.id;
  $("eventTime").textContent = clock(e.time);
  $("arrival").textContent = clock(e.arrival);
  $("decision").dataset.status = e.status;
  $("inspectDeadline").hidden = e.status === "invalid";
  $("status").className = e.status;
  $("status").textContent = e.status;
  const minute = e.time.slice(11, 16);
  $("why").textContent =
    e.status === "duplicate"
      ? "This trade ID already counted toward the " + minute + " candle. Volume stays unchanged."
      : e.status === "late"
        ? "The " + minute + " candle had closed after its " + grace + "s grace period. This row was excluded."
        : e.status === "invalid"
          ? "Row " + e.row + " was excluded. " + e.detail
          : "The " +
            minute +
            " candle now contains " +
            e.candle.trades +
            " unique " +
            (e.candle.trades === 1 ? "trade" : "trades") +
            " at a VWAP of " +
            fmtPrice(e.candle.vwap) +
            ".";
  // Long values can be shortened in the fixed-width tape. The selected
  // arrival still exposes the full parsed operands on touch screens.
  if (
    e.status !== "invalid" &&
    (Number(fmtPrice(e.price).replaceAll(",", "")) !== e.price ||
      Number(tapeSize(e.size).replaceAll(",", "")) !== e.size)
  ) {
    $("why").append(" The fill was " + e.size + " at " + e.price + ".");
  }
  showOriginal(e);
  renderTape();
  drawIndicators();
  draw();
}
function lagLabel(e) {
  const us = arrivalLagMicros(e);
  if (us < 1000 && us > 0) return us + " µs";
  return us < 1e6 ? format(us / 1000, us % 1000 ? 3 : 0) + " ms" : format(us / 1e6, us % 1e6 ? 3 : 0) + " s";
}

function showOriginal(event) {
  const button = $("originalTrade");
  button.hidden = true;
  const firstIndex = originals.get(event.time.slice(0, 16) + ":" + event.id);
  if (firstIndex == null || firstIndex >= index || event.status === "invalid") return;
  const first = events[firstIndex];
  if (event.projection === "conflict") {
    const changes = ["price", "size", "side", "time"]
      .filter((key) => first[key] !== event[key])
      .map((key) => key + " " + first[key] + " → " + event[key]);
    $("why").textContent = "ID conflict. " + changes.join(", ") + ". Indicators kept the first version.";
    $("status").textContent = event.status + " · conflict";
  } else if (event.status === "late") {
    $("why").textContent += " The trade ID was also a repeat.";
  }
  button.hidden = false;
  button.textContent = "View first arrival · line " + format(first.row);
  button.onclick = () => {
    pause();
    seek(firstIndex);
    $("seek").focus({ preventScroll: true });
  };
}

function renderTape() {
  const tape = $("tape"),
    rows = [];
  for (let i = index; i >= 0 && rows.length < 80; i--) {
    const e = events[i];
    if (showRejected && e.candle) continue;
    const row = label("button", "", "row" + (i === index ? " selected" : ""));
    const conflict = e.projection === "conflict";
    row.setAttribute("aria-current", i === index ? "true" : "false");
    row.setAttribute(
      "aria-label",
      "Line " +
        e.row +
        ", " +
        clock(e.time) +
        ", " +
        e.side +
        " " +
        e.size +
        " at " +
        e.price +
        ", " +
        e.status +
        (conflict ? ", ID conflict" : ""),
    );
    row.append(
      label("span", clock(e.time).slice(0, 8)),
      label("span", fmtPrice(e.price), e.side === "BUY" ? "up" : e.side === "SELL" ? "down" : ""),
      label("span", tapeSize(e.size)),
      label("span", conflict ? "Conflict" : e.status, conflict ? "invalid" : e.status),
    );
    row.title =
      "Inspect line " +
      e.row +
      " · " +
      e.id +
      " · " +
      e.side +
      " " +
      (e.size ?? "—") +
      " at " +
      (e.price ?? "—");
    row.dataset.side = ["BUY", "SELL"].includes(e.side) ? e.side : "";
    row.sizeValue = e.size || 0;
    row.onclick = () => {
      pause();
      seek(i);
      $("tape").firstElementChild.focus({ preventScroll: true });
    };
    rows.push(row);
  }
  const biggest = Math.max(0, ...rows.map((r) => r.sizeValue));
  if (biggest)
    for (const row of rows) row.style.setProperty("--size", Math.max(0, row.sizeValue / biggest) * 100 + "%");
  if (!rows.length) rows.push(label("div", "No rejected trades at this position.", "empty"));
  tape.replaceChildren(...rows);
  tape.scrollTop = 0;
}
const priceChart = createPriceChart({
  canvas: $("chart"),
  tip: $("tip"),
  readout: $("readout"),
  fmtPrice,
  format,
  compact,
  onSelect: (i) => {
    pause();
    seek(i);
  },
});
// The hosted capture can supply an arrival-ordered series without changing candle exports.
let tickView = null;
function draw() {
  const ticks = tickView?.(events, index);
  if (ticks) priceChart.update({ candles: ticks, digits, ticks: true, line: true, selected: events[index] });
  else priceChart.update({ candles, digits, line, showVWAP, interval, selected: events[index] });
}

$("intervals").onclick = (event) => {
  const button = event.target.closest("button");
  if (!button) return;
  interval = Number(button.dataset.minutes);
  toggleGroup("intervals", [1, 5, 15, 60].indexOf(interval));
  series = interval === 1 ? minutes : FluxSeries.build(events, interval);
  candles = series.at(index);
  draw();
};
function pause() {
  playing = false;
  clearInterval(timer);
  $("play").firstElementChild.innerHTML = icon("play");
  $("play").setAttribute("aria-label", "Play");
}
function play() {
  if (playing) {
    pause();
    return;
  }
  if (index === events.length - 1) seek(0);
  playing = true;
  $("play").firstElementChild.innerHTML = icon("pause");
  $("play").setAttribute("aria-label", "Pause");
  timer = setInterval(() => {
    seek(index + Number($("speed").value));
    if (index >= events.length - 1) pause();
  }, 125);
}
// Playback replaces the tape every 125 ms. Stop before a row under the
// pointer or keyboard focus disappears, including while dragging the scrollbar.
for (const type of ["wheel", "pointerdown", "focusin"]) {
  $("tape").addEventListener(type, () => {
    if (playing) pause();
  }, { passive: true });
}
$("play").onclick = play;
$("restart").onclick = () => {
  pause();
  seek(0);
};
$("next").onclick = () => {
  pause();
  seek(index + 1);
};
$("seek").oninput = (e) => {
  pause();
  seek(Number(e.target.value));
};
$("jump").onclick = () => {
  pause();
  seek(rejected.find((i) => i > index) ?? rejected[0]);
};
$("filters").onclick = (e) => {
  const b = e.target.closest("button");
  if (!b) return;
  showRejected = b === $("filters").lastElementChild;
  toggleGroup("filters", +showRejected);
  renderTape();
};
$("graphType").onclick = (e) => {
  const b = e.target.closest("button");
  if (!b) return;
  line = b === $("graphType").lastElementChild;
  toggleGroup("graphType", +line);
  draw();
};
$("vwap").onclick = () => {
  showVWAP = !showVWAP;
  $("vwap").setAttribute("aria-pressed", showVWAP);
  draw();
};
document.onkeydown = (e) => {
  if (
    $("replay").hidden ||
    $("csv").open ||
    $("deadlineDialog").open ||
    e.metaKey ||
    e.ctrlKey ||
    e.altKey ||
    e.target.matches("select,input,a,canvas") ||
    (e.target.matches("button") && e.code === "Space")
  )
    return;
  if (e.code === "Space") {
    e.preventDefault();
    play();
  }
  if (e.key === "ArrowLeft" || e.key === "ArrowRight") {
    pause();
    seek(index + (e.key === "ArrowLeft" ? -1 : 1));
  }
};
function save(name, content, mime = "text/csv") {
  const link = document.createElement("a");
  link.href = URL.createObjectURL(new Blob([content], { type: mime }));
  link.download = name;
  link.click();
  setTimeout(() => URL.revokeObjectURL(link.href), 1000);
}
$("download").onclick = () => {
  const keys = ["timestamp", "open", "high", "low", "close", "volume", "trades", "vwap"];
  const rows = minutes.all.map((c) => [market.exchange, market.product, ...keys.map((k) => c[k])]);
  save("flux-candles.csv", FluxCSV.encode([["exchange", "product_id", ...keys], ...rows]));
};
$("saveResults").onclick = () =>
  save("flux-results.json", JSON.stringify(evidence, null, 2), "application/json");
const pages = [...document.querySelectorAll("[data-page]")];
for (const btn of pages)
  btn.onclick = () => {
    pause();
    for (const b of pages) {
      $(b.dataset.page).hidden = b !== btn;
      if (b === btn) b.setAttribute("aria-current", "page");
      else b.removeAttribute("aria-current");
    }
    window.scrollTo(0, 0);
    $("source").hidden = btn.dataset.page !== "replay";
    if (btn.dataset.page === "replay") draw();
    if (btn.dataset.page === "audit") audit.refresh();
  };
