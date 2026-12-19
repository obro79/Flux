import { attachChartControls, displaySettings, writeDisplayParams } from "./chart-controls.mjs";
import { attachCandleActions } from "./chart-candle.mjs";
import { saveChartCSV, saveChartImage } from "./chart-export.mjs";
import { attachIndicators } from "./chart-indicator-panel.mjs";
import { attachBarReplay } from "./chart-replay.mjs";
import { showRangeStats } from "./chart-range-sheet.mjs";
import { attachDrawing } from "./drawing.mjs";
import { venues } from "./marks.mjs";
import { PricePlot } from "./plot.mjs";

const $ = (id) => document.getElementById(id);
const exchanges = Object.keys(venues);

// Keeps a frozen playhead independent from the live market, tape and order book.
export function attachPriceChart({
  params,
  store,
  data,
  showSheet,
  getMarket,
  changeStyle,
  updateLink,
  render,
  onPan,
  onManual,
  onRelease,
  message,
}) {
  const stage = $("stage");
  const settings = displaySettings(params);
  const plot = new PricePlot($("chart"), {
    legend: $("readout"),
    range: $("range"),
    nav: $("chartNav"),
    onPan,
    onManual() {
      replay.pause();
      onManual();
    },
  });
  const setDrawingMarket = attachDrawing(plot, $("drawingTools"), message);
  const indicators = attachIndicators({
    panel: $("studyPanel"),
    trigger: $("studies"),
    params,
    asset: getMarket().asset,
    getMinutes: () => getMarket().minutes,
    onChange: settingsChanged,
  });
  const { enabled, periods } = indicators;
  const comparing = () => enabled.has("spread");

  function peers() {
    const { asset, venue, minutes } = getMarket();
    const otherBars = {};
    const loading = [],
      failed = [];
    for (const id of exchanges) {
      if (id === venue) continue;
      const history = data.history(id, asset, minutes);
      otherBars[id] = store.bars(id, asset, minutes, history.snapshot);
      if (history.failed) failed.push(id);
      if (!history.snapshot && data.historyPending(id, asset, minutes)) loading.push(id);
    }
    return { otherBars, loading, failed };
  }

  function refreshComparison() {
    const { asset, minutes, view } = getMarket();
    const active = comparing() && view === "price" && !replay.active;
    data.compare(active ? exchanges : [], asset, minutes);
  }

  function settingsChanged() {
    refreshComparison();
    updateLink();
    render();
  }

  // The series passed to the plot are independent copies. Keep exactly
  // those observations for replay, even if a tick arrives behind a menu.
  function chartSnapshot() {
    const { asset, venue, minutes } = getMarket();
    const bars = plot.rawBars ?? [];
    const otherBars = plot.comparisonBars ?? peers().otherBars;
    return { asset, venue, minutes, bars, otherBars, startTime: plot.end };
  }

  let previousFrame = null;
  const replay = attachBarReplay({
    root: $("replayStrip"),
    trigger: $("barReplay"),
    message,
    getSnapshot() {
      if (plot.loading?.length) message("Replay includes only the exchange prices loaded so far.");
      return chartSnapshot();
    },
    onChange() {
      const frame = replay.current();
      if (frame === previousFrame) return;
      if (Boolean(frame) !== Boolean(previousFrame)) {
        plot.cancelDrawing();
        stage.toggleAttribute("data-replay", replay.active);
        refreshComparison();
      }
      previousFrame = frame;
      plot.cursor = plot.end = null;
      render();
    },
  });

  const candle = attachCandleActions({ root: stage, plot, replay, indicators, message, onRelease });

  function showRange() {
    replay.pause();
    plot.draw();
    const selection = plot.visibleData();
    if (!selection) return message("Waiting for market prices");
    const snapshot = replay.active ? null : chartSnapshot();
    showRangeStats(selection, showSheet, (time) => replay.fromTime(time, snapshot));
  }
  $("rangeStats").onclick = showRange;

  function download(asCSV) {
    replay.pause();
    plot.draw();
    const selection = plot.visibleData();
    if (!selection) return message("Waiting for market prices");
    try {
      if (asCSV) saveChartCSV(selection);
      else saveChartImage(plot.canvas, selection);
    } catch {
      message("Chart download failed. Check your browser’s download settings.");
    }
  }

  const controls = attachChartControls({
    root: stage,
    settings,
    onChange: settingsChanged,
    download,
    showRange,
    changeStyle(kind) {
      changeStyle(kind);
      controls.syncStyle(kind);
      updateLink();
      render();
    },
    reset: () => $("reset").click(),
    zoom: (factor) => plot.zoom(factor),
    help: () => $("help").click(),
  });
  $("spreadToggle").onclick = () => indicators.setPane(comparing() ? null : "spread");
  plot.canvas.addEventListener("pointerdown", () => replay.pause(), true);
  plot.canvas.addEventListener(
    "keydown",
    (event) => {
      if (event.key === "Escape" && replay.active) {
        event.preventDefault();
        replay.close();
      } else if (!event.metaKey && !event.ctrlKey && !event.altKey) replay.pause();
    },
    true,
  );
  $("drawingTools").addEventListener("click", () => replay.pause(), true);

  let currentMarket;
  function syncMarket() {
    const { asset, venue, kind, minutes } = getMarket();
    const key = [venue, asset, minutes].join("-");
    if (currentMarket && currentMarket !== key) indicators.setVwapStart(null, false);
    currentMarket = key;
    closeMenu();
    plot.setAsset(asset);
    setDrawingMarket(venue, asset);
    indicators.setAsset(asset);
    controls.syncStyle(kind);
    plot.canvas.setAttribute("aria-label", `${minutes}m ${asset} against USD on ${venues[venue]}`);
    plot.reset();
  }
  function setBars(bars) {
    const { venue, minutes, kind } = getMarket();
    const frame = replay.current();
    const comparison = !comparing() ? {} : frame ? { otherBars: frame.otherBars } : peers();
    const { vwapStart } = indicators;
    plot.set(bars, minutes, kind, enabled, {
      periods,
      vwapStart,
      settings,
      venue,
      replay: !!frame,
      ...comparison,
    });
    $("candleToggle").hidden = bars.length === 0;
    stage.toggleAttribute("data-pane", !!plot.pane);
    $("spreadToggle").setAttribute("aria-pressed", comparing());
    $("studies").toggleAttribute("data-active", enabled.size !== 1 || !enabled.has("volume"));
    if (vwapStart != null && bars.length && !bars.some((bar) => bar.time === vwapStart)) {
      return frame && vwapStart > bars.at(-1).time ? "VWAP starts later" : "VWAP anchor unavailable";
    }
    if (comparison.loading?.length) return "Loading exchange history…";
    if (comparison.failed?.length) return "Exchange history delayed";
    return "";
  }
  function closeMenu(restore = false) {
    if (candle.open) {
      candle.close(restore);
      return true;
    }
    if (controls.close(restore)) return true;
    if (!indicators.isOpen()) return false;
    indicators.close();
    if (restore) $("studies").focus({ preventScroll: true });
    return true;
  }
  function writeParams(query) {
    indicators.writeParams(query);
    writeDisplayParams(query, settings);
  }
  return { plot, replay, syncMarket, setBars, writeParams, closeMenu, comparing, refreshComparison };
}
