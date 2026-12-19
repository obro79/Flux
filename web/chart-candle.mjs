import { formatChange, formatMarketPrice, venues } from "./catalog.mjs";
import { signedSpread, SPREAD_COLORS } from "./chart-spread.mjs";
import { intervalLabel } from "./chart-intervals.mjs";
import { attachMenu } from "./chart-controls.mjs";

const size = new Intl.NumberFormat("en-US", { maximumSignificantDigits: 7 });

// Use the same eligibility and precision as the spread pane. Peer prices
// come from their original candles, never from a rounded difference.
function showCloses(list, plot, bar) {
  list.hidden = plot.pane !== "spread";
  if (list.hidden) return;
  list.replaceChildren();
  const row = (label, price, difference, color) => {
    const market = document.createElement("dt");
    const close = document.createElement("dd");
    const bps = document.createElement("dd");
    market.textContent = label;
    if (color) market.style.color = color;
    close.textContent = price;
    bps.textContent = difference;
    list.append(market, close, bps);
  };
  row("vs " + venues[plot.venue], "Close (USD)", "bps");
  const point = plot.spreads[plot.rawBars.findIndex((b) => b.time === bar.time)];
  if (!point) {
    list.hidden = true;
    return;
  }
  for (const [id, delta] of Object.entries(point)) {
    const peer = plot.comparisonBars[id]?.find((b) => bar.time === b.time);
    const available = peer && Number.isFinite(delta);
    row(
      venues[id],
      available ? formatMarketPrice(peer.close, plot.asset) : "—",
      available ? signedSpread(delta) : "—",
      SPREAD_COLORS[id],
    );
  }
}

// Resolve the UTC bucket once. Ticks arriving while the menu is open must
// never move the selected action to a different candle or a new closing price.
export function attachCandleActions({ root, plot, replay, indicators, message, onRelease }) {
  const get = (id) => root.querySelector("#" + id);
  const panel = get("candleMenu");
  const toggle = get("candleToggle");
  const canvas = plot.canvas;
  let bar, touchCursor;

  function prepare(anchor) {
    replay.pause();
    const cursor = anchor?.plotX != null ? { x: anchor.plotX } : (touchCursor ?? plot.cursor);
    touchCursor = null;
    bar = cursor?.expired ? null : plot.candleAt(cursor?.x, cursor?.time);
    // Between a live update and its paint, x still belongs to the previous
    // frame. Resolve x there, then pin that exact bucket on the new frame.
    if (bar && plot.view.rawBars !== plot.rawBars) {
      plot.draw();
      bar = plot.candleAt(null, bar.time);
    }
    if (!bar && (cursor?.expired || cursor?.time != null || cursor?.x != null)) {
      plot.cursor = null;
      plot.redraw();
      message("Candle no longer visible. Select another candle.");
    }
    if (!bar) return false;
    const { asset } = plot;
    plot.pinnedTime = bar.time;
    plot.redraw();
    const stamp = new Date(bar.time).toISOString();
    const time = get("candleTime");
    time.dateTime = stamp;
    const date = plot.minutes === 1440 ? stamp.slice(0, 10) : stamp.slice(5, 16).replace("T", " ");
    time.textContent =
      date +
      " UTC · " +
      intervalLabel(plot.minutes) +
      (plot.kind === "heikin" ? " · Raw" : "") +
      (bar.partial ? " · Partial" : "");
    get("candlePrice").textContent = formatMarketPrice(bar.close, asset, "$");
    const change = get("candleChange");
    change.textContent = formatChange(((bar.close - bar.open) / bar.open) * 100);
    change.className = bar.close < bar.open ? "down" : "up";
    const rows = [
      ["Open", formatMarketPrice(bar.open, asset)],
      ["High", formatMarketPrice(bar.high, asset)],
      ["Low", formatMarketPrice(bar.low, asset)],
      ["Vol · " + asset, size.format(bar.volume)],
    ];
    get("candleDetails").replaceChildren(
      ...rows.flatMap(([title, value]) => {
        const dt = document.createElement("dt");
        const dd = document.createElement("dd");
        dt.textContent = title;
        dd.textContent = value;
        return [dt, dd];
      }),
    );
    showCloses(get("candlePeers"), plot, bar);
    get("candleReplay").querySelector("span").textContent = replay.active
      ? "Jump to this candle"
      : "Replay from here";
    return true;
  }
  const menu = attachMenu(toggle, panel, {
    prepare,
    onClose(restore) {
      if (restore === canvas && plot.view) {
        const x = plot.view.x(bar.time);
        if (x >= plot.view.left && x <= plot.view.right) plot.cursor = { x, time: bar.time };
      }
      plot.pinnedTime = null;
      touchCursor = null;
      onRelease();
      plot.redraw();
    },
  });
  // Save a touch selection before focus leaves the canvas and clears its crosshair.
  toggle.addEventListener("pointerdown", () => {
    touchCursor = plot.cursor;
  });
  toggle.addEventListener("pointercancel", () => {
    touchCursor = null;
  });
  canvas.addEventListener("contextmenu", (event) => {
    if (!plot.view || plot.drawing || event.shiftKey) return;
    event.preventDefault();
    const { clientX: left, clientY: top, offsetX: plotX } = event;
    menu.show(true, { left, top, right: left, bottom: top, plotX }, canvas);
  });
  canvas.addEventListener("keydown", (event) => {
    if (!plot.view || plot.drawing || event.metaKey || event.ctrlKey || event.altKey) return;
    if (event.key !== "Enter" && event.key !== "ContextMenu" && !(event.shiftKey && event.key === "F10"))
      return;
    event.preventDefault();
    menu.show(true, undefined, canvas);
  });
  get("candleReplay").onclick = () => {
    menu.close(true);
    replay.fromTime(bar.time);
  };
  get("candleLevel").onclick = () => {
    menu.close(true);
    plot.markClose(bar);
  };
  get("candleAnchor").onclick = () => {
    menu.close(true);
    indicators.setVwapStart(bar.time);
    message("VWAP starts at " + new Date(bar.time).toISOString().slice(5, 16).replace("T", " ") + " UTC");
  };
  return menu;
}
