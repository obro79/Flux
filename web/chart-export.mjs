import { marketKey, venues } from "./catalog.mjs";
import { downloadCSV } from "./capture.mjs";
import { intervalLabel } from "./chart-intervals.mjs";
import { DEFAULT_PERIODS } from "./chart-studies.mjs";

const prices = ["open", "high", "low", "close"];
const styles = {
  area: "Area",
  candle: "Candlesticks",
  heikin: "Heikin Ashi",
  line: "Line",
  bar: "OHLC bars",
};

function filename({ venue, asset, minutes }) {
  return `flux-${venue}-${asset}-${intervalLabel(minutes)}`;
}

// Keep round-trip precision even for sub-tick differences. An unavailable
// study is an empty cell, distinct from a flat spread or a zero oscillator.
function decimal(value) {
  if (!Number.isFinite(value)) return "";
  const [coefficient, exponent] = String(Math.abs(value)).split("e");
  if (!exponent) return String(value);
  const digits = coefficient.replace(".", "");
  const point = 1 + Number(exponent);
  return (
    (value < 0 ? "-" : "") + (point <= 0 ? "0." + "0".repeat(-point) + digits : digits.padEnd(point, "0"))
  );
}

function checkTimestamp(time) {
  if (!Number.isSafeInteger(time) || time < 0 || time >= Date.UTC(10000, 0, 1))
    throw new Error("Invalid candle timestamp");
}

function studyColumns(enabled, periods, vwapStart) {
  const p = { ...DEFAULT_PERIODS, ...periods };
  const columns = [];
  function add(study, fields, ...settings) {
    if (!enabled.has(study)) return;
    if (!settings.every((n) => Number.isFinite(n) && n > 0)) throw new Error("Invalid study settings");
    for (const key of fields) {
      const name = key === study ? key : study + "_" + key;
      columns.push({ key, name: [name, ...settings].join("_") });
    }
  }
  add("ema", ["ema"], p.ema);
  add("sma", ["sma"], p.sma);
  add("bands", ["middle", "upper", "lower"], p.bands, p.deviation);
  if (enabled.has("vwap")) {
    if (vwapStart != null) checkTimestamp(vwapStart);
    columns.push({ key: "vwap", name: vwapStart == null ? "vwap" : "vwap_from_" + vwapStart });
  }
  add("rsi", ["rsi"], p.rsi);
  add("macd", ["macd", "signal", "histogram"], p.macdFast, p.macdSlow, p.macdSignal);
  add("atr", ["atr"], p.atr);
  return columns;
}

export function chartCSV(options) {
  const {
    bars,
    points,
    spreads,
    enabled = new Set(),
    periods,
    venue,
    asset,
    minutes,
    kind = "candle",
    displayBars,
    replay,
  } = options;
  if (!marketKey(venue, asset) || !Number.isSafeInteger(minutes) || minutes < 1)
    throw new Error("Invalid chart market or interval");
  if (!Object.hasOwn(styles, kind)) throw new Error("Invalid chart style");
  const studies = studyColumns(enabled, periods, options.vwapStart);
  const synthetic = kind === "heikin" ? prices : [];
  const peers = enabled.has("spread") ? Object.keys(venues).filter((id) => id !== venue) : [];
  const rows = [
    [
      "exchange",
      "product_id",
      "timestamp",
      "interval_minutes",
      "chart_style",
      "replay",
      "partial",
      ...prices,
      "volume",
      ...synthetic.map((key) => "heikin_" + key),
      ...studies.map(({ name }) => name),
      ...peers.map((id) => "spread_" + id + "_bps"),
    ].join(","),
  ];
  // Sort indices only. Studies may have warmed up before this visible slice.
  const indices = Array.from(bars.keys()).sort((a, b) => bars[a].time - bars[b].time);
  for (const i of indices) {
    const bar = bars[i];
    checkTimestamp(bar.time);
    rows.push(
      [
        venue,
        asset + "-USD",
        new Date(bar.time).toISOString(),
        minutes,
        kind,
        Boolean(replay),
        Boolean(bar.partial),
        ...prices.map((key) => decimal(bar[key])),
        decimal(bar.volume),
        ...synthetic.map((key) => decimal(displayBars?.[i]?.[key])),
        ...studies.map(({ key }) => decimal(points?.[i]?.[key])),
        ...peers.map((id) => decimal(spreads?.[i]?.[id])),
      ].join(","),
    );
  }
  return rows.join("\r\n") + "\r\n";
}

export function saveChartCSV(options) {
  downloadCSV(chartCSV(options), filename(options) + ".csv");
}

export function saveChartImage(canvas, options) {
  const { asset, venue, minutes, kind = "candle", range, replay } = options;
  const name = filename(options);
  const shot = document.createElement("canvas");
  const ctx = shot.getContext("2d");
  const scale = canvas.width / canvas.clientWidth;
  const width = canvas.clientWidth;
  const detail = [venues[venue], styles[kind], replay && "Replay"].filter(Boolean).join(" · ");
  const font = "500 12px Geist, sans-serif";
  ctx.font = font;
  const combined = detail + "    " + range;
  const lines = ctx.measureText(combined).width <= width - 28 ? [combined] : [detail, range];
  const header = Math.ceil((40 + lines.length * 18) * scale);
  shot.width = canvas.width;
  shot.height = canvas.height + header;
  ctx.fillStyle = "#0b0c0e";
  ctx.fillRect(0, 0, shot.width, shot.height);
  // Copy original device pixels once. The title never covers chart content.
  ctx.drawImage(canvas, 0, header);
  ctx.scale(scale, scale);
  ctx.fillStyle = "#578bff";
  ctx.save();
  ctx.translate(14, 11);
  ctx.scale(0.55, 0.55);
  ctx.fill(new Path2D("M9 3h26l-5.5 6.5H6.5zM5.5 13h21L21 19.5H3zM2.5 23H14l-5.5 6.5H0z"));
  ctx.restore();
  ctx.fillStyle = "#f2f4f7";
  ctx.font = "600 15px Geist, sans-serif";
  ctx.fillText(`Flux    ${asset}/USD  ·  ${intervalLabel(minutes)}`, 40, 25, width - 54);
  ctx.fillStyle = "#bcc1cb";
  ctx.font = font;
  lines.forEach((text, i) => ctx.fillText(text, 14, 45 + i * 18, width - 28));
  const link = document.createElement("a");
  link.download = name + ".png";
  link.href = shot.toDataURL("image/png");
  link.click();
}
