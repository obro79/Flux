import { venues } from "./catalog.mjs";

export const SPREAD_COLORS = Object.freeze({
  coinbase: "#78a8ff",
  kraken: "#bc9aff",
  bitstamp: "#45d1b1",
  bitfinex: "#edb76e",
});

const codes = { coinbase: "CB", kraken: "KR", bitstamp: "BS", bitfinex: "BF" };
const peers = (venue) => Object.keys(venues).filter((id) => id !== venue);
const usable = (bar) => !bar.partial && Number.isFinite(bar.close) && bar.close > 0;

// A common UTC bucket does not imply that the two last trades were simultaneous.
export function calculateSpreads(bars, venue, otherBars = {}) {
  const points = bars.map(() => ({}));
  for (const id of peers(venue)) {
    const other = otherBars[id] ?? [];
    let j = 0;
    for (const [i, bar] of bars.entries()) {
      while (j < other.length && other[j].time < bar.time) j++;
      const match = other[j];
      let bps = null;
      if (Number.isFinite(bar.time) && match?.time === bar.time && usable(bar) && usable(match)) {
        const delta = ((match.close - bar.close) / bar.close) * 10000;
        if (Number.isFinite(delta)) bps = delta;
      }
      points[i][id] = bps;
    }
  }
  return points;
}

export function signedSpread(value) {
  if (value === 0) return "0";
  const n = Math.abs(value);
  const digits =
    n < 0.0001 || n >= 10000
      ? n.toExponential(1).replace("e+", "e").replace(".0e", "e")
      : n.toFixed(n < 0.001 ? 4 : n < 0.01 ? 3 : n < 1 ? 2 : 1);
  return (value < 0 ? "−" : "+") + digits;
}

export function describeSpreads(venue, point) {
  const keys = peers(venue).map((id) => {
    const value = point?.[id];
    return venues[id] + " " + (Number.isFinite(value) ? signedSpread(value) : "unavailable");
  });
  return `Candle closes vs ${venues[venue]} in basis points: ${keys.join(", ")}`;
}

// Never join across a missing primary bucket or a missing peer observation.
function trace(ctx, bars, points, id, x, y, interval, focusIndex, radius) {
  const dots = [];
  let previous = false;
  ctx.beginPath();
  for (const [i, { time }] of bars.entries()) {
    const value = points[i]?.[id];
    const connected = previous && time - bars[i - 1].time === interval;
    previous = Number.isFinite(value);
    if (!previous) continue;
    const px = x(time),
      py = y(value);
    if (connected) ctx.lineTo(px, py);
    else ctx.moveTo(px, py);
    const continues = bars[i + 1]?.time - time === interval && Number.isFinite(points[i + 1]?.[id]);
    if (i === focusIndex || (!connected && !continues)) dots.push([px, py, i === focusIndex ? radius : 2]);
  }
  ctx.strokeStyle = ctx.fillStyle = SPREAD_COLORS[id];
  ctx.lineWidth = 1.5;
  ctx.stroke();
  for (const [px, py, r] of dots) {
    ctx.beginPath();
    ctx.arc(px, py, r, 0, Math.PI * 2);
    ctx.fill();
  }
}

export function drawSpreads({
  ctx,
  venue,
  points,
  bars,
  x,
  interval,
  scale,
  width,
  top,
  bottom,
  focusIndex = bars.length - 1,
  compact,
  dpr = 1,
  failed = [],
  loading = [],
}) {
  if (bottom <= top || scale <= 0) return;
  const ids = peers(venue);
  const pad = compact ? 8 : 12;
  const label = "#a7aeba";
  const snap = (v) => Math.round(v * dpr) / dpr;
  ctx.save();
  ctx.font = "500 " + (compact ? 10.5 : 11.5) + "px Desk, ui-monospace, monospace";
  ctx.textBaseline = "middle";
  ctx.setLineDash([]);
  const measure = (s) => ctx.measureText(s).width;
  function text(s, px, py, color = label, align = "left") {
    ctx.textAlign = align;
    ctx.fillStyle = color;
    ctx.fillText(s, snap(px), snap(py));
  }
  function rule(py, color) {
    ctx.fillStyle = color;
    ctx.fillRect(0, snap(py), scale, 1);
  }
  rule(top, "#282b31");
  const title = "Close vs " + venues[venue] + " · bps";
  const values = ids.map((id) => {
    const v = points[focusIndex]?.[id];
    if (Number.isFinite(v)) return signedSpread(v);
    return loading.includes(id) ? "…" : failed.includes(id) ? "Error" : "—";
  });
  // Keep the plot stationary while the cursor moves between large and small values.
  const slot = measure("+9999.9");
  const sizes = values.map((value) => Math.max(slot, measure(value)));
  const length = (names) => ids.reduce((sum, id, i) => sum + measure(names[id] + " ") + sizes[i] + pad, pad);
  const stacked = measure(title) + length(venues) + 2 * pad > width;
  const names = length(venues) > width ? codes : venues;
  const gap = stacked ? pad + (width - length(names)) / (ids.length - 1) : pad;
  text(title, pad, top + 12);
  let pos = stacked ? pad : pad + measure(title) + 2 * pad;
  ids.forEach((id, i) => {
    const name = names[id] + " ";
    text(name + values[i], pos, top + (stacked ? 27 : 12), SPREAD_COLORS[id]);
    pos += measure(name) + sizes[i] + gap;
  });

  const start = top + (stacked ? 41 : 27);
  const end = bottom - 9;
  const zero = (start + end) / 2;
  let peak = -1;
  for (const point of points) {
    for (const id of ids) if (Number.isFinite(point[id])) peak = Math.max(peak, Math.abs(point[id]));
  }
  if (peak < 0) {
    const message = loading.length
      ? "Loading closes…"
      : failed.length === ids.length
        ? "Closes unavailable"
        : "No matching closes";
    text(message, width / 2, zero, label, "center");
  } else if (end > start) {
    // Symmetric limits keep zero stationary while the user pans.
    const unit = 10 ** (Math.floor(Math.log10(Math.max(0.01, peak))) - 1);
    const bound = Math.max(0.01, Math.ceil(peak / unit) * unit);
    const y = (v) => zero - ((v / bound) * (end - start)) / 2;
    rule(zero, "#505765");
    text("0", width - pad, zero, label, "right");
    if (peak && end - start >= 30 && measure(signedSpread(bound)) + pad <= width - scale) {
      for (const v of [-bound, bound]) text(signedSpread(v), width - pad, y(v), label, "right");
    }
    ctx.beginPath();
    ctx.rect(0, start - 6, scale, end - start + 12);
    ctx.clip();
    ctx.lineJoin = "round";
    const focus = points[focusIndex];
    for (const [i, id] of ids.entries()) {
      // Concentric dots reveal equal closes without moving them off the zero line.
      const overlaps = ids
        .slice(i + 1)
        .filter((next) => Number.isFinite(focus?.[next]) && Math.abs(y(focus[next]) - y(focus[id])) < 2);
      trace(ctx, bars, points, id, x, y, interval, focusIndex, 2.5 + 1.5 * overlaps.length);
    }
  }
  ctx.restore();
}
