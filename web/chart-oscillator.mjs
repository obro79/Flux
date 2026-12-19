// Values come from the full history. Panning only changes the visible domain.
const colors = { rsi: "#b79bfd", macd: "#62baff", signal: "#ffb567", atr: "#28c9b6" };
const label = "#a7aeba";
const histogramColor = (n) => (n < 0 ? "#ff758b" : "#3ed4a1");
const fields = { rsi: ["rsi"], macd: ["macd", "signal", "histogram"], atr: ["atr"] };
const finite = Number.isFinite;

function title(key, periods) {
  return key === "macd"
    ? `MACD ${periods.macdFast} ${periods.macdSlow} ${periods.macdSignal}`
    : key.toUpperCase() + " " + periods[key];
}

function value(field, n, quote) {
  if (!finite(n)) return "—";
  if (field === "rsi") return n.toFixed(2);
  // A small spread can be much finer than the last traded price.
  if (n && Math.abs(n) < 0.5 * 10 ** -quote.resolvedOptions().maximumFractionDigits)
    return String(Number(n.toPrecision(3)));
  return quote.format(n);
}

export function describeOscillator(key, periods, point, quote) {
  if (!fields[key]) return "";
  const name = title(key, periods);
  if (!fields[key].some((field) => finite(point?.[field]))) return name + " warming up";
  return (
    name +
    ", " +
    fields[key]
      .map((field) => (field === key ? "" : field + " ") + value(field, point[field], quote))
      .join(", ")
  );
}

function legend(ctx, key, periods, point, quote, top, width, compact) {
  const name = title(key, periods);
  const data = fields[key].some((field) => finite(point?.[field]));
  const entries = data
    ? fields[key].map((field) => ({
        color: colors[field] ?? histogramColor(point[field]),
        prefix: field === "signal" ? "Signal " : field === "histogram" ? "Hist " : "",
        text: value(field, point[field], quote),
      }))
    : [{ color: label, prefix: "", text: "Warming up" }];
  const gap = compact ? 9 : 14;
  const measure = (text) => ctx.measureText(text).width;
  const available = width - 2 * gap;
  const lineWidth = () =>
    measure(name) + entries.reduce((sum, e) => sum + gap + measure(e.prefix + e.text), 0);
  if (lineWidth() > available) for (const entry of entries) entry.prefix = "";
  if (lineWidth() > available && data) {
    entries.forEach((entry, i) => {
      const n = point[fields[key][i]];
      if (finite(n)) entry.text = String(Number(n.toPrecision(3)));
    });
  }
  let left = gap;
  ctx.fillStyle = "#d5dae2";
  ctx.fillText(name, left, top + 12);
  left += measure(name);
  for (const { text, prefix, color } of entries) {
    const size = measure(prefix + text);
    if (left + gap + size > width - 3) break;
    ctx.fillStyle = color;
    ctx.fillText(prefix + text, left + gap, top + 12);
    left += size + gap;
  }
}

function trace(ctx, field, points, bars, x, y, interval, focusIndex) {
  const dots = [];
  ctx.beginPath();
  for (let i = 0; i < bars.length; i++) {
    const n = points[i]?.[field];
    if (!finite(n)) continue;
    const time = bars[i].time;
    const xx = x(time),
      yy = y(n);
    const connected = i > 0 && time - bars[i - 1].time === interval && finite(points[i - 1]?.[field]);
    const continues = bars[i + 1]?.time === time + interval && finite(points[i + 1]?.[field]);
    if (connected) ctx.lineTo(xx, yy);
    else ctx.moveTo(xx, yy);
    if (i === focusIndex || (!connected && !continues)) dots.push([xx, yy]);
  }
  ctx.lineWidth = 1.5;
  ctx.lineJoin = "round";
  ctx.strokeStyle = ctx.fillStyle = colors[field];
  ctx.stroke();
  for (const [xx, yy] of dots) {
    ctx.beginPath();
    ctx.arc(xx, yy, 2.3, 0, Math.PI * 2);
    ctx.fill();
  }
}

export function drawOscillator({
  ctx,
  key,
  periods,
  points,
  bars,
  x,
  step,
  interval,
  scale,
  width,
  top,
  bottom,
  focusIndex = bars.length - 1,
  compact,
  quote,
  dpr = 1,
}) {
  if (!fields[key] || bottom - top < 48 || scale <= 0) return;
  const snap = (n) => Math.round(n * dpr) / dpr;
  const hair = Math.max(1, Math.round(dpr)) / dpr;
  const high = top + 24,
    low = bottom - 9;
  const macd = key === "macd";
  let min = Infinity,
    max = -Infinity;
  for (const point of points) {
    for (const field of fields[key]) {
      const n = point?.[field];
      if (!finite(n)) continue;
      min = Math.min(min, n);
      max = Math.max(max, n);
    }
  }
  ctx.save();
  ctx.beginPath();
  ctx.rect(0, top, width, bottom - top);
  ctx.clip();
  ctx.setLineDash([]);
  ctx.fillStyle = "#282b31";
  ctx.fillRect(0, snap(top), width, hair);
  ctx.textBaseline = "middle";
  ctx.textAlign = "left";
  ctx.font = "500 " + (compact ? 10.5 : 11.5) + "px Desk, ui-monospace, monospace";
  legend(ctx, key, periods, points[focusIndex], quote, top, width, compact);
  if (!finite(min)) {
    const needed = macd
      ? Math.max(periods.macdFast, periods.macdSlow)
      : key === "rsi"
        ? periods.rsi + 1
        : periods.atr;
    ctx.textAlign = "center";
    ctx.fillStyle = label;
    ctx.fillText(`First value after ${needed} bars`, width / 2, (high + low) / 2);
    ctx.restore();
    return;
  }
  if (key === "rsi") {
    min = 0;
    max = 100;
  } else if (macd) {
    min = Math.min(min, 0);
    max = Math.max(max, 0);
  }
  const y = (n) => (min === max ? (low + high) / 2 : low - (low - high) * ((n - min) / (max - min)));
  const ticks = key === "rsi" ? [70, 30] : macd ? [0, max, min] : [max, min];
  const seen = new Map();
  if (key === "rsi") {
    ctx.fillStyle = "#b79bfd12";
    ctx.fillRect(0, y(70), scale, y(30) - y(70));
  }
  ctx.textAlign = "right";
  for (const n of ticks) {
    const yy = snap(y(n) - hair / 2) + hair / 2;
    if ([...seen.values()].some((prev) => Math.abs(yy - prev) < 13)) continue;
    const available = width - scale - 8;
    let text = key === "rsi" || n === 0 ? String(n) : value(key, n, quote);
    for (let digits = 4; digits > 0 && ctx.measureText(text).width > available; digits--)
      text = String(Number(n.toPrecision(digits)));
    if (seen.has(text)) continue;
    seen.set(text, yy);
    ctx.beginPath();
    ctx.setLineDash(key === "rsi" ? [4, 4] : []);
    ctx.lineWidth = hair;
    ctx.strokeStyle = key === "rsi" ? "#524762" : n === 0 ? "#424751" : "#1d1f23";
    ctx.moveTo(0, yy);
    ctx.lineTo(scale, yy);
    ctx.stroke();
    if (ctx.measureText(text).width <= available) {
      ctx.fillStyle = label;
      ctx.fillText(text, width - (compact ? 6 : 8), yy);
    }
  }
  ctx.beginPath();
  ctx.rect(0, high - 4, scale, low - high + 8);
  ctx.clip();
  ctx.setLineDash([]);
  if (macd) {
    const w = Math.max(hair, snap(step * 0.74));
    const zero = snap(y(0));
    for (const [i, point] of points.entries()) {
      const n = point?.histogram;
      if (!finite(n) || !n) continue;
      ctx.fillStyle = histogramColor(n) + "a6";
      ctx.fillRect(snap(x(bars[i].time) - w / 2), zero, w, snap(y(n)) - zero);
    }
  }
  trace(ctx, key, points, bars, x, y, interval, focusIndex);
  if (macd) trace(ctx, "signal", points, bars, x, y, interval, focusIndex);
  ctx.restore();
}
