import { candleDigits, formatChange, priceDecimals, priceFormat } from "./catalog.mjs";
import { calculateStudies, DEFAULT_PERIODS, heikinAshi } from "./chart-studies.mjs";
import { drawOscillator, describeOscillator } from "./chart-oscillator.mjs";
import { calculateSpreads, drawSpreads, describeSpreads } from "./chart-spread.mjs";
import { priceAxis } from "./chart-scales.mjs";
import { attachChartNavigation, zoomChart } from "./chart-navigation.mjs";
import { intervalLabel, utcGrid } from "./chart-intervals.mjs";

// Plot prices in UTC buckets. Time is continuous, so absent candles leave real gaps.
const blue = "#578bff",
  gain = "#20bb8a",
  loss = "#f3546c",
  label = "#a7aeba",
  paper = "#0b0c0e",
  grid = "#1d1f23",
  edge = "#282b31",
  ink = "#f2f4f7";
const short = new Intl.NumberFormat("en-US", { maximumSignificantDigits: 5 });
const clamp = (n, min, max) => Math.max(min, Math.min(max, n));
const clock = (t) => new Date(t).toISOString().slice(11, 16);
const utc = (t) => new Date(t).toISOString().slice(0, 16).replace("T", " ");
const dayLabel = new Intl.DateTimeFormat("en-US", { month: "short", day: "numeric", timeZone: "UTC" });
const monthLabel = new Intl.DateTimeFormat("en-US", { month: "short", timeZone: "UTC" });
const colors = { ema: "#62baff", sma: "#b79bfd", bands: "#b1bacb", vwap: "#f4cb79" };
const priceFields = ["ema", "sma", "vwap", "upper", "lower", "middle"];
const overlays = Object.keys(colors);

// Never include oscillator or volume values in the price scale.
function extent(bars, points, lineChart, latest) {
  let low = latest,
    high = latest;
  for (const [i, bar] of bars.entries()) {
    low = Math.min(low, lineChart ? bar.close : bar.low);
    high = Math.max(high, lineChart ? bar.close : bar.high);
    for (const key of priceFields) {
      const n = points[i][key];
      if (!Number.isFinite(n) || n <= 0) continue;
      low = Math.min(low, n);
      high = Math.max(high, n);
    }
  }
  return { min: low, max: high };
}

function describeStudies(enabled, point, quote, periods, anchored) {
  const names = {
    ema: "EMA " + periods.ema,
    sma: "SMA " + periods.sma,
    bands: "BB " + periods.bands,
    vwap: anchored ? "AVWAP" : "VWAP",
  };
  const show = (value) => (Number.isFinite(value) ? quote.format(value) : "—");
  return overlays
    .filter((key) => enabled.has(key))
    .map((key) => {
      const value =
        key === "bands" && point.lower != null
          ? show(point.lower) + " – " + show(point.upper)
          : show(point[key]);
      return { name: names[key], color: colors[key], value };
    });
}

// The magnet chooses an observed time first, then the nearest visible OHLC
// price at that time. Empty buckets don't introduce new anchors.
function candleSnap(bars, x, y, px, py) {
  const candle = nearestCandle(bars, x, px);
  const price = [candle.open, candle.high, candle.low, candle.close].reduce((a, b) =>
    Math.abs(y(a) - py) < Math.abs(y(b) - py) ? a : b,
  );
  return { time: candle.time, price };
}
function nearestCandle(bars, x, px) {
  return bars.reduce((a, b) => (Math.abs(x(a.time) - px) < Math.abs(x(b.time) - px) ? a : b));
}

// Only observed prices establish quote precision. Indicator values and
// pointer coordinates may have many more fractional digits than a trade.
function barDigits(bars) {
  let digits = 2;
  for (const bar of bars) {
    digits = candleDigits(bar, digits);
    if (digits === 8) break;
  }
  return digits;
}

export class PricePlot {
  constructor(canvas, options) {
    this.asset = "BTC";
    this.canvas = canvas;
    this.ctx = canvas.getContext("2d");
    this.ui = options;
    this.bars = [];
    this.enabled = new Set(["volume"]);
    this.kind = "candle";
    this.drawing = false;
    this.reset();
    attachChartNavigation(this);
    const resize = new ResizeObserver(() => this.redraw());
    resize.observe(canvas);
    resize.observe(options.legend);
    document.fonts.ready.then(() => this.redraw());
  }
  setAsset(asset) {
    this.asset = asset;
    this.redraw();
  }
  reset() {
    this.count = null;
    this.end = null;
    this.cursor = null;
    this.redraw();
  }
  set(bars, minutes, kind, enabled, options = {}) {
    this.rawBars = bars;
    this.comparisonBars = options.otherBars;
    this.bars = kind === "heikin" ? heikinAshi(bars) : bars;
    this.observedDigits = barDigits(bars);
    this.minutes = minutes;
    this.kind = kind;
    this.enabled = enabled;
    this.periods = options.periods ?? DEFAULT_PERIODS;
    this.settings = options.settings ?? { scale: "price", grid: true, extremes: true };
    this.venue = options.venue;
    this.loading = options.loading;
    this.failed = options.failed;
    this.replay = !!options.replay;
    this.vwapStart = options.vwapStart ?? null;
    this.pane = ["spread", "rsi", "macd", "atr"].find((name) => enabled.has(name));
    // Studies and peer comparisons always use real OHLC, never derived candles.
    this.overlays = calculateStudies(bars, enabled, this.periods, this.vwapStart);
    this.spreads = this.pane === "spread" ? calculateSpreads(bars, this.venue, options.otherBars) : [];
    this.redraw();
  }
  visibleData() {
    if (!this.view || !this.bars.length) return null;
    const { first, lastIndex } = this.view;
    const slice = (rows) => rows.slice(first, lastIndex + 1);
    return {
      bars: slice(this.rawBars),
      displayBars: slice(this.bars),
      points: slice(this.overlays),
      spreads: slice(this.spreads),
      asset: this.asset,
      venue: this.venue,
      minutes: this.minutes,
      kind: this.kind,
      periods: this.periods,
      enabled: this.enabled,
      replay: this.replay,
      range: this.ui.range.textContent,
      vwapStart: this.vwapStart,
    };
  }
  candleAt(px, time) {
    if (!this.view || !this.rawBars?.length) return null;
    const { first, lastIndex, x, rawBars } = this.view;
    const visible = rawBars.slice(first, lastIndex + 1);
    if (!visible.length) return null;
    if (time != null) {
      if (time < visible[0].time || time > visible.at(-1).time) return null;
      return this.rawBars.find((bar) => bar.time === time) ?? null;
    }
    return Number.isFinite(px) ? nearestCandle(visible, x, px) : visible.at(-1);
  }
  inspectCandle(visible, x) {
    if (this.pinnedTime != null) return visible.find((bar) => bar.time === this.pinnedTime);
    const { cursor } = this;
    if (!cursor || cursor.expired) return null;
    if (cursor.time == null) return nearestCandle(visible, x, cursor.x);
    const selected = visible.find((bar) => bar.time === cursor.time);
    // An action on a lost selection must not silently target the newest bar.
    if (!selected) {
      this.cursor = { expired: true };
      return null;
    }
    cursor.x = x(selected.time);
    return selected;
  }
  zoom(factor, anchorX) {
    zoomChart(this, factor, anchorX);
  }
  defaultCount() {
    const width = this.canvas.clientWidth;
    return ["area", "line"].includes(this.kind)
      ? width < 520
        ? 64
        : 132
      : clamp(Math.round(width / 8.8), 24, 188);
  }
  redraw() {
    if (this.frame) return;
    this.frame = requestAnimationFrame(() => {
      this.frame = 0;
      this.draw();
    });
  }
  draw() {
    const { canvas, ctx: c, bars, minutes, ui } = this;
    const w = canvas.clientWidth,
      h = canvas.clientHeight;
    if (!w || !h) return;
    const dpr = window.devicePixelRatio || 1;
    if (canvas.width !== Math.round(w * dpr) || canvas.height !== Math.round(h * dpr)) {
      canvas.width = Math.round(w * dpr);
      canvas.height = Math.round(h * dpr);
    }
    c.setTransform(dpr, 0, 0, dpr, 0, 0);
    c.fillStyle = paper;
    c.fillRect(0, 0, w, h);
    if (!bars.length) {
      if (this.cursor?.time != null) this.cursor = { expired: true };
      this.view = null;
      this.legend = null;
      ui.legend.replaceChildren();
      ui.range.textContent = "UTC";
      return;
    }
    const compact = w < 550,
      area = this.kind === "area" || this.kind === "line",
      volume = this.enabled.has("volume");
    const interval = minutes * 60000;
    let lastIndex = this.end == null ? bars.length - 1 : bars.findLastIndex((b) => b.time <= this.end);
    if (lastIndex < 0) {
      lastIndex = bars.length - 1;
      this.end = null;
    }
    const end = bars[lastIndex].time,
      count = this.count ?? this.defaultCount();
    const start = end - (count - 1) * interval;
    let i = lastIndex;
    while (i > 0 && bars[i - 1].time >= start) i--;
    const first = i,
      visible = bars.slice(first, lastIndex + 1),
      latest = visible.at(-1);
    const latestPrice = this.rawBars[lastIndex].close;
    const points = this.overlays.slice(first, lastIndex + 1);
    const spreads = this.spreads.slice(first, lastIndex + 1);
    const { min, max } = extent(visible, points, area, latestPrice);
    const hasStudies = overlays.some((key) => this.enabled.has(key));
    const bottom = h - (compact ? 28 : 30);
    const top = Math.max(compact ? 36 : 40, ui.legend.offsetHeight + 21) + (hasStudies ? 19 : 0);
    const paneHeight = this.pane
      ? Math.min(Math.max(78, Math.round(h * 0.255)), 160, Math.max(0, bottom - top - 100))
      : 0;
    const volumeBase = bottom - paneHeight;
    const offset = h - volumeBase + 8 + "px";
    if (ui.nav && ui.nav.style.bottom !== offset) ui.nav.style.bottom = offset;
    const volumeHeight = volume ? clamp(Math.round((volumeBase - top) * 0.2), 22, 110) : 10;
    const floor = Math.max(top + 1, volumeBase - volumeHeight);
    const decimals = Math.max(priceDecimals(this.asset), this.observedDigits);
    const quote = priceFormat(decimals);
    const axisMode = this.settings.scale;
    const projection = priceAxis({
      mode: axisMode,
      min,
      max,
      reference: this.rawBars[first].close,
      top,
      floor,
      compact,
      decimals,
    });
    const { y, priceAt } = projection;
    c.font = "500 " + (compact ? 10.5 : 11.5) + "px Desk, ui-monospace, monospace";
    c.textBaseline = "middle";
    const axisPad = compact ? 7 : 10;
    const widthOf = (value) => Math.ceil(c.measureText(value).width) + axisPad * 2;
    // Leave enough inset for the exact quote even at the furthest zoom out.
    const reserve = compact ? 3 : 5;
    const tagWidthNeeded = Math.max(
      widthOf(projection.format(projection.high)),
      widthOf(projection.format(projection.low)),
    );
    const inset = Math.max(0, Math.floor(((w - tagWidthNeeded) * reserve) / (count + reserve)));
    const axis = Math.max(
      compact ? 48 : 60,
      ...projection.ticks.map((t) => widthOf(t.label)),
      tagWidthNeeded + 10 - inset,
    );
    const scale = Math.max(1, w - axis);
    const step = scale / (count + reserve);
    const left = step / 2,
      right = left + (count - 1) * step;
    const x = (t) => right - ((end - t) / interval) * step;
    this.view = {
      left,
      right,
      step,
      lastIndex,
      first,
      top,
      floor,
      scale,
      interval,
      x,
      rawBars: this.rawBars,
    };
    const snap = (n) => Math.round(n * dpr) / dpr;
    const lineWidth = Math.max(1, Math.round(dpr)) / dpr;
    const hair = (n) => snap(n - lineWidth / 2) + lineWidth / 2;
    const line = (x0, y0, x1, y1, color, dash = []) => {
      c.beginPath();
      c.moveTo(x0, y0);
      c.lineTo(x1, y1);
      c.lineWidth = lineWidth;
      c.strokeStyle = color;
      c.setLineDash(dash);
      c.stroke();
      c.setLineDash([]);
    };
    const text = (s, x, y, color, align = "left") => {
      c.textAlign = align;
      c.fillStyle = color;
      c.fillText(s, snap(x), snap(y));
    };
    const priceTag = (price, yy, fill, color, cursor = false) => {
      const value = projection.format(price, cursor);
      const width = Math.max(axis, widthOf(value));
      c.fillStyle = fill;
      c.fillRect(w - width, snap(yy) - 11, width, 22);
      text(value, w - axisPad, yy, color, "right");
    };
    const selected = this.inspectCandle(visible, x);
    const nearest = selected ?? latest;
    const focusIndex = visible.indexOf(nearest);
    const inspecting = !!selected;
    const focus = inspecting ? x(nearest.time) : right;
    const studyValues = describeStudies(
      this.enabled,
      points[focusIndex],
      quote,
      this.periods,
      this.vwapStart != null,
    );
    if (studyValues.length) {
      const full = studyValues.map(({ name, value }) => name + "  " + value);
      const space = full.reduce((total, value) => total + c.measureText(value).width + 17, 0);
      let pos = compact ? 9 : 12;
      const gap = compact ? 10 : 17;
      for (const [i, { name, color }] of studyValues.entries()) {
        const value = space + 12 <= w ? full[i] : name;
        text(value, pos, top - 21, color);
        pos += c.measureText(value).width + gap;
      }
    }
    const inspectPrice = inspecting && this.cursor && (this.cursor.y == null || this.cursor.y <= floor);
    const focusY = inspectPrice && clamp(this.cursor.y ?? y(nearest.close), top, floor);
    const lastY = y(latestPrice);
    const showLast = !inspectPrice || Math.abs(focusY - lastY) >= 24;
    for (const tick of projection.ticks) {
      const yy = hair(tick.y);
      if (this.settings.grid) line(0, yy, scale, yy, grid);
      if (volume && yy > floor - 8) continue;
      if ((showLast && Math.abs(yy - lastY) < 21) || (inspectPrice && Math.abs(yy - focusY) < 21)) continue;
      line(scale, yy, scale + 3, yy, edge);
      text(tick.label, w - axisPad, yy, label, "right");
    }
    const timeLabel = inspecting ? utc(nearest.time) : "";
    const tagWidth = Math.ceil(c.measureText(timeLabel).width) + 16;
    const tagLeft = snap(clamp(focus - tagWidth / 2, 0, scale - tagWidth));
    // UTC-aligned marks remain fixed to actual time when panning through gaps.
    const minMinutes = ((compact ? 58 : 76) / step) * minutes;
    for (const t of utcGrid(start, end + reserve * interval, minMinutes)) {
      const xx = hair(x(t));
      const midnight = t % 86400000 === 0;
      const s =
        minMinutes > 14 * 1440
          ? monthLabel.format(t) + " ’" + utc(t).slice(2, 4)
          : midnight
            ? dayLabel.format(t)
            : clock(t);
      if (this.settings.grid) line(xx, top, xx, bottom, midnight && minutes < 1440 ? edge : grid);
      line(xx, bottom, xx, bottom + 4, edge);
      const pad = c.measureText(s).width / 2 + 4;
      if (xx < pad || xx > scale - pad) continue;
      if (!inspecting || xx + pad < tagLeft || xx - pad > tagLeft + tagWidth)
        text(s, xx, (bottom + h) / 2 + 1, midnight ? ink : label, "center");
    }
    line(hair(scale), top - 8, hair(scale), h, edge);
    line(0, hair(bottom), w, hair(bottom), edge);
    text(
      axisMode === "price" ? "UTC" : axisMode === "log" ? "LOG" : "%",
      scale + axis / 2,
      (bottom + h) / 2 + 1,
      label,
      "center",
    );
    const maxSize = Math.max(...visible.map((b) => b.volume));
    if (volume && maxSize > 0 && volumeHeight >= 40) {
      const ceiling = hair(floor + 6);
      const volumeLabel = short.format(maxSize);
      if (widthOf(volumeLabel) <= axis) {
        line(scale, ceiling, scale + 3, ceiling, edge);
        text(volumeLabel, w - axisPad, ceiling + 5, label, "right");
        text("Vol", w - axisPad, ceiling + 20, label, "right");
      }
    }
    // Align the wick, body and volume column on device pixels. Keep a gap
    // even at narrow zoom levels and an odd body width on a 1x display.
    const wick = Math.max(1, Math.round(dpr));
    const half = Math.max(0, Math.floor((Math.min(32, step * 0.81) * dpr - wick) / 2));
    const barW = (2 * half + wick) / dpr;
    const trace = (values, color, width, fill) => {
      c.beginPath();
      let firstX = null,
        lastX = null,
        prev = null;
      for (const [i, p] of values.entries()) {
        if (p == null) continue;
        const t = visible[i].time;
        const xx = x(t);
        if (prev != null && t - prev > interval * 1.5) {
          if (fill) {
            c.lineTo(lastX, floor);
            c.lineTo(firstX, floor);
            c.closePath();
          }
          firstX = null;
        }
        if (firstX == null) {
          c.moveTo(xx, y(p));
          firstX = xx;
        } else c.lineTo(xx, y(p));
        lastX = xx;
        prev = t;
      }
      if (firstX == null) return;
      if (fill) {
        c.lineTo(lastX, floor);
        c.lineTo(firstX, floor);
        c.closePath();
        c.fillStyle = fill;
        c.fill();
      } else {
        c.lineWidth = width;
        c.strokeStyle = color;
        c.lineJoin = "round";
        c.stroke();
      }
    };
    if (area) {
      const fill = c.createLinearGradient(0, top, 0, floor);
      fill.addColorStop(0, "#578bff55");
      fill.addColorStop(1, "#578bff03");
      const prices = visible.map((b) => b.close);
      if (this.kind === "area") trace(prices, null, 0, fill);
      trace(prices, blue, compact ? 1.7 : 2.15);
    }
    for (const bar of visible) {
      const bx = snap(x(bar.time) - barW / 2);
      const tint = bar.close >= bar.open ? gain : loss;
      if (!area) {
        const bodyTop = snap(y(Math.max(bar.open, bar.close)));
        const bodyBottom = snap(y(Math.min(bar.open, bar.close)));
        c.fillStyle = tint;
        c.fillRect(
          bx + half / dpr,
          snap(y(bar.high)),
          wick / dpr,
          Math.max(1, snap(y(bar.low)) - snap(y(bar.high))),
        );
        if (this.kind === "bar") {
          const mid = bx + half / dpr;
          const size = Math.max(1, barW * 0.55);
          c.fillRect(mid - size, snap(y(bar.open)), size + wick / dpr, lineWidth);
          c.fillRect(mid, snap(y(bar.close)), size + wick / dpr, lineWidth);
        } else c.fillRect(bx, bodyTop, barW, Math.max(1, bodyBottom - bodyTop));
      }
      if (volume && bar.volume > 0) {
        const height = Math.max(1, snap((bar.volume / maxSize) * (volumeBase - floor - 6)));
        c.fillStyle = tint + (area ? "70" : "94");
        c.fillRect(bx, volumeBase - height, barW, height);
      }
    }
    for (const key of priceFields) {
      if (!points.some((point) => point[key] > 0)) continue;
      if (key === "middle" && this.enabled.has("sma") && this.periods.sma === this.periods.bands) continue;
      if (key === "middle") c.setLineDash([3, 3]);
      trace(
        points.map((point) => (point[key] > 0 ? point[key] : null)),
        colors[key] || colors.bands,
        1.3,
      );
      c.setLineDash([]);
    }
    // Point directly to the visible extremes. Keep the reading surface clear
    // during inspection, while drawing, and when the candles are too sparse.
    if (
      !area &&
      this.settings.extremes &&
      !hasStudies &&
      !this.hasAnnotations &&
      this.kind !== "heikin" &&
      !inspecting &&
      !this.drawing &&
      visible.length >= 6 &&
      y(min) - y(max) > 52
    ) {
      const annotate = (price, key, offset) => {
        const bar = visible.findLast((item) => item[key] === price);
        const px = hair(x(bar.time));
        const py = hair(y(price));
        const direction = px < scale / 2 ? 1 : -1;
        const yy = hair(py + offset);
        const value = quote.format(price);
        if (yy < top - 1 || yy > floor + 1 || Math.abs(yy - lastY) < 11) return;
        const elbow = px + direction * 12;
        line(px, py + Math.sign(offset) * 3, px, yy, "#737c8b");
        line(px, yy, elbow, yy, "#737c8b");
        text(value, elbow + direction * 4, yy, "#bcc1cb", direction > 0 ? "left" : "right");
      };
      annotate(max, "high", compact ? -11 : -14);
      annotate(min, "low", compact ? 11 : 14);
    }
    if (this.vwapStart != null) {
      const index = visible.findIndex((bar) => bar.time === this.vwapStart);
      if (index >= 0) {
        const startX = x(this.vwapStart);
        line(hair(startX), top, hair(startX), floor, colors.vwap + "70", [2, 4]);
        if (points[index].vwap != null) {
          c.fillStyle = colors.vwap;
          c.fillRect(snap(startX) - 3, snap(y(points[index].vwap)) - 3, 6, 6);
        }
      }
    }
    if (this.onDraw) {
      c.save();
      this.onDraw({
        ctx: c,
        x,
        y,
        snap: (px, py) => candleSnap(visible, x, y, px, py),
        timeAt: (px) => end + ((px - right) / step) * interval,
        priceAt,
        digits: decimals,
        left,
        right,
        top,
        floor,
      });
      c.restore();
    }
    const tint = area ? blue : latest.close >= latest.open ? gain : loss;
    line(left, hair(lastY), scale, hair(lastY), tint + "a6", [3, 4]);
    if (area) {
      c.fillStyle = blue;
      c.strokeStyle = paper;
      c.lineWidth = 2;
      c.beginPath();
      c.arc(right, lastY, 4.6, 0, Math.PI * 2);
      c.fill();
      c.stroke();
    }
    if (showLast) priceTag(latestPrice, lastY, tint, paper);
    if (inspecting) {
      line(hair(focus), top, hair(focus), bottom, label, [4, 4]);
      if (inspectPrice) {
        line(0, hair(focusY), scale, hair(focusY), label, [4, 4]);
        if (this.cursor.y == null) priceTag(nearest.close, focusY, ink, paper);
        else priceTag(priceAt(focusY), focusY, ink, paper, true);
      }
      c.fillStyle = ink;
      c.fillRect(tagLeft, bottom, tagWidth, h - bottom);
      text(timeLabel, tagLeft + tagWidth / 2, (bottom + h) / 2 + 1, paper, "center");
      if (area) {
        c.fillStyle = ink;
        c.beginPath();
        c.arc(focus, y(nearest.close), 3.6, 0, Math.PI * 2);
        c.fill();
      }
    }
    let paneLabel = "";
    if (this.pane && paneHeight) {
      const pane = {
        ctx: c,
        key: this.pane,
        periods: this.periods,
        venue: this.venue,
        points,
        bars: visible,
        x,
        step,
        interval,
        scale,
        width: w,
        top: volumeBase,
        bottom,
        focusIndex,
        compact,
        quote,
        dpr,
        loading: this.loading,
        failed: this.failed,
      };
      if (this.pane === "spread") {
        drawSpreads({ ...pane, points: spreads });
        paneLabel = describeSpreads(this.venue, spreads[focusIndex]);
      } else {
        drawOscillator(pane);
        paneLabel = describeOscillator(this.pane, this.periods, points[focusIndex], quote);
      }
    }
    const values = [
      ["O", nearest.open],
      ["H", nearest.high],
      ["L", nearest.low],
      ["C", nearest.close],
      ["Vol", nearest.volume],
    ];
    const direction = nearest.close >= nearest.open ? "up" : "down";
    const move = ((nearest.close - nearest.open) / nearest.open) * 100;
    const fields = values.slice(0, 4).map(([key, value]) => {
      const price = quote.format(value);
      return [key, w < 360 ? price.replaceAll(",", "") : price];
    });
    if (w >= 515) fields.push(["Vol", short.format(nearest.volume)]);
    if (w >= 630) fields.push(["", formatChange(move)]);
    const tag = this.kind === "heikin" ? '<span class="synthetic" title="Heikin-Ashi candles">HA</span>' : "";
    const legend =
      tag +
      fields
        .map(([key, value]) => {
          const tone = key === "C" || !key ? ' class="' + direction + '"' : "";
          return "<span>" + key + " <b" + tone + ">" + value + "</b></span>";
        })
        .join("");
    if (this.legend !== legend) {
      ui.legend.innerHTML = legend;
      this.legend = legend;
    }
    const range = utc(visible[0].time).slice(5) + " – " + utc(end).slice(5) + " UTC";
    if (ui.range.textContent !== range) ui.range.textContent = range;
    canvas.setAttribute(
      "aria-label",
      intervalLabel(minutes) +
        " " +
        (this.kind === "heikin" ? "Heikin-Ashi" : this.kind) +
        (this.replay ? " replay" : "") +
        " chart. " +
        utc(nearest.time) +
        " UTC. " +
        values.map(([k, v]) => k + " " + (k === "Vol" ? short : quote).format(v)).join(", ") +
        studyValues.map(({ name, value }) => ", " + name + " " + value).join("") +
        (paneLabel ? ". " + paneLabel : ""),
    );
    ui.onPan(this.end != null);
  }
}
