"use strict";

// The renderer owns pointer and keyboard state. It only sees candles through the current seek position.
function createPriceChart({ canvas: chart, tip, readout, fmtPrice, format, compact, onSelect }) {
  const ctx = chart.getContext("2d");
  const style = getComputedStyle(document.documentElement);
  const color = (name) => style.getPropertyValue("--" + name).trim();
  const tagRadius = Number(style.getPropertyValue("--chart-radius").trim() || 3);
  const up = color("up"),
    down = color("down"),
    grid = color("border"),
    quiet = color("dim");
  let model,
    points = [],
    plotted = [],
    cursor = -1,
    cursorY = null;
  function showValues(c) {
    readout.replaceChildren();
    if (!c) return;
    if (model.ticks) {
      for (const text of [
        c.timestamp.slice(11, 23) + " UTC",
        c.side,
        fmtPrice(c.close),
        "Size " + compact(c.volume),
      ]) {
        const item = document.createElement("span");
        item.textContent = text;
        if (text === c.side) item.style.color = c.side === "BUY" ? up : down;
        readout.append(item);
      }
      return;
    }
    for (const [field, title] of Object.entries({
      open: "O",
      high: "H",
      low: "L",
      close: "C",
      volume: "Vol",
    })) {
      const pair = document.createElement("span");
      const value = document.createElement("b");
      value.textContent = field === "volume" ? compact(c[field]) : fmtPrice(c[field]);
      if (field !== "volume") value.style.color = c.close >= c.open ? up : down;
      pair.append(title + " ", value);
      readout.append(pair);
    }
  }

  function draw() {
    if (!model) return;
    const { candles, line, showVWAP, interval, selected } = model;
    const w = chart.clientWidth,
      h = chart.clientHeight;
    if (!w || !h) return;
    const scale = window.devicePixelRatio || 1;
    const pixelsWide = Math.round(w * scale),
      pixelsHigh = Math.round(h * scale);
    if (chart.width !== pixelsWide || chart.height !== pixelsHigh) {
      chart.width = pixelsWide;
      chart.height = pixelsHigh;
    }
    ctx.setTransform(scale, 0, 0, scale, 0, 0);
    ctx.clearRect(0, 0, w, h);
    ctx.textAlign = "left";
    const mono = (w < 430 ? "11px " : "12px ") + color("mono");
    ctx.font = mono;
    ctx.textBaseline = "middle";
    tip.hidden = true;
    // On resize the visible suffix changes. Keep the inspected arrival, not its slot.
    const inspected = plotted[cursor];
    plotted = candles.slice(-Math.max(15, Math.floor((w - 83) / 8)));
    const last = plotted.at(-1);
    if (inspected) cursor = plotted.indexOf(inspected);
    showValues(plotted[cursor] || last);
    const current = plotted[cursor] || last;
    const description = model.ticks ? "Accepted trades in arrival order" : interval + " minute candles, UTC";
    const summary = !current
      ? "Waiting for an accepted trade."
      : model.ticks
        ? [...readout.children].map((item) => item.textContent).join(", ")
        : current.timestamp.slice(0, 16).replace("T", " ") +
          " · " +
          current.trades +
          " trades. " +
          [...readout.children].map((item) => item.textContent).join(", ");
    chart.setAttribute("aria-label", description + ". " + summary);
    points = [];

    if (!last) {
      ctx.fillStyle = quiet;
      ctx.fillText("Waiting for an accepted trade", 14, h / 2);
      return;
    }
    const max = Math.max(...plotted.map((c) => c.high)),
      min = Math.min(...plotted.map((c) => c.low));
    const span = max - min || Math.max(max * 0.0005, Number.MIN_VALUE);
    const high = max + span * 0.09,
      low = min - span * 0.09;
    const bottom = h - 24,
      floor = bottom * 0.76;
    const lines = h < 270 ? 4 : 5;
    const rawStep = (high - low) / lines;
    const magnitude = 10 ** Math.floor(Math.log10(rawStep));
    const step = magnitude * ([1, 1.5, 2, 2.5, 3, 4, 5, 7.5, 10].find((n) => n * magnitude >= rawStep) || 10);
    const gridDigits = FluxPrecision.gridDigits(step, model.digits);
    const axisPrice = gridDigits > model.digits ? (value) => format(value, gridDigits) : fmtPrice;
    const labelWidth = Math.max(ctx.measureText(fmtPrice(max)).width, ctx.measureText(axisPrice(high)).width);
    const right = w - Math.max(72, labelWidth + (model.ticks ? 34 : 16));
    const slot = (right - 22) / Math.max(1, plotted.length);
    let focus = -1;
    if (!model.ticks) {
      const bucketMs = 60000 * interval;
      const start = Math.floor(Date.parse(selected.time) / bucketMs) * bucketMs;
      focus = plotted.findIndex((c) => Date.parse(c.timestamp) === start);
    }
    const x = (i) => 10 + slot * (i + 0.5);
    const y = (v) => 10 + ((high - v) / (high - low)) * (floor - 10);
    const stroke = (ax, ay, bx, by, color, weight = 1, dash = []) => {
      ctx.beginPath();
      ctx.strokeStyle = color;
      ctx.lineWidth = weight;
      ctx.setLineDash(dash);
      ctx.moveTo(ax, ay);
      ctx.lineTo(bx, by);
      ctx.stroke();
    };
    const text = (value, x, y, color, align = "left") => {
      ctx.fillStyle = color;
      ctx.textAlign = align;
      ctx.fillText(value, x, y);
    };
    const lastY = y(last.close);
    const pointColor = (c) => ((model.ticks ? c.side === "BUY" : c.close >= c.open) ? up : down);
    const lastColor = pointColor(last);
    for (let i = 0; i <= lines + 1; i++) {
      const v = (Math.ceil(low / step) + i) * step;
      if (v > high) break;
      const mid = Math.round(y(v)) + 0.5;
      stroke(5, mid, right, mid, grid);
      if (Math.abs(mid - lastY) > 15) text(axisPrice(v), w - 5, mid, quiet, "right");
    }
    const ticks = Math.ceil(plotted.length / Math.max(2, Math.floor(right / 96)));
    const multiDay = plotted[0].timestamp.slice(0, 10) !== last.timestamp.slice(0, 10);
    const tickText = (c) =>
      model.ticks
        ? c.timestamp.slice(11, 23)
        : multiDay
          ? c.timestamp.slice(5, 16).replace("T", " ")
          : c.timestamp.slice(11, 16);
    const tag = (value, cx, cy, bg, fg) => {
      const width = ctx.measureText(value).width + 14;
      const left = Math.max(0, Math.min(right - width, cx - width / 2));
      ctx.fillStyle = bg;
      ctx.beginPath();
      ctx.roundRect(left, cy - 10, width, 20, tagRadius);
      ctx.fill();
      text(value, left + width / 2, cy, fg, "center");
    };
    if (focus >= 0 && selected.status !== "accepted" && cursor < 0) {
      ctx.fillStyle = color(selected.status === "late" ? "blue" : "gold") + "1f";
      const width = Math.min(36, Math.max(9, slot));
      ctx.fillRect(x(focus) - width / 2, 10, width, bottom - 10);
    }
    const tagIndex = cursor >= 0 ? cursor : selected.status !== "accepted" ? focus : -1;
    const tagHalf = tagIndex < 0 ? 0 : ctx.measureText(tickText(plotted[tagIndex])).width / 2 + 9;
    const tagX = tagIndex < 0 ? -Infinity : Math.max(tagHalf, Math.min(right - tagHalf, x(tagIndex)));
    let lastTick = -8;
    const volume = Math.max(...plotted.map((c) => c.volume));
    const width = Math.max(2, Math.min(24, slot * 0.72));
    plotted.forEach((c, i) => {
      const center = x(i),
        color = pointColor(c);
      points.push(center);
      if (i % ticks === 0) {
        stroke(Math.round(center) + 0.5, 10, Math.round(center) + 0.5, bottom, grid + "94");
        const tick = tickText(c);
        const half = ctx.measureText(tick).width / 2;
        const pos = Math.max(half + 2, center);
        if (pos - half >= lastTick + 8 && pos + half < right && Math.abs(pos - tagX) > tagHalf + half + 4) {
          text(tick, pos, h - 10, quiet, "center");
          lastTick = pos + half;
        }
      }
      if (!line) {
        stroke(center, y(c.high), center, y(c.low), color, 1.1);
        ctx.fillStyle = color;
        ctx.fillRect(
          center - width / 2,
          Math.min(y(c.open), y(c.close)),
          width,
          Math.max(1.6, Math.abs(y(c.open) - y(c.close))),
        );
      }
      ctx.fillStyle = color + "77";
      const height = Math.max(1, (c.volume / volume) * (bottom - floor - 8));
      ctx.fillRect(center - width / 2, bottom - height, width, height);
    });
    const curve = (field, color, weight) => {
      ctx.beginPath();
      ctx.setLineDash([]);
      ctx.lineWidth = weight;
      ctx.strokeStyle = color;
      plotted.forEach((c, i) => ctx.lineTo(x(i), y(c[field])));
      ctx.stroke();
      if (plotted.length === 1) {
        ctx.fillStyle = color;
        ctx.fillRect(x(0) - 2, y(last[field]) - 2, 4, 4);
      }
    };
    if (line) curve("close", model.ticks ? color("accent") : up, 2);
    if (model.ticks) {
      ctx.fillStyle = color("accent");
      plotted.forEach((c, i) => {
        ctx.beginPath();
        ctx.arc(x(i), y(c.close), slot > 15 ? 3 : 1.7, 0, Math.PI * 2);
        ctx.fill();
      });
    }
    if (showVWAP) curve("vwap", color("gold"), 1.25);
    stroke(4, lastY, right, lastY, lastColor + "9a", 1, [3, 4]);
    ctx.fillStyle = lastColor;
    ctx.beginPath();
    ctx.roundRect(right, lastY - 9, w - right, 18, tagRadius);
    ctx.fill();
    text(fmtPrice(last.close), w - 5, lastY, "#111419", "right");
    text("UTC", w - 6, h - 9, "#8993a2", "right");

    if (cursor < 0 && focus >= 0 && selected.status !== "accepted") {
      const tint = color(selected.status === "late" ? "blue" : "gold");
      stroke(x(focus), 10, x(focus), bottom, tint, 1, [3, 4]);
      tag(tickText(plotted[focus]), x(focus), h - 11, tint, color("bg"));
    }
    if (cursor < 0) return;
    const c = plotted[cursor],
      center = x(cursor);
    const at = Math.max(10, Math.min(floor, cursorY ?? y(c.close)));
    const price = high - ((at - 10) * (high - low)) / (floor - 10);
    stroke(center, 8, center, bottom, quiet, 1, [4, 4]);
    stroke(5, at, right, at, quiet, 1, [4, 4]);
    ctx.fillStyle = color("panel");
    ctx.fillRect(right, Math.max(0, at - 12), w - right, 24);
    ctx.fillStyle = quiet;
    ctx.fillRect(right, at - 10, w - right, 20);
    text(axisPrice(price), w - 5, at, color("panel"), "right");
    tag(tickText(c), center, h - 11, quiet, color("bg"));
    ctx.fillStyle = pointColor(c);
    ctx.beginPath();
    ctx.arc(center, y(c.close), 3.5, 0, Math.PI * 2);
    ctx.fill();
    tip.hidden = false;
    tip.textContent = model.ticks
      ? "Arrival " +
        tickText(c) +
        " UTC\n" +
        c.side +
        "  " +
        compact(c.volume) +
        " @ " +
        fmtPrice(c.close) +
        "\n#" +
        c.id
      : c.timestamp.slice(0, 16).replace("T", " ") +
        " UTC\nVWAP  " +
        fmtPrice(c.vwap) +
        "\n" +
        format(c.trades) +
        (c.trades === 1 ? " trade" : " trades");
    tip.style.left =
      Math.max(
        0,
        Math.min(w - tip.offsetWidth, center > right * 0.55 ? center - tip.offsetWidth - 12 : center + 12),
      ) + "px";
  }

  function clear() {
    cursor = -1;
    cursorY = null;
    draw();
  }

  function locate(event) {
    if (!points.length) return;
    const rect = chart.getBoundingClientRect();
    const x = event.clientX - rect.left;
    cursor = points.reduce((j, p, i) => (Math.abs(p - x) < Math.abs(points[j] - x) ? i : j), 0);
    cursorY = event.clientY - rect.top;
  }
  let frame, touchStart;
  let scrubbed = false;
  chart.onpointerdown = (event) => {
    scrubbed = false;
    touchStart = event.pointerType === "touch" ? event.clientX : null;
  };
  chart.onpointermove = (event) => {
    if (touchStart != null) {
      if (Math.abs(event.clientX - touchStart) > 8) scrubbed = true;
      if (!scrubbed) return;
    }
    locate(event);
    if (!frame)
      frame = requestAnimationFrame(() => {
        frame = null;
        draw();
      });
  };
  // Touch releases implicit capture on pointerup. Leave a scrub preview
  // visible until the next tap, without seeking on the synthesized click.
  chart.onpointerup = () => { touchStart = null; };
  chart.onpointercancel = () => {
    touchStart = null;
    clear();
  };
  chart.onpointerleave = (event) => {
    if (event.pointerType !== "touch" && cursorY != null) clear();
  };
  chart.onblur = clear;
  chart.onclick = (event) => {
    if (scrubbed) return;
    locate(event);
    if (plotted[cursor]) onSelect(plotted[cursor].i);
  };
  chart.onkeydown = (event) => {
    if (event.key === "Escape") return clear();
    if (event.key === "Enter" && plotted[cursor]) return onSelect(plotted[cursor].i);
    if (!["ArrowLeft", "ArrowRight"].includes(event.key) || !points.length) return;
    event.preventDefault();
    cursorY = null;
    cursor =
      cursor < 0
        ? event.key === "ArrowLeft"
          ? points.length - 1
          : 0
        : Math.max(0, Math.min(points.length - 1, cursor + (event.key === "ArrowLeft" ? -1 : 1)));
    draw();
  };
  new ResizeObserver(draw).observe(chart.parentElement);
  return {
    update(next) {
      model = next;
      clear();
    },
  };
}
