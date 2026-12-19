const clamp = (value, min, max) => Math.max(min, Math.min(max, value));
const count = (plot) => plot.count ?? plot.defaultCount();
const modified = (event) => event.ctrlKey || event.metaKey || event.altKey;

function lastBar(plot) {
  const { bars, end } = plot;
  const index = end == null ? -1 : bars.findLastIndex((bar) => bar.time <= end);
  return index < 0 ? bars.length - 1 : index;
}

// Match the crosshair's nearest visible candle and break ties toward the
// later one. Input can repeat before the next paint updates view.lastIndex.
function nearestBar(plot, last, x, span) {
  const { bars, view } = plot;
  const end = bars[last].time;
  const time = end + ((x - view.right) / view.step) * view.interval;
  let i = last;
  while (i > 0 && bars[i - 1].time >= end - span && time - bars[i - 1].time < bars[i].time - time) i--;
  return i;
}

// Stop panning once the first observed bar fits. Use UTC time for the
// viewport but always put a real observation at its right edge.
function setEnd(plot, index) {
  const { bars, view } = plot;
  const limit = bars[0].time + (count(plot) - 1) * view.interval;
  const earliest = bars.findLastIndex((bar) => bar.time <= limit);
  const last = Math.max(earliest, index);
  plot.end = last >= bars.length - 1 ? null : bars[last].time;
}

export function zoomChart(plot, factor, anchorX) {
  if (!(factor > 0 && Number.isFinite(factor))) return;
  const before = count(plot);
  const after = clamp(Math.round(before * factor), 12, 240);
  const { view, bars } = plot;
  plot.count = after;
  if (view && bars.length) {
    let index = lastBar(plot);
    if (Number.isFinite(anchorX)) {
      // PricePlot reserves a few extra slots beyond the newest candle.
      // At pixel x, changing the count by n shifts time by n * (1 - x/scale).
      const anchor = nearestBar(plot, index, anchorX, (before - 1) * view.interval);
      const weight = 1 - clamp(anchorX, 0, view.scale) / view.scale;
      const target = bars[index].time + (after - before) * weight * view.interval;
      const left = bars.findLastIndex((bar) => bar.time <= target);
      index = Math.max(anchor, left);
      if (index + 1 < bars.length && bars[index + 1].time - target <= target - bars[index].time) index++;
      // Across a long gap the closest endpoint can hide the selected candle.
      const limit = bars[anchor].time + (after - 1) * view.interval;
      while (bars[index].time > limit) index--;
    }
    setEnd(plot, index);
  }
  if (plot.cursor?.time == null) plot.cursor = null;
  plot.ui.onManual?.();
  plot.redraw();
}

function navigate(plot, key) {
  const { bars, cursor, view } = plot;
  const { interval, right, step } = view;
  const last = lastBar(plot);
  const span = (count(plot) - 1) * interval;
  let index = 0;
  if (key !== "Home") {
    if (cursor?.time != null) {
      index = bars.findIndex((bar) => bar.time === cursor.time);
      if (index < 0) index = last;
    } else index = cursor && !cursor.expired ? nearestBar(plot, last, cursor.x, span) : last;
    index = clamp(index + (key === "ArrowRight" ? 1 : -1), 0, bars.length - 1);
  }
  const selected = bars[index].time;
  if (selected < bars[last].time - span) {
    setEnd(
      plot,
      bars.findLastIndex((bar) => bar.time <= selected + span),
    );
  } else if (index > last) {
    setEnd(plot, index);
  }
  plot.cursor = { time: selected, x: right - ((bars[lastBar(plot)].time - selected) / interval) * step };
  plot.redraw();
}

export function attachChartNavigation(plot) {
  const { canvas } = plot;
  let drag = null;
  const ready = () => plot.view && plot.bars.length && !plot.drawing;
  const reset = () => {
    drag = null;
    plot.ui.onManual?.();
    plot.reset();
  };

  canvas.addEventListener("keydown", (event) => {
    if (!ready() || event.defaultPrevented || modified(event) || event.target !== canvas) return;
    const { key } = event;
    if (key === "ArrowLeft" || key === "ArrowRight" || key === "Home") navigate(plot, key);
    else if (key === "End") {
      plot.end = plot.cursor = null;
      plot.redraw();
    } else if (key === "+" || key === "=") zoomChart(plot, 0.8);
    else if (key === "-") zoomChart(plot, 1.25);
    else if (key === "Escape") reset();
    else return;
    event.preventDefault();
  });

  canvas.addEventListener(
    "wheel",
    (event) => {
      if (!event.shiftKey || modified(event) || event.defaultPrevented || !ready()) return;
      const delta = event.deltaY || event.deltaX;
      if (!delta) return;
      event.preventDefault();
      zoomChart(plot, delta > 0 ? 1.16 : 0.86, event.offsetX);
    },
    { passive: false },
  );

  canvas.addEventListener("dblclick", (event) => {
    if (ready() && !event.defaultPrevented && !modified(event)) reset();
  });

  const clear = () => {
    drag = plot.cursor = null;
    plot.redraw();
  };
  canvas.addEventListener("pointerdown", (event) => {
    if (!ready() || event.defaultPrevented || event.button !== 0) return;
    if (!event.isPrimary) {
      if (event.pointerType === "touch" && drag) clear();
      return;
    }
    canvas.setPointerCapture(event.pointerId);
    const selection = plot.cursor?.time != null ? plot.cursor : null;
    drag = { id: event.pointerId, x: event.clientX, y: event.clientY, index: lastBar(plot), selection };
    if (event.pointerType === "touch") {
      const bar = plot.candleAt(event.offsetX);
      plot.cursor = bar ? { time: bar.time, x: plot.view.x(bar.time) } : null;
    } else plot.cursor = { x: event.offsetX, y: event.offsetY };
    plot.redraw();
  });

  canvas.addEventListener("pointermove", (event) => {
    if (!ready() || !event.isPrimary || (drag && drag.id !== event.pointerId)) return;
    if (!drag && event.pointerType === "touch") return;
    if (drag) {
      const dx = drag.x - event.clientX;
      // Keep native vertical scroll and pinch zoom. A tap may move a few
      // pixels before release, especially on a touch screen.
      if (!drag.panning) {
        if (Math.abs(dx) <= 3 || Math.abs(dx) < Math.abs(event.clientY - drag.y)) return;
        drag.panning = true;
      }
      setEnd(plot, drag.index + Math.round(dx / plot.view.step));
      plot.cursor = drag.selection;
    } else plot.cursor = { x: event.offsetX, y: event.offsetY };
    plot.redraw();
  });

  canvas.addEventListener("pointerup", (event) => {
    if (drag?.id !== event.pointerId) return;
    drag = null;
    if (event.pointerType === "touch" && plot.cursor) canvas.focus({ preventScroll: true });
  });
  for (const type of ["pointercancel", "lostpointercapture"]) {
    canvas.addEventListener(type, (event) => {
      if (drag?.id === event.pointerId) clear();
    });
  }
  canvas.addEventListener("blur", (event) => {
    // Keep the inspected bar on the canvas when opening settings to save a PNG.
    if (plot.cursor?.time != null && event.relatedTarget?.closest?.("#chartOptions, #chartMenu")) {
      drag = null;
      return;
    }
    clear();
  });
  canvas.addEventListener("pointerleave", (event) => {
    if (!drag && event.pointerType !== "touch" && plot.cursor && plot.cursor.time == null) clear();
  });
}
