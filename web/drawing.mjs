import { annotations, geometry, pick, edit, validPoint } from "./chart-annotations.mjs";
import { formatPrice, marketKey } from "./catalog.mjs";

// Anchors stay in market coordinates across zoom, live updates and interval changes.
const blue = "#629bff";

function measurement(a, b, asset, priceDigits) {
  const delta = b.price - a.price;
  const sign = delta > 0 ? "+" : "";
  const change = (delta / a.price) * 100;
  const digits = change && Math.abs(change) < 0.01 ? 4 : 2;
  const percent = a.price > 0 ? ` (${sign}${change.toFixed(digits)}%)` : "";
  const seconds = Math.round(Math.abs(b.time - a.time) / 1000);
  const duration =
    seconds < 60
      ? `${seconds}s`
      : seconds < 3600
        ? `${Math.round(seconds / 60)}m`
        : `${Math.floor(seconds / 3600)}h ${Math.floor(seconds / 60) % 60}m`;
  return `${sign}${formatPrice(delta, asset, "", priceDigits)}${percent}   ${duration}`;
}

function label(view, text, px, py) {
  const { ctx, left, right, top, floor } = view;
  ctx.font = "500 11px Desk, monospace";
  ctx.textAlign = "left";
  ctx.textBaseline = "middle";
  const width = Math.min(ctx.measureText(text).width + 14, right - left);
  const x = Math.max(left, Math.min(right - width, px - width / 2));
  const y = Math.max(top, Math.min(floor - 21, py < top + 26 ? py + 5 : py - 26));
  ctx.fillStyle = "#233d69";
  ctx.fillRect(x, y, width, 21);
  ctx.fillStyle = "#edf1f8";
  ctx.fillText(text, x + 7, y + 11, width - 14);
}

function fibonacci(view, asset, lines) {
  const { ctx, top, floor, left, right } = view;
  ctx.font = "500 10px Desk, monospace";
  ctx.textAlign = "left";
  ctx.textBaseline = "middle";
  const occupied = [];
  // Label the two anchors first, then the deeper retracements if space permits.
  for (const i of [0, 6, 4, 2, 3, 1, 5]) {
    const [x1, y, x2, , ratio, price] = lines[i];
    if (y < top + 7 || y > floor - 7 || occupied.some((py) => Math.abs(py - y) < 15)) continue;
    const text = Math.round(ratio * 1000) / 10 + "%  " + formatPrice(price, asset, "", view.digits);
    const width = Math.min(right - left, ctx.measureText(text).width + 10);
    const end = Math.max(x1, x2);
    const x = Math.max(left, Math.min(right - width, end + width + 8 <= right ? end + 8 : end - width - 8));
    ctx.fillStyle = "#101e3af2";
    ctx.fillRect(x, y - 7, width, 14);
    ctx.fillStyle = ratio === 0.618 ? "#89dafc" : "#d6e4ff";
    ctx.fillText(text, x + 5, y, width - 10);
    occupied.push(y);
  }
}

function draw(view, item, asset, selected, preview = false) {
  const { ctx, left, right, top, floor } = view;
  const { tool, a, b } = item;
  const shape = geometry(view, item);
  if (!shape) return;
  const { x1, x2, y1, y2, handles, lines } = shape;
  if (tool !== "level" && (Math.max(x1, x2) < left || Math.min(x1, x2) > right)) return;
  if (Math.max(y1, y2) < top || Math.min(y1, y2) > floor) return;
  const color = selected ? "#9fc1ff" : blue;
  if (b && (tool === "measure" || tool === "rect" || tool === "fib")) {
    ctx.fillStyle = tool === "fib" ? "#629bff10" : "#629bff20";
    ctx.fillRect(x1, y1, x2 - x1, y2 - y1);
  }
  ctx.lineWidth = selected ? 1.75 : 1.25;
  ctx.setLineDash(preview ? [4, 3] : []);
  for (const [ax, ay, bx, by, ratio] of lines) {
    ctx.strokeStyle = ratio === 0.618 ? "#55bae8" : color;
    ctx.beginPath();
    ctx.moveTo(ax, ay);
    ctx.lineTo(bx, by);
    ctx.stroke();
  }
  if (tool === "level") label(view, formatPrice(a.price, asset, "", view.digits), right, y1);
  if (tool === "measure" && b)
    label(view, measurement(a, b, asset, view.digits), (x1 + x2) / 2, Math.min(y1, y2));
  if (tool === "fib" && b) fibonacci(view, asset, lines);
  if (tool === "level" && !selected) return;
  for (const [x, y] of handles) {
    ctx.fillStyle = color;
    if (selected) {
      ctx.fillRect(x - 4.5, y - 4.5, 9, 9);
      ctx.fillStyle = "#101e3a";
    }
    ctx.fillRect(x - 2.5, y - 2.5, 5, 5);
  }
}

export function attachDrawing(plot, tools, message) {
  const { canvas } = plot;
  const doc = canvas.ownerDocument;
  const markets = new Map();
  const buttons = tools.querySelectorAll("button[data-tool]");
  const { touchAction, cursor } = canvas.style;
  let state = { items: [], undo: [], redo: [] };
  let activeAsset, view, anchor, hover, selected, drag;
  let tool = "cursor",
    keyboard = false,
    magnet = false,
    lastInteraction = -Infinity;

  // A level extends left across the whole chart, but it only exists from
  // its anchor onwards. A two-point drawing requires both observations.
  const cutoff = () => (plot.replay ? (plot.bars?.at(-1)?.time ?? -Infinity) : Infinity);
  const visible = ({ a, b }) => a.time <= cutoff() && (!b || b.time <= cutoff());
  const marks = () => (plot.replay ? state.items.filter(visible) : state.items);
  let lastCutoff = Infinity;
  function canRestore(name) {
    const next = state[name].at(-1);
    if (!next || !plot.replay) return !!next;
    // Snapshots share unchanged objects. A history step must leave all
    // hidden drawings intact and must not bring a future edit into view.
    const hidden = state.items.filter((item) => !visible(item));
    const after = next.filter((item) => !visible(item));
    return hidden.length === after.length && hidden.every((item, i) => item === after[i]);
  }

  function update(redraw = true) {
    plot.hasAnnotations = marks().length > 0;
    plot.selectedAnnotation = !!selected;
    if (tools.dataset) {
      if (selected) tools.dataset.selected = "true";
      else delete tools.dataset.selected;
    }
    for (const button of buttons) {
      const name = button.dataset.tool;
      if (name === "undo") button.disabled = !drag && !anchor && !canRestore(name);
      else if (name === "redo") button.disabled = !canRestore(name);
      else if (name === "clear") button.disabled = !plot.hasAnnotations || !state.items.every(visible);
      else if (name === "remove") button.disabled = !selected;
      else button.setAttribute("aria-pressed", String(name === "magnet" ? magnet : name === tool));
    }
    if (redraw) plot.redraw();
  }

  function select(next, item = null) {
    if (drag && canvas.hasPointerCapture?.(drag.id)) canvas.releasePointerCapture(drag.id);
    if (keyboard) plot.cursor = null;
    keyboard = false;
    tool = next;
    selected = item;
    anchor = hover = drag = null;
    plot.drawing = tool !== "cursor";
    canvas.style.touchAction = plot.drawing ? "none" : touchAction;
    canvas.style.cursor = cursor;
    update();
  }

  function action(name, fromKeyboard = false) {
    if (name === "magnet") {
      magnet = !magnet;
      update();
      return;
    }
    if (name === "remove") {
      if (!selected || !visible(selected)) return;
      state.update(
        name,
        state.items.filter((item) => item !== selected),
      );
    } else if (name === "clear") {
      if (!state.items.every(visible)) return;
      state.update(name);
    } else if (name === "undo" || name === "redo") {
      if (drag || anchor) return plot.cancelDrawing();
      if (!canRestore(name)) return;
      state.update(name);
    } else {
      select(name === tool ? "cursor" : name);
      if (plot.drawing && fromKeyboard) {
        canvas.focus();
        if (positionKey()) message("Arrow keys to move · Enter to place · Esc to cancel");
      } else if (plot.drawing)
        message(tool === "level" ? "Select a price on the chart" : "Select two points on the chart");
      return;
    }
    select("cursor");
  }
  plot.cancelDrawing = () => select("cursor");
  plot.markClose = ({ time, close }) => {
    const level = { tool: "level", a: { time, price: close }, b: null };
    if (!validPoint(level.a) || !visible(level)) return;
    if (!state.add(level, visible))
      return message("Drawing limit reached. Remove a drawing or return to live.");
    select("cursor", level);
  };
  for (const button of buttons)
    button.addEventListener("click", (e) => action(button.dataset.tool, e.detail === 0));

  const unavailable = () => canvas.hidden || doc.querySelector?.("dialog[open]");
  function inside({ offsetX: x, offsetY: y }) {
    return (
      view && plot.bars?.length !== 0 && x >= view.left && x <= view.right && y >= view.top && y <= view.floor
    );
  }
  function point(event, snap = magnet) {
    const x = Math.max(view.left, Math.min(view.right, event.offsetX));
    const y = Math.max(view.top, Math.min(view.floor, event.offsetY));
    const target = snap && view.snap?.(x, y);
    if (validPoint(target) && target.time <= cutoff()) return { time: target.time, price: target.price };
    const raw = { time: view.timeAt(x), price: view.priceAt(y) };
    return validPoint(raw) && raw.time <= cutoff() ? raw : null;
  }
  const hit = (e) =>
    pick(
      view,
      marks(),
      e.offsetX,
      e.offsetY,
      e.pointerType === "touch",
      selected && visible(selected) ? selected : null,
    );

  // Claim only an existing mark. Blank space belongs to the plot's pan and crosshair.
  canvas.addEventListener(
    "pointerdown",
    (e) => {
      if (unavailable() || plot.drawing || drag || e.button !== 0 || e.isPrimary === false) return;
      const target = inside(e) && hit(e);
      if (!target) {
        if (selected) select("cursor");
        return;
      }
      const start = point(e, false);
      if (!start) return;
      e.stopImmediatePropagation();
      e.preventDefault();
      canvas.focus?.({ preventScroll: true });
      canvas.setPointerCapture?.(e.pointerId);
      drag = {
        ...target,
        id: e.pointerId,
        x: e.offsetX,
        y: e.offsetY,
        start,
        log: plot.settings?.scale === "log",
      };
      selected = target.item;
      plot.cursor = null;
      canvas.style.cursor = "grabbing";
      update();
    },
    true,
  );

  // Touch-action is fixed before pointerdown. Cancel native scrolling only
  // when this particular touch landed on a drawing, never on empty chart space.
  canvas.addEventListener(
    "touchstart",
    (e) => {
      if (drag && !unavailable() && e.cancelable) e.preventDefault();
    },
    { passive: false },
  );

  function move(e) {
    if (!drag.draft && Math.hypot(e.offsetX - drag.x, e.offsetY - drag.y) < 3) return;
    const target = point(e, magnet && (drag.part !== "body" || !drag.item.b));
    const next = target && edit(drag, target);
    drag.draft = next && validPoint(next.a) && (!next.b || validPoint(next.b)) && visible(next) ? next : null;
  }

  canvas.addEventListener(
    "pointermove",
    (e) => {
      if (unavailable() || e.isPrimary === false) return;
      if (drag) {
        if (e.pointerId !== drag.id) return;
        e.stopImmediatePropagation();
        move(e);
        plot.redraw();
      } else if (plot.drawing) {
        if (keyboard) plot.cursor = null;
        keyboard = false;
        hover = inside(e) ? point(e) : null;
        plot.redraw();
      } else if (e.pointerType !== "touch") {
        const target = !e.buttons && inside(e) && hit(e);
        canvas.style.cursor = target ? (target.part === "body" ? "move" : "grab") : cursor;
      }
    },
    true,
  );

  canvas.addEventListener(
    "pointerup",
    (e) => {
      if (!drag || e.pointerId !== drag.id) return;
      e.stopImmediatePropagation();
      if (unavailable() || !visible(drag.item)) return plot.cancelDrawing();
      move(e);
      const { item, draft } = drag;
      if (draft)
        state.update(
          "edit",
          state.items.map((entry) => (entry === item ? draft : entry)),
        );
      lastInteraction = e.timeStamp;
      select("cursor", draft ?? item);
    },
    true,
  );
  for (const type of ["pointercancel", "lostpointercapture"]) {
    canvas.addEventListener(type, (e) => {
      if (drag && e.pointerId === drag.id) select("cursor", selected);
    });
  }
  canvas.addEventListener("pointerleave", () => {
    if (!drag) canvas.style.cursor = cursor;
    if (!hover || keyboard) return;
    hover = null;
    plot.redraw();
  });
  canvas.addEventListener("click", (e) => {
    if (unavailable() || !plot.drawing || !inside(e)) return;
    const here = point(e);
    if (!here) return;
    lastInteraction = e.timeStamp;
    place(here);
  });

  function place(here) {
    if (tool !== "level" && !anchor) {
      anchor = here;
      hover = null;
      if (keyboard) message("First point placed. Move and press Enter again.");
      update();
      return;
    }
    const item = { tool, a: anchor ?? here, b: anchor ? here : null };
    if (!visible(item)) return plot.cancelDrawing();
    if (!state.add(item, visible)) {
      message("Drawing limit reached. Remove a drawing or return to live.");
      return plot.cancelDrawing();
    }
    if (keyboard) message("Drawing placed. Delete to remove.");
    select("cursor", item);
  }

  // Follow actual visible candles, skipping gaps. Keep vertical steps in
  // screen space so linear and logarithmic charts feel the same.
  function positionKey(key) {
    if (!view || !plot.view || !plot.bars?.length) {
      message("Waiting for market prices");
      return null;
    }
    const { first, lastIndex } = plot.view;
    const bars = plot.bars.slice(first, lastIndex + 1);
    const current = hover ?? anchor;
    const time = current?.time ?? bars.at(-1)?.time;
    let bar;
    if (key === "ArrowLeft") bar = bars.findLast((b) => b.time < time) ?? bars[0];
    else if (key === "ArrowRight") bar = bars.find((b) => b.time > time) ?? bars.at(-1);
    else bar = bars.find((b) => b.time >= time) ?? bars.at(-1);
    if (!bar) return null;
    const x = view.x(bar.time);
    const price = current?.price ?? bar.close;
    const direction = key === "ArrowUp" ? 1 : key === "ArrowDown" ? -1 : 0;
    let y = view.y(price) - direction * 3;
    if (magnet && direction) {
      const prices = [bar.open, bar.high, bar.low, bar.close].sort((a, b) => direction * (a - b));
      y = view.y(prices.find((value) => (value - price) * direction > 0) ?? price);
    }
    // Do not lose quote precision by projecting an unchanged price twice.
    const next =
      !magnet && !direction && y >= view.top && y <= view.floor
        ? { time: bar.time, price }
        : point({ offsetX: x, offsetY: y });
    if (!validPoint(next) || bar.time > cutoff()) return null;
    keyboard = true;
    hover = { time: bar.time, price: next.price };
    plot.cursor = { x, y: view.y(hover.price) };
    plot.redraw();
    return hover;
  }

  canvas.addEventListener(
    "keydown",
    (e) => {
      if (
        unavailable() ||
        e.defaultPrevented ||
        e.isComposing ||
        e.altKey ||
        e.ctrlKey ||
        e.metaKey ||
        e.shiftKey
      )
        return;
      if (!plot.drawing && !(selected && e.key === "Enter" && e.repeat)) return;
      if (!["ArrowLeft", "ArrowRight", "ArrowUp", "ArrowDown", "Enter"].includes(e.key)) return;
      e.preventDefault();
      // Completion switches back to the cursor before the candle menu sees Enter.
      e.stopImmediatePropagation();
      if (e.key === "Enter" && e.repeat) return;
      const next = positionKey(e.key);
      if (!next) return;
      if (e.key === "Enter") place(next);
      else {
        const time = new Date(next.time).toISOString().slice(5, 16).replace("T", " ");
        message(time + " UTC · " + formatPrice(next.price, activeAsset, "$", view.digits));
      }
    },
    true,
  );
  canvas.addEventListener(
    "dblclick",
    (e) => {
      if (e.timeStamp - lastInteraction < 500) e.stopImmediatePropagation();
    },
    true,
  );

  doc.addEventListener(
    "keydown",
    (e) => {
      if (
        unavailable() ||
        canvas.getClientRects?.().length === 0 ||
        e.defaultPrevented ||
        e.isComposing ||
        e.altKey ||
        e.target.closest?.("dialog,input,textarea,select,[contenteditable],#replayStrip") ||
        doc.querySelector?.(".chart-menu:not([hidden]), #studyPanel:not([hidden])")
      )
        return;
      let name;
      if (e.ctrlKey || e.metaKey) {
        const key = e.key.toLowerCase();
        if (key === "z") name = e.shiftKey ? "redo" : "undo";
        else if (key === "y" && !e.shiftKey) name = "redo";
        if (!name || (!drag && !anchor && !canRestore(name))) return;
      } else if (e.key === "Escape" && (plot.drawing || selected)) name = "cursor";
      else if (selected && (e.key === "Delete" || e.key === "Backspace")) name = "remove";
      else return;
      e.preventDefault();
      e.stopImmediatePropagation();
      action(name);
    },
    true,
  );

  plot.onDraw = (frame) => {
    view = frame;
    if (lastCutoff !== cutoff()) {
      lastCutoff = cutoff();
      if (
        (selected && !visible(selected)) ||
        (drag?.draft && !visible(drag.draft)) ||
        anchor?.time > lastCutoff ||
        hover?.time > lastCutoff
      )
        plot.cancelDrawing();
      else update(false);
    }
    const { ctx, left, right, top, floor } = frame;
    if (right <= left || floor <= top) return;
    ctx.save();
    ctx.beginPath();
    ctx.rect(left, top, right - left, floor - top);
    ctx.clip();
    for (const item of marks()) {
      if (item !== selected) draw(frame, item, activeAsset, false);
    }
    if (selected) draw(frame, drag?.draft ?? selected, activeAsset, true);
    if (anchor || hover)
      draw(frame, { tool, a: anchor ?? hover, b: anchor && hover }, activeAsset, false, true);
    ctx.restore();
  };

  select("cursor");
  return function setDrawingMarket(venue, asset) {
    const key = marketKey(venue, asset);
    if (!key || markets.get(key) === state) return;
    if (!markets.has(key)) markets.set(key, annotations(key));
    state = markets.get(key);
    activeAsset = asset;
    view = null;
    select("cursor");
  };
}
