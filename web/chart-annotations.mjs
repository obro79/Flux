// Market coordinates survive interval changes. Screen coordinates are used only
// for painting and picking, so the hit radius stays constant through zoom.
const ratios = [0, 0.236, 0.382, 0.5, 0.618, 0.786, 1];
const limit = 100;
const tools = new Set(["trend", "level", "measure", "rect", "fib"]);

export function validPoint(point) {
  return (
    Number.isFinite(point?.time) &&
    Math.abs(point.time) <= 8.64e15 &&
    Number.isFinite(point.price) &&
    point.price > 0 &&
    point.price <= Number.MAX_SAFE_INTEGER
  );
}

function load(key) {
  try {
    const raw = globalThis.localStorage?.getItem(key);
    if (!raw || raw.length > 64000) return [];
    const saved = JSON.parse(raw);
    if (!Array.isArray(saved)) return [];
    const point = ({ time, price }) => ({ time, price });
    return saved.slice(-limit).flatMap((item) => {
      if (!tools.has(item?.tool) || !validPoint(item.a)) return [];
      const level = item.tool === "level";
      if (!level && !validPoint(item.b)) return [];
      return [{ tool: item.tool, a: point(item.a), b: level ? null : point(item.b) }];
    });
  } catch {
    return [];
  }
}

// Only completed annotations are persisted. Undo snapshots share unchanged items.
export function annotations(market) {
  const key = "flux:drawings:v1:" + market;
  const undo = [],
    redo = [];
  return {
    items: load(key),
    undo,
    redo,
    add(item, visible) {
      // Never evict a hidden future drawing when replay fills the market's quota.
      if (this.items.length === limit && !visible(this.items[0])) return false;
      this.update("add", [...this.items, item]);
      return true;
    },
    update(action, next) {
      if (action === "clear") {
        undo.length = redo.length = 0;
        this.items = [];
      } else if (action === "undo" || action === "redo") {
        const from = action === "undo" ? undo : redo;
        if (!from.length) return;
        (from === undo ? redo : undo).push(this.items);
        this.items = from.pop();
      } else {
        undo.push(this.items);
        if (undo.length > limit) undo.shift();
        redo.length = 0;
        this.items = next.slice(-limit);
      }
      try {
        if (this.items.length) globalThis.localStorage?.setItem(key, JSON.stringify(this.items));
        else globalThis.localStorage?.removeItem(key);
      } catch {
        // Private browsing and quota failures must not interrupt in-memory editing.
      }
    },
  };
}

export function geometry(view, { tool, a, b }) {
  if (!validPoint(a) || (b && !validPoint(b))) return null;
  const x1 = view.x(a.time),
    y1 = view.y(a.price);
  const x2 = b ? view.x(b.time) : x1,
    y2 = b ? view.y(b.price) : y1;
  if (![x1, y1, x2, y2].every(Number.isFinite)) return null;
  const handles = [[x1, y1, "a"]];
  const lines = [];
  if (tool === "level") {
    lines.push([view.left, y1, view.right, y1]);
    handles[0][0] = (view.left + view.right) / 2;
  } else if (b) {
    handles.push([x2, y2, "b"]);
    if (tool === "rect" || tool === "measure") {
      lines.push([x1, y1, x2, y1], [x2, y1, x2, y2]);
      if (tool === "rect") {
        lines.push([x2, y2, x1, y2], [x1, y2, x1, y1]);
        handles.push([x1, y2, "ab"], [x2, y1, "ba"]);
      }
    } else if (tool === "fib") {
      for (const ratio of ratios) {
        // Retracements are fractions of the price move, even on a log axis.
        const price = ratio * a.price + (1 - ratio) * b.price;
        const y = view.y(price);
        lines.push([x1, y, x2, y, ratio, price]);
      }
    } else lines.push([x1, y1, x2, y2]);
  }
  return { x1, x2, y1, y2, handles, lines };
}

function distance(x, y, [x1, y1, x2, y2]) {
  const dx = x2 - x1,
    dy = y2 - y1;
  const t = ((x - x1) * dx + (y - y1) * dy) / (dx * dx + dy * dy || 1);
  const u = Math.max(0, Math.min(1, t));
  return Math.hypot(x - x1 - u * dx, y - y1 - u * dy);
}

function handleAt(handles, x, y, radius) {
  let nearest;
  for (const [px, py, part] of handles) {
    const gap = Math.hypot(x - px, y - py);
    if (gap <= radius) {
      radius = gap;
      nearest = part;
    }
  }
  return nearest;
}

export function pick(view, items, x, y, touch, selected) {
  // Selected handles are painted on top. Fills must not mask lines inside a zone.
  const radius = touch ? 14 : 8;
  if (selected && selected.tool !== "level") {
    const part = handleAt(geometry(view, selected)?.handles ?? [], x, y, radius);
    if (part) return { item: selected, part };
  }
  let zone;
  for (let i = items.length - 1; i >= 0; i--) {
    const item = items[i];
    const shape = geometry(view, item);
    if (!shape) continue;
    const { handles, lines, x1, x2, y1, y2 } = shape;
    const part = item.tool !== "level" && handleAt(handles, x, y, radius);
    if (part) return { item, part };
    if (lines.some((line) => distance(x, y, line) <= (touch ? 10 : 5))) return { item, part: "body" };
    if (
      !zone &&
      item.tool === "rect" &&
      x > Math.min(x1, x2) &&
      x < Math.max(x1, x2) &&
      y > Math.min(y1, y2) &&
      y < Math.max(y1, y2)
    )
      zone = { item, part: "body" };
  }
  return zone;
}

export function edit({ item, part, start, log }, point) {
  const { a, b } = item;
  if (part === "a" || part === "b") return { ...item, [part]: point };
  if (part === "ab") return { ...item, a: { ...a, time: point.time }, b: { ...b, price: point.price } };
  if (part === "ba") return { ...item, a: { ...a, price: point.price }, b: { ...b, time: point.time } };
  if (!b) return { ...item, a: point };
  const shift = (p) => ({
    time: p.time + (point.time - start.time),
    price: log ? p.price * (point.price / start.price) : p.price + (point.price - start.price),
  });
  return { ...item, a: shift(a), b: shift(b) };
}
