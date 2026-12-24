import { priceDecimals, priceDigits, priceFormat } from "./catalog.mjs";

// Prices run left to right. Accumulate each side outward from the spread.
const surface = "#0b0c0e",
  edge = "#26282d",
  muted = "#9299a6",
  ink = "#f2f4f7";
const bid = "#20bb8a",
  ask = "#f3546c";
const size = new Intl.NumberFormat("en-US", { maximumSignificantDigits: 5 });
const clamp = (value, min, max) => Math.max(min, Math.min(max, value));

function levels(rows, side, color) {
  let total = 0;
  const points = [];
  for (const [price, amount] of rows ?? []) {
    if (!Number.isFinite(price) || !Number.isFinite(amount) || price <= 0 || amount <= 0) continue;
    total += amount;
    points.push({ price, total, side, color });
  }
  return points;
}

function spacing(raw) {
  const unit = 10 ** Math.floor(Math.log10(raw));
  return unit * ([1, 2, 2.5, 5, 10].find((n) => n * unit >= raw) ?? 10);
}

export class DepthPlot {
  constructor(canvas) {
    this.asset = "BTC";
    this.canvas = canvas;
    this.ctx = canvas.getContext("2d");
    this.update(null);
    canvas.tabIndex = 0;
    canvas.setAttribute("role", "img");
    canvas.setAttribute(
      "aria-description",
      "Left and right arrows inspect visible price levels. Escape clears selection.",
    );
    canvas.onpointerdown = canvas.onpointermove = (event) => {
      if (!event.isPrimary) return;
      this.pointer = event.offsetX;
      this.index = null;
      this.redraw();
    };
    canvas.onpointerup = (event) => {
      if (event.isPrimary && event.pointerType === "touch") canvas.focus({ preventScroll: true });
    };
    canvas.onpointercancel = (event) => {
      if (event.isPrimary) this.clearSelection();
    };
    canvas.onpointerleave = (event) => {
      if (event.pointerType === "touch") return;
      this.pointer = null;
      this.redraw();
    };
    canvas.onblur = () => this.clearSelection();
    canvas.onkeydown = (event) => {
      if (!this.points.length || event.metaKey || event.ctrlKey || event.altKey) return;
      const last = this.points.length - 1;
      const current = this.index ?? this.hover;
      switch (event.key) {
        case "Home":
          this.index = 0;
          break;
        case "End":
          this.index = last;
          break;
        case "ArrowLeft":
          this.index = Math.max(0, (current ?? this.bids.length) - 1);
          break;
        case "ArrowRight":
          this.index = Math.min(last, (current ?? this.bids.length - 1) + 1);
          break;
        case "Escape":
          this.clearSelection();
          break;
        default:
          return;
      }
      event.preventDefault();
      this.pointer = this.hover = null;
      this.redraw();
    };
    new ResizeObserver(() => this.redraw()).observe(canvas);
    document.fonts.ready.then(() => this.redraw());
  }

  setAsset(asset) {
    this.asset = asset;
    this.redraw();
  }
  clearSelection() {
    this.index = this.pointer = this.hover = null;
    this.redraw();
  }

  update(book, state) {
    this.waiting = state === "offline" ? "Order book offline" : "Waiting for order book";
    this.bids = levels(book?.bids, "Bid", bid);
    this.asks = levels(book?.asks, "Ask", ask);
    this.points = [...this.bids].reverse().concat(this.asks);
    this.digits = this.points.reduce((digits, point) => priceDigits(point.price, digits), 0);
    if (!this.points.length) this.clearSelection();
    else if (this.index != null) this.index = Math.min(this.index, this.points.length - 1);
    this.redraw();
  }

  redraw() {
    if (this.frame) return;
    this.frame = requestAnimationFrame(() => {
      this.frame = null;
      this.draw();
    });
  }

  draw() {
    const { canvas, ctx: c, bids, asks, points } = this;
    const w = canvas.clientWidth,
      h = canvas.clientHeight;
    if (!w || !h) return; // ResizeObserver repaints the newly shown tab.
    const dpr = window.devicePixelRatio || 1;
    if (canvas.width !== Math.round(w * dpr)) canvas.width = Math.round(w * dpr);
    if (canvas.height !== Math.round(h * dpr)) canvas.height = Math.round(h * dpr);
    c.setTransform(dpr, 0, 0, dpr, 0, 0);
    c.fillStyle = surface;
    c.fillRect(0, 0, w, h);
    const compact = w < 520;
    c.font = "500 " + (compact ? "10.5" : "11.5") + "px Desk, monospace";
    c.textBaseline = "middle";
    const width = (text) => Math.ceil(c.measureText(text).width);
    const label = (text, x, y, color = muted, align = "left") => {
      c.fillStyle = color;
      c.textAlign = align;
      c.fillText(text, x, y);
    };
    const line = (x, y, x2, y2, color = edge) => {
      c.lineWidth = 1;
      c.strokeStyle = color;
      c.beginPath();
      c.moveTo(x, y);
      c.lineTo(x2, y2);
      c.stroke();
    };
    if (!points.length) {
      label(this.waiting, w / 2, h / 2, muted, "center");
      canvas.setAttribute("aria-label", this.waiting);
      return;
    }

    const min = points[0].price,
      max = points.at(-1).price;
    const decimals = Math.max(this.digits, priceDecimals(this.asset));
    const range = max - min || 10 ** -decimals;
    const price = priceFormat(decimals);
    const peak = Math.max(bids.at(-1)?.total ?? 0, asks.at(-1)?.total ?? 0);
    const left = compact ? 10 : 18;
    const right = w - Math.max(50, width(size.format(peak)) + 18);
    const top = compact ? 48 : 43,
      bottom = h - 30;
    if (right <= left || bottom <= top) return;
    const x = (p) => left + (max === min ? 0.5 : (p - min) / range) * (right - left - 10);
    const y = (n) => bottom - (n / peak) * (bottom - top - 6);
    const tick = spacing(peak / Math.max(2, (bottom - top) / 43));
    for (let i = 0; i < 100 && i * tick <= peak; i++) {
      const yy = Math.round(y(i * tick)) + 0.5;
      line(0, yy, right, yy);
      label(size.format(i * tick), w - 6, yy, muted, "right");
    }
    // A one-tick spread has no meaningful intermediate labels.
    const unit = 10 ** -decimals;
    const step = Math.max(unit, spacing((range * (width(price.format(max)) + 24)) / (right - left - 10)));
    const first = max === min ? min : Math.ceil(min / step - 1e-7) * step;
    let labelEnd = 0;
    for (let i = 0; i < 100 && first + i * step <= max + unit * 1e-7; i++) {
      const value = first + i * step;
      const xx = Math.round(x(value)) + 0.5;
      line(xx, top, xx, bottom);
      const text = price.format(value),
        pad = width(text) / 2 + 4;
      const center = clamp(xx, pad, right - pad);
      if (center - pad < labelEnd) continue;
      label(text, center, bottom + 15, muted, "center");
      labelEnd = center + pad;
    }
    line(right + 0.5, top, right + 0.5, h);
    label("USD", (right + w) / 2, bottom + 15, muted, "center");

    function staircase(side, color) {
      if (!side.length) return;
      const firstX = x(side[0].price);
      const path = new Path2D();
      path.moveTo(firstX, bottom);
      let previous = bottom;
      for (const point of side) {
        const xx = Math.round(x(point.price)) + 0.5;
        path.lineTo(xx, previous);
        previous = y(point.total);
        path.lineTo(xx, previous);
      }
      const fill = c.createLinearGradient(0, top, 0, bottom);
      fill.addColorStop(0, color + "52");
      fill.addColorStop(1, color + "12");
      c.strokeStyle = color;
      c.lineWidth = 1.6;
      c.stroke(path);
      path.lineTo(x(side.at(-1).price), bottom);
      path.closePath();
      c.fillStyle = fill;
      c.fill(path);
      if (side.length === 1) {
        c.fillStyle = color;
        c.fillRect(firstX - 2, previous - 2, 5, 5);
      }
    }
    staircase(bids, bid);
    staircase(asks, ask);

    const askLabel = "Asks " + asks.length;
    const bidLabel = "Bids " + bids.length;
    const available = w - width(askLabel) - width(bidLabel) - 52;
    const caption =
      ["Visible depth only · Cumulative size", "Visible depth only", "Visible only"].find(
        (text) => width(text) <= available,
      ) ?? "Visible";
    label(caption, 12, 17);
    label(askLabel, w - 12, 17, ask, "right");
    label(bidLabel, w - width(askLabel) - 28, 17, bid, "right");
    let description = caption + ". " + bids.length + " bids and " + asks.length + " asks.";
    this.hover = null;
    if (this.pointer != null) {
      let distance = Infinity;
      points.forEach((p, i) => {
        const delta = Math.abs(this.pointer - x(p.price));
        if (delta < distance) {
          this.hover = i;
          distance = delta;
        }
      });
    }
    const focus = points[this.index ?? this.hover];
    if (focus) {
      const xx = x(focus.price),
        yy = y(focus.total);
      c.setLineDash([4, 4]);
      line(xx, top, xx, bottom, muted);
      line(xx, yy, right, yy, muted);
      c.setLineDash([]);
      c.fillStyle = ink;
      c.fillRect(Math.round(xx) - 2, Math.round(yy) - 2, 5, 5);
      const amount = size.format(focus.total),
        value = price.format(focus.price);
      const prefix = focus.side + " $" + value;
      const full = prefix + " · Cumulative " + amount;
      const detail = width(full) + 22 <= w ? full : prefix + " · Σ " + amount;
      const tw = width(detail) + 18;
      const tx = clamp(xx + tw + 14 < right ? xx + 12 : xx - tw - 12, 2, w - tw - 2);
      const ty = clamp(yy - 37, top - 6, bottom - 30);
      c.fillStyle = "#191b20";
      c.fillRect(tx, ty, tw, 27);
      c.fillStyle = focus.color;
      c.fillRect(tx, ty, 2, 27);
      label(detail, tx + 9, ty + 14, ink);
      description += " " + detail;
    }
    canvas.setAttribute("aria-label", description);
  }
}
