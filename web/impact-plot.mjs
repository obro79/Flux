const muted = "#9299a6";
const compact = new Intl.NumberFormat("en-US", { notation: "compact", maximumSignificantDigits: 4 });
const tickText = (n) => (n > 0 && n < 0.0001 ? Number(n.toPrecision(3)).toString() : compact.format(n));
const clean = (n) => Number(n.toPrecision(15));

function spacing(raw) {
  const unit = 10 ** Math.floor(Math.log10(raw));
  return unit * ([1, 2, 2.5, 5, 10].find((n) => n * unit >= raw) ?? 10);
}

// Average adverse price differences directly to preserve small moves near the best.
function curve(rows, fill, color) {
  let total = 0;
  let impact = 0;
  const levels = rows.map(([price, size]) => {
    const marginal = (Math.abs(price - fill.best) / fill.best) * 10000;
    total += size;
    impact += (marginal - impact) * (size / total);
    return { total, marginal, impact };
  });
  return { levels, total, impact, fill, color };
}

export class ImpactPlot {
  constructor(canvas, onPickQuantity) {
    this.canvas = canvas;
    this.ctx = canvas.getContext("2d");
    canvas.tabIndex = 0;
    canvas.setAttribute("role", "slider");
    canvas.setAttribute("aria-label", "Order size for market impact");
    canvas.setAttribute("aria-valuemin", "0");
    canvas.onclick = (event) => {
      if (!this.scale || !event.detail) return;
      const { left, right, max } = this.scale;
      const fraction = (event.offsetX - left) / (right - left);
      onPickQuantity(clean(max * Math.min(1, Math.max(1 / (right - left), fraction))));
    };
    canvas.onkeydown = (event) => {
      if (!this.scale || event.metaKey || event.ctrlKey || event.altKey) return;
      const { left, right, max } = this.scale;
      const step = max / 100;
      const current = Math.min(this.quantity, max);
      const min = Math.min(max / (right - left), current);
      const choices = {
        Home: min,
        End: max,
        ArrowLeft: current - step,
        ArrowDown: current - step,
        ArrowRight: current + step,
        ArrowUp: current + step,
      };
      if (!Object.hasOwn(choices, event.key)) return;
      event.preventDefault();
      onPickQuantity(clean(Math.min(max, Math.max(min, choices[event.key]))));
    };
    new ResizeObserver(() => this.redraw()).observe(canvas);
    document.fonts.ready.then(() => this.redraw());
    this.update(null);
  }

  update(book, quantity, asset, result) {
    this.book = book;
    this.quantity = quantity;
    this.asset = asset;
    this.result = result;
    if (!result) this.scale = null;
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
    const { canvas, ctx: c, book, result, quantity, asset } = this;
    const w = canvas.clientWidth;
    const h = canvas.clientHeight;
    if (!w || !h) return;
    const dpr = window.devicePixelRatio || 1;
    if (canvas.width !== Math.round(w * dpr)) canvas.width = Math.round(w * dpr);
    if (canvas.height !== Math.round(h * dpr)) canvas.height = Math.round(h * dpr);
    c.setTransform(dpr, 0, 0, dpr, 0, 0);
    c.clearRect(0, 0, w, h);
    if (!book || !result) {
      canvas.setAttribute("aria-disabled", "true");
      canvas.setAttribute("aria-valuemax", "0");
      canvas.setAttribute("aria-valuenow", "0");
      canvas.setAttribute("aria-valuetext", "Market impact unavailable");
      return;
    }

    const sides = [curve(book.asks, result.buy, "#f3546c"), curve(book.bids, result.sell, "#20bb8a")];
    const max = Math.max(...sides.map((side) => side.total));
    const peak = Math.max(...sides.map((side) => side.impact)) || 1;
    c.font = "500 " + (w < 550 ? "10.5" : "11.5") + "px Desk, monospace";
    c.textBaseline = "middle";
    c.fillStyle = muted;
    const width = (text) => Math.ceil(c.measureText(text).width);
    const left = w < 550 ? 14 : 20;
    const top = 23;
    const bottom = h - 26;
    const dy = spacing(peak / Math.max(2, (bottom - top) / 40));
    const ticks = [];
    for (let i = 0; i * dy <= peak && i < 20; i++) ticks.push(tickText(i * dy));
    const right = w - Math.max(48, width(asset) + 18, ...ticks.map((t) => width(t) + 18));
    if (right <= left || bottom <= top) return;
    this.scale = { left, right, max };
    canvas.setAttribute("aria-disabled", "false");
    canvas.setAttribute("aria-valuemax", String(max));
    canvas.setAttribute("aria-valuenow", String(Math.min(quantity, max)));
    canvas.setAttribute(
      "aria-valuetext",
      quantity + " " + asset + (quantity > max ? ", beyond visible depth" : ""),
    );

    const x = (q) => left + (q / max) * (right - left);
    const y = (bps) => bottom - (bps / peak) * (bottom - top);
    const align = (v) => Math.round(v) + 0.5;
    c.beginPath();
    c.textAlign = "right";
    ticks.forEach((text, i) => {
      const yy = align(y(i * dy));
      c.moveTo(left, yy);
      c.lineTo(right, yy);
      c.fillText(text, w - 8, yy);
    });
    c.fillText(asset, w - 8, bottom + 15);
    c.fillText("bps", w - 8, 8);
    const dx = spacing((max / (right - left)) * Math.max(62, width(tickText(max)) + 26));
    c.textAlign = "center";
    for (let i = 0; i * dx <= max && i < 100; i++) {
      const xx = align(x(i * dx));
      c.moveTo(xx, top);
      c.lineTo(xx, bottom);
      c.fillText(tickText(i * dx), xx, bottom + 15);
    }
    c.lineWidth = 1;
    c.strokeStyle = "#26282d";
    c.stroke();

    c.beginPath();
    const cursor = align(x(Math.min(max, quantity)));
    c.moveTo(cursor, top);
    c.lineTo(cursor, bottom);
    c.setLineDash([4, 4]);
    c.strokeStyle = "#bcc1cb";
    c.stroke();
    c.setLineDash([]);

    for (const { levels, color } of sides) {
      c.beginPath();
      c.moveTo(left, bottom);
      let start = 0;
      let previous = 0;
      for (const { total, marginal, impact } of levels) {
        // Within each level VWAP varies as 1/q. Sample at pixel resolution
        // and include every boundary, even for subpixel levels.
        if (start) {
          for (let px = Math.floor(x(start)) + 1; px < x(total); px++) {
            const q = ((px - left) / (right - left)) * max;
            c.lineTo(px, y(previous + (marginal - previous) * ((q - start) / q)));
          }
        }
        c.lineTo(x(total), y(impact));
        start = total;
        previous = impact;
      }
      c.lineJoin = "round";
      c.lineWidth = 1.8;
      c.strokeStyle = color;
      c.stroke();
    }

    // A partial fill stops at its last available level, short of the cursor.
    const markers = sides.map(({ fill, color }) => ({ x: x(fill.filled), y: y(fill.impactBps), color }));
    const overlap = Math.hypot(markers[0].x - markers[1].x, markers[0].y - markers[1].y) < 7;
    markers.forEach((point, i) => {
      const radius = overlap ? (i ? 2 : 5) : 3.5;
      c.beginPath();
      c.arc(point.x, point.y, radius, 0, 2 * Math.PI);
      c.fillStyle = point.color;
      c.fill();
      c.lineWidth = 1.5;
      c.strokeStyle = "#0b0c0e";
      c.stroke();
    });
  }
}
