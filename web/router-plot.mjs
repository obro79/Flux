import { CurveProbe } from "./router-probe.mjs";
import { sizes } from "./order-size.mjs";

const number = new Intl.NumberFormat("en-US", { notation: "compact", maximumSignificantDigits: 4 });
const dollars = new Intl.NumberFormat("en-US", { style: "currency", currency: "USD" });
const label = (value) =>
  value > 0 && value < 1e-4 ? Number(value.toPrecision(3)).toString() : number.format(value);

function selectedPrice(value) {
  if (!value || (value >= 1 && value < 10000)) return dollars.format(value);
  return "$" + label(value);
}

function tickSize(raw) {
  const unit = 10 ** Math.floor(Math.log10(raw));
  return unit * ([1, 2, 2.5, 5, 10].find((n) => n * unit >= raw) ?? 10);
}

export class SavingsPlot {
  constructor(canvas, select) {
    this.canvas = canvas;
    this.ctx = canvas.getContext("2d");
    this.probe = new CurveProbe(canvas, select, selectedPrice);
    this.contrast = window.matchMedia?.("(forced-colors: active)");
    this.contrast?.addEventListener("change", () => this.draw());
    window.matchMedia?.("(prefers-color-scheme: dark)").addEventListener("change", () => {
      if (this.contrast.matches) this.draw();
    });
    new ResizeObserver(() => this.draw()).observe(canvas);
    document.fonts.ready.then(() => this.draw());
  }

  update(curve, frame) {
    // A new receipt time can change latency risk without moving the quote.
    const unchanged = this.curve === curve &&
      this.frame?.result === frame.result &&
      this.frame?.asset === frame.asset &&
      this.frame?.quantity === frame.quantity &&
      this.dpr === (window.devicePixelRatio || 1);
    this.curve = curve;
    this.frame = frame;
    if (!unchanged) this.draw();
  }

  draw() {
    const { canvas, ctx: c, curve, frame } = this;
    const w = canvas.clientWidth;
    const h = canvas.clientHeight;
    if (!w || !h || !frame) return this.probe.update(null, curve, frame);
    const dpr = window.devicePixelRatio || 1;
    this.dpr = dpr;
    if (canvas.width !== Math.round(w * dpr)) canvas.width = Math.round(w * dpr);
    if (canvas.height !== Math.round(h * dpr)) canvas.height = Math.round(h * dpr);
    c.setTransform(dpr, 0, 0, dpr, 0, 0);
    c.clearRect(0, 0, w, h);
    const { quantity, asset, result } = frame;
    const active = !!(curve && result);
    canvas.setAttribute("aria-disabled", !active);
    canvas.tabIndex = active ? 0 : -1;
    canvas.setAttribute("aria-valuemin", active ? 1e-8 : 0);
    canvas.setAttribute("aria-valuemax", active ? curve.max : 0);
    canvas.setAttribute("aria-valuenow", active ? Math.min(curve.max, quantity) : 0);
    const price = result?.savings == null ? null : selectedPrice(result.savings);
    canvas.setAttribute(
      "aria-valuetext",
      active
        ? `${quantity} ${asset}, ${price ? price + " quoted savings" : "exceeds single venue depth"}`
        : "No comparison available",
    );
    if (!active) return this.probe.update(null, curve, frame);
    const { points, max } = curve;
    // Canvas pixels do not inherit the forced palette from the page.
    const style = this.contrast?.matches ? getComputedStyle(canvas) : null;
    const ink = style?.color;
    const paper = style?.backgroundColor;
    const high = Math.max(...points.map((p) => p.savings));
    const compact = w < 550;
    c.font = "500 " + (compact ? 10.5 : 11.5) + "px Desk, monospace";
    c.textBaseline = "middle";
    const width = (text) => Math.ceil(c.measureText(text).width);
    const align = (v) => (Math.round(v * dpr) + 0.5) / dpr;
    const left = compact ? 12 : 16;
    const top = 13;
    const bottom = align(h - 31);
    const stepY = tickSize((high || 1) / Math.max(2, (bottom - top) / 37));
    const ceiling = high ? Math.ceil((4 * high) / stepY) * stepY / 4 : 1;
    const ticks = [];
    for (let i = 0; i * stepY <= ceiling && i < 40; i++) {
      ticks.push({ value: i * stepY, text: "$" + label(i * stepY) });
      if (!high) break;
    }
    const right =
      w - Math.max(compact ? 61 : 78, width(price ?? "") + 22, ...ticks.map((t) => width(t.text) + 20));
    if (right <= left || bottom <= top) return this.probe.update(null, curve, frame);
    const x = (q) => left + (right - left) * (q / max);
    const y = (value) => bottom - (bottom - top) * (value / ceiling);
    this.probe.update({ left, right, max, x, y, top, bottom }, curve, frame);
    const xx = x(Math.min(max, quantity));
    const yy = price ? y(result.savings) : null;

    // Keep the price scale clear of the selected quote, even at zero.
    c.textAlign = "right";
    c.fillStyle = ink ?? "#a9b1c1";
    c.beginPath();
    for (const tick of ticks) {
      const py = align(y(tick.value));
      if (tick.value) {
        c.moveTo(left, py);
        c.lineTo(right, py);
      }
      if (!price || Math.abs(py - yy) > 18) c.fillText(tick.text, w - 10, py);
    }
    c.lineWidth = 1 / dpr;
    c.strokeStyle = ink ?? "#24272d";
    if (style) c.setLineDash([1, 5]);
    c.stroke();
    c.setLineDash([]);
    c.beginPath();
    c.moveTo(left, bottom);
    c.lineTo(right, bottom);
    c.strokeStyle = ink ?? "#434a56";
    c.stroke();

    // Horizontal rules carry the USD scale. Use short ticks for base size.
    const axis = bottom + 18;
    c.fillText(asset, w - 10, axis);
    c.textAlign = "center";
    const size = sizes.format(quantity);
    const tagWidth = width(size) + 12;
    const showSize = price && tagWidth < (right - left) / 3;
    const center = Math.max(tagWidth / 2 + 3, Math.min(right - tagWidth / 2 + 5, xx));
    const spacing = Math.max(compact ? 55 : 88, width(label(max)) + 22);
    const stepX = tickSize(max / Math.max(2, (right - left) / spacing));
    let previous = -Infinity;
    c.beginPath();
    for (let i = 0; i * stepX <= max && i < 80; i++) {
      const px = align(x(i * stepX));
      const text = label(i * stepX);
      const half = width(text) / 2;
      if (showSize && Math.abs(px - center) < half + tagWidth / 2 + 7) continue;
      if (px - half < previous + 12 || px + half > w - width(asset) - 20) continue;
      c.moveTo(px, bottom);
      c.lineTo(px, bottom + 4);
      c.fillText(text, px, axis);
      previous = px + half;
    }
    c.stroke();

    // Repeated quantities are genuine jumps when a single venue runs out.
    c.beginPath();
    c.moveTo(left, bottom);
    for (const point of points) c.lineTo(x(point.quantity), y(point.savings));
    const shade = c.createLinearGradient(0, top, 0, bottom);
    shade.addColorStop(0, "#578bff38");
    shade.addColorStop(1, "#578bff04");
    c.fillStyle = shade;
    c.lineJoin = "round";
    c.strokeStyle = ink ?? "#699dff";
    c.lineWidth = compact ? 1.55 : 1.8;
    c.stroke();
    c.lineTo(right, bottom);
    c.closePath();
    if (!style) c.fill();

    if (price) {
      c.beginPath();
      c.setLineDash([3, 4]);
      c.moveTo(align(xx), top);
      c.lineTo(align(xx), bottom);
      if (bottom - yy > 5) {
        c.moveTo(xx, align(yy));
        c.lineTo(right, align(yy));
      }
      c.lineWidth = 1;
      c.strokeStyle = ink ?? "#8492ab";
      c.stroke();
      c.setLineDash([]);
      c.beginPath();
      c.arc(xx, yy, 4, 0, 2 * Math.PI);
      c.fillStyle = ink ?? "#6496ff";
      c.fill();
      c.lineWidth = 1.5;
      c.strokeStyle = paper ?? "#e5edff";
      c.stroke();

      const priceWidth = width(price) + 12;
      c.fillStyle = ink ?? "#215beb";
      c.fillRect(w - priceWidth - 4, yy - 10, priceWidth, 20);
      c.fillStyle = paper ?? "#ffffff";
      c.fillText(price, w - priceWidth / 2 - 4, yy);
      if (showSize) {
        c.fillStyle = ink ?? "#222937";
        c.fillRect(center - tagWidth / 2, axis - 9, tagWidth, 18);
        c.fillStyle = paper ?? "#f2f4f7";
        c.fillText(size, center, axis);
      }
    } else if (quantity > max) {
      // Don't pin an oversized order to the last available point.
      const text = "Above " + label(max) + " " + asset + " limit";
      const mid = (top + bottom) / 2;
      c.beginPath();
      c.setLineDash([3, 3]);
      c.moveTo(align(right), top);
      c.lineTo(align(right), bottom);
      c.lineWidth = 1;
      c.strokeStyle = ink ?? "#a9b1c1";
      c.stroke();
      c.setLineDash([]);
      c.fillStyle = ink ?? "#222937";
      c.fillRect(right - width(text) - 26, mid - 10, width(text) + 26, 20);
      c.fillStyle = paper ?? "#f2f4f7";
      c.textAlign = "right";
      c.fillText(text, right - 18, mid);
      c.beginPath();
      c.moveTo(right - 12, mid - 4);
      c.lineTo(right - 8, mid);
      c.lineTo(right - 12, mid + 4);
      c.strokeStyle = paper ?? "#f2f4f7";
      c.stroke();
    }
    if (!high && price) {
      const text = "No savings at comparable sizes";
      const py = (top + bottom) / 2;
      c.fillStyle = paper ?? "#0b0c0e";
      c.fillRect((left + right - width(text)) / 2 - 6, py - 9, width(text) + 12, 18);
      c.fillStyle = ink ?? "#bcc1cb";
      c.fillText(text, (left + right) / 2, py);
    }
  }
}
