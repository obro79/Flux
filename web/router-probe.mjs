import { sizes } from "./order-size.mjs";

// At exactly the size where a venue runs out, its final level still fills.
// A second point at that quantity is the price immediately to the right.
export function curveValue({ points, max, boundaryPrice }, quantity) {
  if (!Number.isFinite(quantity) || quantity < 0 || quantity > max || !points.length) return null;
  if (boundaryPrice?.has(quantity)) return boundaryPrice.get(quantity);
  let left = 0;
  let right = points.length - 1;
  while (left < right) {
    const mid = Math.floor((left + right) / 2);
    if (points[mid].quantity < quantity) left = mid + 1;
    else right = mid;
  }
  const end = points[left];
  if (!left || end.quantity === quantity) return end.savings;
  const start = points[left - 1];
  const t = (quantity - start.quantity) / (end.quantity - start.quantity);
  return start.savings + t * (end.savings - start.savings);
}

const normalized = (size, max) => Math.min(max, Math.max(1e-8, Number(size.toFixed(8))));

// Preview pointer movement without changing the order or writing to history.
// Only a completed gesture commits the selected size.
export class CurveProbe {
  constructor(canvas, select, format) {
    this.root = document.getElementById("curveProbe");
    this.format = format;
    const position = (event) => {
      const box = canvas.getBoundingClientRect();
      if (!this.axes || !box.width) return;
      this.offset = (event.clientX - box.left) * canvas.clientWidth / box.width;
      this.show();
    };
    canvas.onpointerdown = (event) => {
      if (!event.isPrimary || event.button !== 0 || !this.axes) return;
      this.pointer = event.pointerId;
      canvas.setPointerCapture(this.pointer);
      position(event);
    };
    canvas.onpointermove = (event) => {
      if (this.pointer === event.pointerId || (event.pointerType === "mouse" && !event.buttons))
        position(event);
    };
    canvas.onpointerleave = () => {
      if (this.pointer == null) this.clear();
    };
    canvas.onpointerup = (event) => {
      if (event.pointerId !== this.pointer) return;
      position(event);
      const value = this.quantity;
      this.clear();
      if (value != null) select(value);
    };
    canvas.onlostpointercapture = canvas.onpointercancel = () => this.clear();
    canvas.onkeydown = (event) => {
      if (!this.axes || event.metaKey || event.ctrlKey || event.altKey) return;
      if (event.key === "Escape") return this.clear();
      const { max } = this.axes;
      const current = Math.min(max, this.frame.quantity);
      const step = Math.max(1e-8, max / 100);
      const options = {
        Home: 1e-8,
        End: max,
        ArrowUp: current + step,
        ArrowRight: current + step,
        ArrowDown: current - step,
        ArrowLeft: current - step,
        PageUp: current + 10 * step,
        PageDown: current - 10 * step,
      };
      if (!Object.hasOwn(options, event.key)) return;
      event.preventDefault();
      this.clear();
      select(normalized(options[event.key], max));
    };
  }

  update(axes, curve, frame) {
    this.axes = axes;
    this.curve = curve;
    this.frame = frame;
    if (!axes) this.clear();
    else if (this.offset != null) this.show();
  }

  clear() {
    this.pointer = this.quantity = this.offset = null;
    this.root.hidden = true;
  }

  show() {
    const { left, right, max, x, y, top, bottom } = this.axes;
    const size = normalized(((this.offset - left) / (right - left)) * max, max);
    const savings = curveValue(this.curve, size);
    if (savings == null) return this.clear();
    this.quantity = size;
    const guide = this.root;
    const px = x(size);
    guide.style.left = px + "px";
    guide.style.top = top + "px";
    guide.style.height = bottom - top + "px";
    guide.style.setProperty("--height", (y(savings) - top) + "px");
    guide.classList.toggle("before", px > (left + right) / 2);
    guide.firstElementChild.textContent = sizes.format(size) + " " + this.frame.asset;
    guide.lastElementChild.textContent = this.format(savings) + " quoted";
    guide.hidden = false;
  }
}
