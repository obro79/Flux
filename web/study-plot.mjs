const series = [
  { column: 2, color: "#a9b1c1", name: "Quoted" },
  { column: 3, color: "#6496ff", name: "250 ms" },
  { column: 4, color: "#28c9b6", name: "1 s" },
];
const compact = new Intl.NumberFormat("en-US", { maximumSignificantDigits: 4, notation: "compact" });
function usd(value) {
  const n = Math.abs(value);
  return (value < 0 ? "−$" : "$") + (n > 0 && n < 0.0001 ? Number(n.toPrecision(3)) : compact.format(n));
}
const time = (start, minute) => new Date(start + minute * 60000).toISOString().slice(11, 16);
const available = (point, col) => point[1] > 0 && Number.isFinite(point[col]);

function scale(points, height) {
  let min = 0,
    max = 0;
  for (const p of points) {
    for (const { column } of series) {
      if (!available(p, column)) continue;
      min = Math.min(min, p[column]);
      max = Math.max(max, p[column]);
    }
  }
  if (min === max) {
    min = -0.01;
    max = 0.01;
  }
  const raw = (max - min) / Math.max(2, Math.floor(height / 42));
  const unit = 10 ** Math.floor(Math.log10(raw));
  const step = unit * ([1, 2, 2.5, 5, 10].find((n) => n * unit >= raw) ?? 10);
  const low = Math.floor(min / step);
  const high = Math.ceil(max / step);
  const ticks = [];
  for (let i = low; i <= high; i++) ticks.push(i * step);
  return ticks;
}

// Each uninterrupted run starts a new path. An isolated minute needs a dot
// because canvas strokes cannot show a single moveTo.
function trace(c, points, x, y, { column, color, dash }) {
  c.beginPath();
  let previous = null;
  const singletons = [];
  for (let i = 0; i < points.length; i++) {
    const p = points[i];
    if (!available(p, column)) {
      previous = null;
      continue;
    }
    const xx = x(p[0]),
      yy = y(p[column]);
    if (previous && p[0] === previous[0] + 1) c.lineTo(xx, yy);
    else {
      c.moveTo(xx, yy);
      const next = points[i + 1];
      if (!next || next[0] !== p[0] + 1 || !available(next, column)) singletons.push([xx, yy]);
    }
    previous = p;
  }
  c.strokeStyle = color;
  c.lineJoin = "round";
  c.lineWidth = column === 2 ? 1.5 : 1.8;
  c.setLineDash(dash ?? (column === 2 ? [5, 3] : []));
  c.stroke();
  c.setLineDash([]);
  c.fillStyle = color;
  for (const [xx, yy] of singletons) {
    c.beginPath();
    c.arc(xx, yy, 2.6, 0, 2 * Math.PI);
    c.fill();
  }
}

export class StudyPlot {
  constructor(canvas, onInspect) {
    this.canvas = canvas;
    this.ctx = canvas.getContext("2d");
    this.onInspect = onInspect;
    this.points = [];
    canvas.tabIndex = 0;
    canvas.setAttribute("role", "slider");
    canvas.setAttribute("aria-label", "Mean savings by minute in USD");
    canvas.setAttribute("aria-valuemin", "0");
    canvas.onpointerdown = canvas.onpointermove = (event) => {
      if (!this.x) return;
      const px = event.offsetX;
      let best = 0;
      for (let i = 1; i < this.points.length; i++) {
        if (Math.abs(this.x(this.points[i][0]) - px) < Math.abs(this.x(this.points[best][0]) - px)) best = i;
      }
      this.inspect(best);
    };
    canvas.onkeydown = (event) => {
      if (!this.points.length) return;
      const keys = {
        Home: 0,
        End: this.points.length - 1,
        ArrowLeft: this.index - 1,
        ArrowDown: this.index - 1,
        ArrowRight: this.index + 1,
        ArrowUp: this.index + 1,
      };
      if (!Object.hasOwn(keys, event.key)) return;
      event.preventDefault();
      this.inspect(Math.max(0, Math.min(this.points.length - 1, keys[event.key])));
    };
    this.contrast = window.matchMedia?.("(forced-colors: active)");
    this.contrast?.addEventListener("change", () => this.draw());
    window.matchMedia?.("(prefers-color-scheme: dark)").addEventListener("change", () => {
      if (this.contrast.matches) this.draw();
    });
    new ResizeObserver(() => this.draw()).observe(canvas);
    document.fonts.ready.then(() => this.draw());
  }

  update(points, startedAt) {
    this.points = points;
    this.start = Date.parse(startedAt);
    this.index = null;
    this.canvas.setAttribute("aria-disabled", !points.length);
    this.canvas.setAttribute("aria-valuemax", Math.max(0, points.length - 1));
    if (!points.length) {
      this.canvas.setAttribute("aria-valuenow", 0);
      this.canvas.setAttribute("aria-valuetext", "No observations");
      this.draw();
      return;
    }
    const last = points.findLastIndex((p) => p[1] > 0);
    this.inspect(last < 0 ? points.length - 1 : last);
  }

  inspect(index) {
    if (this.index === index) return;
    this.index = index;
    const p = this.points[index];
    const details = p[1]
      ? series.map(({ column, name }) => name + " " + usd(p[column])).join(", ")
      : "No matched orders";
    this.canvas.setAttribute("aria-valuenow", index);
    this.canvas.setAttribute("aria-valuetext", time(this.start, p[0]) + " UTC, " + details);
    this.draw();
    this.onInspect(index);
  }

  draw() {
    const { canvas, ctx: c, points, start } = this;
    const w = canvas.clientWidth,
      h = canvas.clientHeight;
    this.x = null;
    if (!w || !h) return;
    const dpr = window.devicePixelRatio || 1;
    if (canvas.width !== Math.round(w * dpr)) canvas.width = Math.round(w * dpr);
    if (canvas.height !== Math.round(h * dpr)) canvas.height = Math.round(h * dpr);
    c.setTransform(dpr, 0, 0, dpr, 0, 0);
    c.clearRect(0, 0, w, h);
    if (!points.length) return;
    // Canvas pixels do not inherit the forced palette from the page.
    const style = this.contrast?.matches ? getComputedStyle(canvas) : null;
    const ink = style?.color;
    const paper = style?.backgroundColor;
    c.font = "500 " + (w < 550 ? 10.5 : 11.5) + "px Desk, monospace";
    c.textBaseline = "middle";
    c.fillStyle = ink ?? "#9299a6";
    const top = 13,
      bottom = h - 29;
    const ticks = scale(points, bottom - top);
    const left = 22;
    const right = w - Math.max(56, ...ticks.map((v) => Math.ceil(c.measureText(usd(v)).width) + 18));
    if (right <= left || bottom <= top) return;
    const first = points[0][0],
      last = points.at(-1)[0];
    const x = (minute) => left + (right - left) * (first === last ? 0.5 : (minute - first) / (last - first));
    const y = (value) => bottom - ((value - ticks[0]) / (ticks.at(-1) - ticks[0])) * (bottom - top);
    this.x = x;
    const align = (v) => Math.round(v) + 0.5;
    c.textAlign = "right";
    c.beginPath();
    for (const tick of ticks) {
      const yy = align(y(tick));
      c.moveTo(left, yy);
      c.lineTo(right, yy);
      c.fillText(usd(tick), w - 6, yy);
    }
    c.fillText("UTC", w - 6, bottom + 17);
    c.textAlign = "center";
    const minStep = ((last - first) * (c.measureText("00:00").width + 20)) / (right - left);
    const stride =
      [1, 2, 5, 10, 15, 30, 60, 120, 180, 360, 720].find((n) => n >= minStep) ?? Math.ceil(minStep);
    const epoch = Math.floor(start / 60000);
    for (
      let minute = Math.ceil((epoch + first) / stride) * stride - epoch;
      minute <= last;
      minute += stride
    ) {
      const xx = align(x(minute));
      c.moveTo(xx, top);
      c.lineTo(xx, bottom);
      c.fillText(time(start, minute), xx, bottom + 17);
    }
    c.strokeStyle = ink ?? "#26282d";
    c.lineWidth = 1;
    if (style) c.setLineDash([1, 6]);
    c.stroke();
    c.setLineDash([]);
    c.beginPath();
    c.moveTo(left, align(y(0)));
    c.lineTo(right, align(y(0)));
    c.strokeStyle = ink ?? "#606674";
    c.stroke();
    const key = style && document.querySelector(".study-legend .short");
    const lines = style ? [
      { ...series[0], color: ink },
      { ...series[1], color: key ? getComputedStyle(key, "::before").borderTopColor : ink },
      { ...series[2], color: ink, dash: [2, 3] },
    ] : series;
    for (const line of lines) trace(c, points, x, y, line);

    const point = points[this.index];
    const xx = x(point[0]);
    c.beginPath();
    c.moveTo(align(xx), top);
    c.lineTo(align(xx), bottom);
    c.strokeStyle = ink ?? "#bcc1cb";
    c.lineWidth = 1;
    c.setLineDash([3, 4]);
    c.stroke();
    c.setLineDash([]);
    for (const { color, column } of lines) {
      if (!available(point, column)) continue;
      // Concentric markers keep equal means visible without shifting the values.
      const overlaps = series.filter(
        (other) => other.column > column && Math.abs(y(point[column]) - y(point[other.column])) < 3,
      ).length;
      const radius = overlaps ? 3.8 + 2.4 * overlaps : 3.8;
      c.beginPath();
      c.arc(xx, y(point[column]), radius, 0, 2 * Math.PI);
      c.fillStyle = color;
      c.fill();
      c.strokeStyle = paper ?? "#0b0c0e";
      c.lineWidth = 1;
      c.stroke();
    }
  }
}
