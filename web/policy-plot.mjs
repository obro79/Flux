import { hue } from "./policy-metrics.mjs";

const $ = (id) => document.getElementById(id);

function axis(values, quantity) {
  const valid = values.filter(Number.isFinite);
  if (!quantity || !valid.length) valid.push(0);
  const lo = Math.min(...valid);
  const hi = Math.max(...valid);
  const width = hi - lo || Math.max(Math.abs(lo) * 0.001, 0.0001);
  const unit = 10 ** Math.floor(Math.log10(width / 4));
  const step = [1, 1.5, 2, 2.5, 3, 4, 5, 6, 8, 10].find((n) => n * unit >= width / 4) * unit;
  const min = Math.floor(lo / step);
  const max = Math.max(min + 1, Math.ceil(hi / step));
  const levels = Array.from({ length: max - min + 1 }, (_, i) => (min + i) * step);
  const digits = Math.min(8, Math.max(0, 1 - Math.floor(Math.log10(step))));
  const label = new Intl.NumberFormat("en-US", {
    ...(!quantity && { style: "currency", currency: "USD" }),
    minimumFractionDigits: 0,
    maximumFractionDigits: digits,
  });
  return { levels, first: min * step, span: (max - min) * step, label: (v) => label.format(v) };
}

function drawSeries({ values, style }, { x, y, dx, right, bottom }) {
  if (style === "bars") {
    const width = Math.min(26, dx * 0.74);
    return values.map((v, i) => v === null ? "" :
      `<rect class="${hue(v)}" x="${x(i) - width / 2}" y="${Math.min(y(v), y(0))}" width="${width}" height="${Math.max(1, Math.abs(y(v) - y(0)))}"/>`
    ).join("");
  }
  if (style === "steps") {
    // An unpaired switch contributes nothing to the cumulative sum.
    let d = `M0 ${y(0)}`;
    for (const [i, value] of values.entries()) if (value !== null) d += `H${x(i)}V${y(value)}`;
    d += "H" + right;
    return `<path class="area" d="${d} V${y(0)} H0 Z"/><path class="series" d="${d}"/>`;
  }

  // Leave holes for incomplete orders. Never connect across a missing fill.
  let d = "", marks = "";
  values.forEach((value, i) => {
    if (value == null) {
      marks += `<path class="gap" d="M${x(i)} ${bottom - 4}v4"/>`;
      return;
    }
    d += `${values[i - 1] == null ? "M" : "L"}${x(i)} ${y(value)}`;
    if (values[i - 1] == null && values[i + 1] == null)
      marks += `<circle class="isolated" cx="${x(i)}" cy="${y(value)}" r="1.5"/>`;
  });
  return `<path class="series" d="${d}"/>${marks}`;
}

export class EvidencePlot {
  constructor(onPick) {
    this.svg = $("bars");
    this.input = $("cursor");
    this.input.addEventListener("pointermove", (event) => {
      if (event.pointerType === "mouse" && !event.buttons) this.preview(event.clientX);
    });
    this.input.addEventListener("pointerleave", () => this.hidePreview());
    this.input.addEventListener("pointerdown", () => this.hidePreview());
    this.input.oninput = () => onPick(this.input.valueAsNumber);
    this.observer = new ResizeObserver(() => this.draw());
    this.observer.observe(this.svg);
  }

  hidePreview() {
    $("chartTip").hidden = true;
    this.svg.querySelector(".peek")?.remove();
  }

  preview(clientX) {
    if (!this.axes || this.series.values.length < 2) return;
    const { x, dx, bottom } = this.axes;
    const { values, noun, format } = this.series;
    const offset = clientX - this.svg.getBoundingClientRect().left;
    const index = Math.min(values.length - 1, Math.max(0, Math.round((offset - x(0)) / dx)));
    const value = values[index];
    const tip = $("chartTip");
    tip.hidden = false;
    const strong = document.createElement("b");
    strong.textContent = value == null ? "Unpaired" : format(value);
    tip.replaceChildren(noun + " " + (index + 1), strong);
    tip.style.left = Math.max(0, Math.min(x(index) + 10, this.svg.clientWidth - tip.offsetWidth)) + "px";
    let line = this.svg.querySelector(".peek");
    if (!line) {
      line = document.createElementNS("http://www.w3.org/2000/svg", "line");
      line.classList.add("peek");
      line.setAttribute("y1", 0);
      line.setAttribute("y2", bottom);
      this.svg.append(line);
    }
    line.setAttribute("x1", x(index));
    line.setAttribute("x2", x(index));
  }

  reset(series, index) {
    this.series = series;
    this.axes = null;
    this.input.max = series.values.length - 1;
    this.input.disabled = series.values.length < 2;
    this.input.value = index;
    this.input.setAttribute("aria-label", "Inspect " + (series.noun === "Order" ? "an order" : "a switch"));
    $("plotTitle").textContent = series.title;
    this.draw();
  }

  draw() {
    this.hidePreview();
    const w = this.svg.clientWidth;
    const h = this.svg.clientHeight;
    if (!this.series || !w || !h) return;
    const { values, style, noun } = this.series;
    const { levels, first, span, label } = axis(values, style === "quantity");
    const n = values.length;
    const right = w - Math.max(41, ...levels.map((v) => label(v).length * 7 + 10));
    const top = 12;
    const bottom = h - 27;
    const dx = (right - 5) / n;
    const x = (i) => 3 + (i + 0.5) * dx;
    const y = (value) => bottom - ((value - first) * (bottom - top)) / span;
    this.axes = { x, y, dx, bottom, right };
    const grid = levels.map((v) =>
      `<path class="${v === 0 ? "zero" : "guide"}" d="M0 ${y(v)}H${right}"/>
       <text x="${w - 1}" y="${y(v) + 4}" text-anchor="end">${label(v)}</text>`
    ).join("");
    const ticks = Math.min(n, Math.max(2, Math.floor(right / 61)));
    const axisText = Array.from({ length: ticks }, (_, i) => {
      const index = ticks === 1 ? 0 : Math.round(((n - 1) * i) / (ticks - 1));
      const align = i === 0 ? "start" : i === ticks - 1 ? "end" : "middle";
      const px = i === 0 ? 0 : i === ticks - 1 ? right : x(index);
      return `<text x="${px}" y="${h - 4}" text-anchor="${align}">${i === 0 ? noun + " " : ""}${index + 1}</text>`;
    }).join("");
    this.svg.innerHTML = grid + axisText + drawSeries(this.series, this.axes) +
      `<line id="marker" y1="0" y2="${bottom}"/><circle id="dot" r="4.5"/>`;
    this.input.style.left = x(0) - 8 + "px";
    this.input.style.width = dx * (n - 1) + 16 + "px";
    this.pick(this.input.valueAsNumber);
  }

  pick(index) {
    this.hidePreview();
    this.input.value = index;
    const { values, style, total, context, format } = this.series;
    const value = values[index];
    const amount = total ?? value;
    $("plotValue").textContent = amount == null ? "Unpaired" : format(amount);
    $("plotValue").className = style === "quantity" ? "" : hue(amount);
    $("plotContext").textContent = amount == null ? "Incomplete fill" : context;
    if (!this.axes) return;
    const { x, y } = this.axes;
    $("marker").setAttribute("x1", x(index));
    $("marker").setAttribute("x2", x(index));
    $("dot").setAttribute("cx", x(index));
    $("dot").setAttribute("cy", value == null ? 0 : y(value));
    $("dot").style.visibility = value === null ? "hidden" : "visible";
  }
}
