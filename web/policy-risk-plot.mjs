import { change, count } from "./policy-metrics.mjs";

export function cents(dollars) {
  const amount = 100 * Math.abs(dollars);
  if (!amount) return "0.00¢";
  const sign = dollars > 0 ? "+" : "−";
  const label = amount < 0.00001 ? "<0.00001" : amount < 0.01 ? amount.toFixed(5) : amount.toFixed(3);
  return sign + label + "¢";
}

function priceScale(rows, first, last) {
  const values = rows.map(change);
  const lo = Math.min(0, ...values);
  const hi = Math.max(0, ...values);
  if (lo === hi) return { ticks: [0], y: () => (first + last) / 2 };
  const raw = (hi - lo || 0.01) / 3;
  const unit = 10 ** Math.floor(Math.log10(raw));
  const step = [1, 1.5, 2, 2.5, 3, 4, 5, 6, 8, 10].find((n) => n * unit >= raw) * unit;
  const low = Math.floor(lo / step);
  const high = Math.ceil(hi / step);
  const ticks = Array.from({ length: high - low + 1 }, (_, i) => (low + i) * step);
  const y = (dollars) => first + (last - first) * (high - dollars / step) / (high - low);
  return { ticks, y };
}

function countLabels(last, x, y, top, bottom) {
  const entries = [["avoided", "Avoided"], ["missed", "Missed"]];
  entries.sort(([a], [b]) => last[b] - last[a]);
  const [a, b] = entries.map(([field]) => y(last[field]));
  const first = Math.min(a, bottom - 20);
  const second = Math.max(b, first + 20);
  return entries.map(([field, label], i) => {
    const py = Math.max(top, i ? second : first);
    const value = last[field];
    return `<g class="end-${field}">
      <path d="M${x} ${y(value)}L${x+10} ${py}h5"/>
      <text x="${x+19}" y="${py+4}">${label}</text>
    </g>`;
  }).join("");
}

// Both charts share a single horizontal coordinate and a native range input.
// Compute paths once per sample. Moving the weight updates only the marks and readout.
export class RiskPlot {
  constructor(svg, input) {
    this.svg = svg;
    this.input = input;
    this.observer = new ResizeObserver(() => this.draw());
    this.observer.observe(svg);
    svg.onclick = (event) => {
      if (!this.geometry) return;
      const { left, right } = this.geometry;
      const offset = event.clientX - svg.getBoundingClientRect().left;
      if (offset < left - 8 || offset > right + 8) return;
      this.input.valueAsNumber = event.target.closest("[data-recorded]") ? 100 : 200 * (offset - left) / (right - left);
      this.input.dispatchEvent(new Event("input"));
      this.input.dispatchEvent(new Event("change"));
      this.input.focus({ preventScroll: true });
    };
  }

  set(rows) {
    this.rows = rows;
    this.draw();
  }

  draw() {
    const { svg, rows } = this;
    const w = svg.clientWidth, h = svg.clientHeight;
    if (!w || !h || !rows?.length) return;
    const compact = w < 510;
    const left = 9, margin = compact ? 69 : 88;
    const right = w - margin;
    const top = 16, middle = Math.round(h * 0.54), bottom = h - 17;
    const start = middle + 43;
    svg.setAttribute("viewBox", `0 0 ${w} ${h}`);
    svg.parentElement.style.setProperty("--scale-left", left + "px");
    svg.parentElement.style.setProperty("--scale-right", margin + "px");
    const x = (percent) => left + percent / 200 * (right - left);
    const { ticks, y } = priceScale(rows, top, middle);
    const last = rows.at(-1);
    const max = Math.max(1, last.avoided, last.missed);
    const qty = (value) => bottom - (bottom - start) * value / max;
    this.geometry = { left, right, x, y, qty };

    const trace = (value) => rows.map(row => x(row.percent) + "," + value(row)).join(" ");
    const price = trace(row => y(change(row)));
    const amount = (v) => v === 0 ? "0¢" : Number((v * 100).toPrecision(3)) + "¢";
    const rules = ticks.map((v) =>
      `<path class="${v ? "guide" : "zero"}" d="M${left} ${y(v)}H${right}"/>
        <text x="${w-2}" text-anchor="end" y="${y(v)+4}">${amount(v)}</text>`
    ).join("");
    const vertical = [0, 50, 100, 150, 200].map((p) =>
      `<path class="${p === 100 ? "rule" : "guide"}" d="M${x(p)} ${top}V${middle}M${x(p)} ${start - 5}V${bottom}"/>`
    ).join("");
    const baseY = y(change(rows[20]));
    const leader = baseY < top + 38 ? 26 : -26;
    const note = ticks.length > 1 ?
      `<g data-recorded transform="translate(${x(100)} ${baseY})">
        <path d="M0 0L16 ${leader}h6"/>
        <text x="26" y="${leader+4}">1× recorded</text>
       </g>` :
      `<text x="${left + 6}" y="${baseY - 17}">Same savings at every weight</text>`;
    const hasCounts = last.avoided || last.missed;
    const counts = hasCounts ?
      `<polyline class="missed" points="${trace(row => qty(row.missed))}"/>
       <polyline class="avoided" points="${trace(row => qty(row.avoided))}"/>
       ${countLabels(last, right, qty, start, bottom)}` :
      `<text x="${left}" y="${(start + bottom) / 2}">No losses avoided or gains missed.</text>`;
    svg.innerHTML = `<defs>
      <linearGradient id="riskTint" x1="0" x2="0" y1="0" y2="1">
        <stop stop-color="#598eff" stop-opacity=".17"/><stop offset="1" stop-color="#598eff" stop-opacity="0"/>
      </linearGradient>
      </defs>
      ${rules}${vertical}
      <polygon points="${left},${middle} ${price} ${right},${middle}" fill="url(#riskTint)"/>
      <polyline class="cost-line" points="${price}"/>
      <text class="chart-heading" x="${left}" y="${middle + 28}">${compact ? "" : "Switch outcomes at "}<tspan class="selected-weight"/>
        <tspan dx="10" class="selected-avoided"/><tspan dx="10" class="selected-missed"/></text>
      <path class="zero" d="M${left} ${bottom}H${right}"/>
      ${counts}
      <g class="risk-probe">
        <path d="M0 3V${middle + 6}${hasCounts ? `M0 ${start-5}V${bottom + 7}` : ""}"/>
        <circle r="5"/><circle r="3.5"/><circle r="3.5"/>
      </g>${note}`;
    this.probe = svg.querySelector(".risk-probe");
    this.weightLabel = svg.querySelector(".selected-weight");
    this.avoidedLabel = svg.querySelector(".selected-avoided");
    this.missedLabel = svg.querySelector(".selected-missed");
    this.pick(this.input.valueAsNumber);
  }

  pick(percent) {
    if (!this.geometry) return;
    const { x, y, qty } = this.geometry;
    const row = this.rows[percent / 5];
    this.weightLabel.textContent = (percent / 100).toFixed(2) + "×";
    this.avoidedLabel.textContent = count(row.avoided) + (row.avoided === 1 ? " loss avoided" : " losses avoided");
    this.missedLabel.textContent = count(row.missed) + (row.missed === 1 ? " gain missed" : " gains missed");
    this.probe.setAttribute("transform", `translate(${x(percent)} 0)`);
    const [price, avoided, missed] = this.probe.querySelectorAll("circle");
    price.setAttribute("cy", y(change(row)));
    avoided.setAttribute("cy", qty(row.avoided));
    missed.setAttribute("cy", qty(row.missed));
    const last = this.rows.at(-1);
    avoided.setAttribute("r", last.missed && row.avoided === row.missed ? 5.5 : 3.5);
    avoided.style.display = last.avoided ? "" : "none";
    missed.style.display = last.missed ? "" : "none";
  }
}
