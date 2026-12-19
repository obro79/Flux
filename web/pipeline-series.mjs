const LIMIT = 90;
const MAX_GAP_MS = 6000;
const roles = ["candles", "quotes", "indicators"];
const count = (value) => Number.isSafeInteger(value) && value >= 0;

function consumerLag(workers) {
  if (!Array.isArray(workers) || workers.length !== roles.length) return null;
  let total = 0;
  for (const role of roles) {
    const worker = workers.find((w) => w?.role === role);
    if (worker?.up !== true || !count(worker.lag)) return null;
    total += worker.lag;
  }
  return total;
}

function counters({ ingestionUp, feeds }) {
  if (ingestionUp !== true || !Array.isArray(feeds) || !feeds.length) return null;
  const totals = new Map();
  for (const feed of feeds) {
    if (!feed?.venue || totals.has(feed.venue) || !count(feed.published)) return null;
    totals.set(feed.venue, feed.published);
  }
  return totals;
}

function perSecond(previous, current, elapsed) {
  if (!previous || !current || previous.size !== current.size) return null;
  let delta = 0;
  for (const [venue, value] of current) {
    const before = previous.get(venue);
    // A busy venue can hide a different counter's reset in the aggregate.
    if (before == null || value < before) return null;
    delta += value - before;
  }
  return (delta * 1000) / elapsed;
}

export function createSeries() {
  let time = null,
    previous = null;
  let result = { rate: null, lag: null, rates: [], lags: [], times: [] };
  return {
    add(sample) {
      const next = sample?.sampledAt;
      if (!count(next) || next > 8640000000000000 || (time !== null && next <= time)) return result;
      const elapsed = next - time;
      const gap = time !== null && elapsed > MAX_GAP_MS;
      const current = counters(sample);
      const rate = gap ? null : perSecond(previous, current, elapsed);
      const lag = consumerLag(sample.workers);
      // After a polling pause, the latest lag is still meaningful. Break the
      // connecting line rather than implying continuous observations.
      const append = (series, value) => series.concat(gap ? [null, value] : [value]).slice(-LIMIT);
      result = {
        rate,
        lag,
        rates: append(result.rates, rate),
        lags: append(result.lags, lag),
        times: append(result.times, next),
      };
      time = next;
      previous = current;
      return result;
    },
  };
}

const plots = new WeakMap();

// The two series have different gaps. Match observations by exact timestamp,
// never by point index or by a nearby value from another polling interval.
function sibling(svg) {
  const id = svg.id === "lagChart" ? "rateChart" : "lagChart";
  return plots.get(svg.ownerDocument?.getElementById(id));
}

const clock = (time) => new Date(time).toISOString().slice(11, 19);
const compact = new Intl.NumberFormat("en-US", { notation: "compact", maximumSignificantDigits: 3 });
const valueLabel = new Intl.NumberFormat("en-US", { maximumFractionDigits: 3 });

function element(name, attrs, text) {
  const node = document.createElementNS("http://www.w3.org/2000/svg", name);
  for (const [key, value] of Object.entries(attrs)) node.setAttribute(key, value);
  if (text != null) node.textContent = text;
  return node;
}

function label(x, y, text, anchor = "start", fill = "var(--muted)") {
  return element("text", { x, y, fill, "text-anchor": anchor }, text);
}

function scale(peak, records) {
  const raw = (peak || 1) / 3;
  const unit = 10 ** Math.floor(Math.log10(raw));
  const step = ([1, 2, 2.5, 5, 10].find((n) => unit * n >= raw) ?? 10) * unit;
  const tick = records ? Math.ceil(step) : step;
  return { tick, max: tick * Math.max(2, Math.ceil(peak / tick)) };
}

function render(svg, state) {
  const { values, times } = state;
  const valid = values.filter(Number.isFinite);
  if (!valid.length) {
    svg.replaceChildren();
    svg.removeAttribute("tabindex");
    svg.setAttribute("role", "img");
    for (const key of ["min", "max", "now", "text"]) svg.removeAttribute("aria-value" + key);
    if (state.source === svg) sibling(svg)?.show?.(null, null);
    state.selected = state.source = state.show = null;
    svg.onpointermove = svg.onpointerdown = svg.onfocus = svg.onkeydown = null;
    svg.onblur = svg.onpointerleave = null;
    svg.removeAttribute("aria-description");
    return;
  }

  const width = svg.clientWidth || 600,
    height = svg.clientHeight || 112;
  const font = width < 420 ? 10.5 : 11.5;
  const top = 10,
    bottom = height - 23,
    right = width - 5;
  const records = svg.id === "lagChart";
  const { tick, max } = scale(Math.max(...valid), records);
  const left = Math.max(24, compact.format(max).length * font * 0.63 + 11);
  const y = (value) => Math.round(bottom - (value / max) * (bottom - top)) + 0.5;
  const nodes = [];
  svg.setAttribute("viewBox", `0 0 ${width} ${height}`);
  svg.setAttribute("font-family", "Desk, monospace");
  svg.setAttribute("font-size", font);
  for (let i = 0; i <= Math.round(max / tick); i++) {
    const v = tick * i,
      yy = y(v);
    nodes.push(element("path", { d: `M${left} ${yy}H${right}`, stroke: "var(--border)" }));
    nodes.push(label(left - 8, yy + 4, compact.format(v), "end"));
  }

  // Gap markers have no timestamp. Plot real samples by elapsed time so a
  // network pause occupies the correct width without inventing intermediate data.
  const start = times.find(Number.isFinite),
    end = times.at(-1);
  const timed = Number.isFinite(start) && Number.isFinite(end);
  if (timed) {
    if (start !== end) nodes.push(label(left, height - 4, clock(start)));
    nodes.push(label(right, height - 4, clock(end) + " UTC", "end"));
  }
  const points = [];
  let path = "",
    firstX;
  function finish() {
    if (!path) return;
    const { x, y } = points.at(-1);
    nodes.push(element("path", { d: path + `V${bottom}H${firstX}Z`, fill: "currentColor", opacity: 0.11 }));
    nodes.push(element("path", { d: path, fill: "none", stroke: "currentColor", "stroke-width": 1.8 }));
    nodes.push(element("circle", { cx: x, cy: y, r: 3, fill: "currentColor" }));
    path = "";
  }
  values.forEach((value, i) => {
    if (!Number.isFinite(value)) return finish();
    const fraction = timed ? (times[i] - start) / (end - start) : i / (values.length - 1);
    const x = +(left + (right - left) * (Number.isFinite(fraction) ? fraction : 1)).toFixed(2);
    const yy = y(value);
    if (!path) firstX = x;
    path += (path ? "L" : "M") + x + " " + yy;
    points.push({ x, y: yy, value, time: times[i] });
  });
  finish();
  const overlay = element("g", { "pointer-events": "none" });
  svg.replaceChildren(...nodes, overlay);
  svg.setAttribute("tabindex", 0);
  svg.setAttribute("role", "slider");
  svg.setAttribute("aria-valuemin", 0);
  svg.setAttribute("aria-valuemax", points.length - 1);
  svg.setAttribute("aria-description", "Inspect samples with the arrow keys, Home or End.");
  const last = points.length - 1;
  let index;
  function inspect(n) {
    index = n ?? last;
    const point = points[index];
    const amount = valueLabel.format(point.value) + (records ? " records" : " batches/s");
    const text = timed ? clock(point.time) + " UTC · " + amount : amount;
    svg.setAttribute("aria-valuenow", index);
    svg.setAttribute("aria-valuetext", text);
    state.selected = n == null ? null : point.time;
    if (n == null) return overlay.replaceChildren();
    const box = Math.min(width, 16 + text.length * font * 0.62);
    const x = Math.max(0, Math.min(width - box, point.x - box / 2));
    const yy = point.y > (top + bottom) / 2 ? 0 : bottom - 22;
    overlay.replaceChildren(
      element("path", {
        d: `M${point.x} ${top}V${bottom}`,
        stroke: "var(--muted)",
        "stroke-dasharray": "3 3",
      }),
      element("circle", { cx: point.x, cy: point.y, r: 4, fill: "currentColor", stroke: "var(--ink)" }),
      element("rect", { x, y: yy, width: box, height: 22, fill: "var(--hover)", stroke: "var(--border)" }),
      label(x + box / 2, yy + 15, text, "middle", "var(--ink)"),
    );
  }
  state.show = (time, source) => {
    const match = time == null ? -1 : points.findIndex((p) => p.time === time);
    state.source = match < 0 ? null : source;
    inspect(match < 0 ? null : match);
  };
  function select(n, keyboard = false) {
    state.keyboard = keyboard;
    state.source = n == null ? null : svg;
    inspect(n);
    sibling(svg)?.show?.(state.selected, state.source);
  }
  svg.onpointermove = svg.onpointerdown = (e) => {
    const x = e.clientX - svg.getBoundingClientRect().left;
    select(points.reduce((best, p, i) => (Math.abs(p.x - x) < Math.abs(points[best].x - x) ? i : best), 0));
  };
  svg.onpointerleave = () => {
    if (state.source === svg && !state.keyboard) select(null);
  };
  svg.onblur = () => {
    if (state.source === svg) select(null);
  };
  svg.onfocus = () => select(index, true);
  svg.onkeydown = (e) => {
    const positions = { ArrowLeft: index - 1, ArrowRight: index + 1, Home: 0, End: last };
    if (e.key === "Escape") select(null);
    else if (Object.hasOwn(positions, e.key)) select(Math.max(0, Math.min(last, positions[e.key])), true);
    else return;
    e.preventDefault();
  };
  // Repaint without moving a keyboard selection as the rolling window advances.
  const peer = sibling(svg);
  if (peer?.source && peer.source !== svg) state.show(peer.selected, peer.source);
  else {
    const owned = state.source === svg;
    state.show(state.selected, state.source);
    if (owned && !state.source) peer?.show?.(null, null);
  }
}

export function drawSeries(svg, values, times = []) {
  let state = plots.get(svg);
  if (!state) {
    state = { selected: null };
    plots.set(svg, state);
    new ResizeObserver(() => render(svg, state)).observe(svg);
  }
  state.values = values.slice(-LIMIT);
  state.times = times.slice(-LIMIT);
  render(svg, state);
}
