// One cached line per watchlist SVG. History snapshots are replaced as a
// unit. A live tick can change the direction without changing any vertices.
const lines = new WeakMap();
const QUARTER = 900_000;
const DAY = 86_400_000;

function geometry(snapshot, start) {
  const prices = [];
  for (const bar of snapshot?.bars ?? []) {
    if (bar.time >= start) prices.push(bar.close);
  }
  if (prices.length < 2) return { path: "", move: 0 };
  const low = Math.min(...prices);
  const span = Math.max(...prices) - low || 1;
  const path = prices
    .map((price, i) => {
      const x = (i * 90) / (prices.length - 1);
      const y = 31 - (28 * (price - low)) / span;
      return (i ? "L" : "M") + x.toFixed(1) + " " + y.toFixed(1);
    })
    .join("");
  return { path, move: prices.at(-1) - prices[0] };
}

export function drawMini(element, snapshot, delta, now = Date.now()) {
  // Include a bar exactly 24h old until the first millisecond past the edge.
  const start = Math.ceil((now - DAY) / QUARTER) * QUARTER;
  let line = lines.get(element);
  if (!line || line.snapshot !== snapshot || line.start !== start) {
    const { path, move } = geometry(snapshot, start);
    if (!path) {
      if (element.childElementCount) element.replaceChildren();
    } else if (path !== line?.path) {
      element.innerHTML =
        '<path d="' +
        path +
        'V34H0Z" fill="currentColor" opacity=".07"/><path d="' +
        path +
        '" fill="none" stroke="currentColor" stroke-width="1.4" stroke-linejoin="round" vector-effect="non-scaling-stroke"/>';
    }
    line = { snapshot, start, path, move };
    lines.set(element, line);
  }
  const change = delta ?? line.move;
  const color = change < 0 ? "down" : change > 0 ? "up" : "flat";
  if (line.path && !element.classList.contains(color)) element.setAttribute("class", "mini " + color);
}
