import { formatChange } from "./catalog.mjs";

const paths = {
  left: "M15 5l-7 7 7 7",
  right: "M9 5l7 7-7 7",
  external: "M6 18 18 6M6 6h12v12",
  cursor: "M12 2v6m0 8v6M2 12h6m8 0h6M11 12h2",
  clock: "M22 12a10 10 0 1 1-20 0 10 10 0 0 1 20 0M12 6v6l4 2",
  pen: "M4 16 17 3l4 4L8 20l-5 1zM14 6l4 4M13 21h8",
  level: "M2 12h7m6 0h7M9 9h6v6H9z",
  trend: "M6 18 18 6M2 17h5v5H2zM17 2h5v5h-5z",
  rect: "M4 8v8m16 0V8M8 4h8m0 16H8M2 2h5v5H2zM17 2h5v5h-5zM2 17h5v5H2zM17 17h5v5h-5z",
  fib: "M3 4h18M3 9h18M3 12h18M3 15h18M3 20h18M4 20 20 4",
  magnet: "M4 4h5v9a3 3 0 1 0 6 0V4h5v9a8 8 0 1 1-16 0zM4 8h5m6 0h5",
  redo: "M20 4v7h-7M20 11l-4-4a8 8 0 1 0-1 12",
  area: "M3 20h18V5l-8 8-4-4-6 7zM8 15v2m4-1v1m5-4v4",
  heikin: "M5 6V3m0 16v-4M2.5 6h5v9h-5zM19 9V4m0 13v4m-2.5-12h5v8h-5zM12 11V7m0 11v3m-2.5-10h5v7h-5z",
  ohlc: "M6 3v16m12-13v15M2 14h4m0-7h4m4 2h4m0 7h4",
  spread: "M2 17l5-7 5 3 5-9 5 3M2 10l5 4 5-8 5 11 5-4",
  stats: "M3 20h18M5 16v-5M10 16V5M15 16V8M20 16V3",
  replayBars: "M4 4v16m4-15 11 7-11 7z",
  more: "M4 12a1 1 0 1 1-2 0 1 1 0 1 1 2 0m9 0a1 1 0 1 1-2 0 1 1 0 1 1 2 0m9 0a1 1 0 1 1-2 0 1 1 0 1 1 2 0",
  anchor: "M3 19h18M6 4v11M6 15c4-7 8-1 15-10M8 15a2 2 0 1 1-4 0 2 2 0 1 1 4 0",
  options:
    "M3 7h3m5 0h10M3 17h10m5 0h3M11 7a2.5 2.5 0 1 1-5 0 2.5 2.5 0 1 1 5 0Zm7 10a2.5 2.5 0 1 1-5 0 2.5 2.5 0 1 1 5 0Z",
  check: "M4 12l5 5L20 6",
  measure: "m3 16 13-13 5 5L8 21zM7 12l2 2m1-5 3 3m0-6 2 2",
  undo: "M4 4v7h7M4 11l4-4a8 8 0 1 1 1 12",
  clear: "M3 6h18M9 3h6m-9 3 1 15h10l1-15m-8 4v7m4-7v7",
  camera: "M3 7h4l2-3h6l2 3h4v13H3zM16 13a4 4 0 1 1-8 0 4 4 0 0 1 8 0",
  market: "M7 3v4m0 9v5M4 7h6v9H4zM17 2v8m0 8v4m-3-12h6v8h-6z",
  rewind: "M3 5v5h5M3 10a9 9 0 1 1 .6 6M10 8l6 4-6 4z",
  compare: "M8 4H3v16h5m8-16h5v16h-5M12 2v20",
  flow: "M3 3h6v6H3zM15 15h6v6h-6zM6 9v6a3 3 0 0 0 3 3h6M9 6h6a3 3 0 0 1 3 3v6",
  speed: "M3 18a10 10 0 1 1 18 0H3zM12 14l5-6m-9 3 1 1",
  link: "M10 13a5 5 0 0 0 7 .6l3-3a5 5 0 0 0-7-7l-2 2M14 11a5 5 0 0 0-7-.6l-3 3a5 5 0 0 0 7 7l2-2",
  indicators: "M3 16h2l4-11 4 15 4-12 2 8h3",
  down: "M6 9l6 6 6-6",
  line: "M2 18l7-8 4 4 9-10",
  expand: "M3 9V3h6m6 0h6v6M3 15v6h6m6 0h6v-6",
  shrink: "M9 3v6H3m12-6v6h6M9 21v-6H3m12 6v-6h6",
  download: "M12 3v12m-5-5 5 5 5-5M4 16v4h16v-4",
  pause: "M9 6v12M15 6v12",
  play: "M7 5l11 7-11 7z",
  close: "M6 6l12 12M6 18 18 6",
  plus: "M5 12h14M12 5v14",
  minus: "M5 12h14",
  reset: "M4 4v6h6M4 10a8.5 8.5 0 1 1 1 7",
  help: "M22 12a10 10 0 1 1-20 0 10 10 0 1 1 20 0M9 9a3 3 0 1 1 5 2.3c-1.3 1-2 1.2-2 2.7m0 3h.01",
  activity: "M2 12h5l3-8 4 16 3-8h5",
};
export function icon(name) {
  if (name === "github")
    return '<svg aria-hidden="true" viewBox="0 0 24 24" fill="currentColor"><path d="M12 .9a11.35 11.35 0 0 0-3.59 22.12c.56.11.77-.24.77-.54v-2.11c-3.15.69-3.82-1.34-3.82-1.34-.52-1.31-1.26-1.66-1.26-1.66-1.03-.7.08-.69.08-.69 1.14.08 1.74 1.18 1.74 1.18 1.01 1.73 2.65 1.23 3.29.94.1-.73.4-1.23.72-1.52-2.51-.29-5.16-1.26-5.16-5.62 0-1.24.44-2.26 1.17-3.05-.12-.29-.51-1.44.11-3 0 0 .96-.3 3.12 1.16a10.9 10.9 0 0 1 5.68 0c2.17-1.46 3.12-1.16 3.12-1.16.62 1.56.23 2.71.11 3 .73.79 1.17 1.81 1.17 3.05 0 4.37-2.65 5.32-5.17 5.6.41.36.77 1.05.77 2.12v3.1c0 .3.2.65.78.54A11.35 11.35 0 0 0 12 .9Z"/></svg>';
  return (
    '<svg aria-hidden="true" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-linecap="round" stroke-linejoin="round" stroke-width="' +
    (name === "pause" ? 3 : 1.7) +
    '"><path d="' +
    paths[name] +
    '"/></svg>'
  );
}
export { assets, venues } from "./catalog.mjs";

export function markChange(element, { delta, basis, basisTime }, label = element) {
  const estimate = basis === "candle";
  const text = (estimate ? "≈" : "") + formatChange(delta);
  if (label.textContent !== text) label.textContent = text;
  element.classList.toggle("up", delta > 0);
  element.classList.toggle("down", delta < 0);

  let hint = delta == null ? "24-hour change unavailable" : "24-hour change";
  if (basis === "ticker") hint = "24-hour change from the Kraken rolling ticker";
  if (estimate) {
    const utc = new Date(basisTime).toISOString().slice(0, 16).replace("T", " ");
    hint = "Estimated 24-hour change from the 15-minute candle opening at " + utc + " UTC";
  }
  if (element.title !== hint) {
    element.title = hint;
    element.setAttribute("aria-description", hint);
  }
}

export function markCached(element, cached) {
  if (element.hasAttribute("data-cached") === cached) return;
  element.toggleAttribute("data-cached", cached);
  if (cached) {
    element.title = "Cached price. Excluded from the price gap until this market updates.";
    element.setAttribute("aria-description", element.title);
  } else {
    element.removeAttribute("title");
    element.removeAttribute("aria-description");
  }
}
// Repeated radial motifs stay sharp when the watchlist scales down.
function radial(fragment) {
  return Array.from({ length: 6 }, (_, i) => `<g transform="rotate(${60 * i} 16 16)">${fragment}</g>`).join(
    "",
  );
}
const logos = {
  BTC: '<circle cx="16" cy="16" r="15.5" fill="#343941" stroke="#727985"/><g transform="rotate(14 16 16)" fill="white"><path d="M8 8h10q6 0 6 4 0 3-3 3.7 4 .5 4 4.5 0 4.3-7 4.3H8v-2.4h2.2V10.3H8zm6 2.7v4.1h3q3 0 3-2.1t-3-2zm0 6.6v4.5h3.7q3.2 0 3.2-2.2t-3.2-2.3z" fill-rule="evenodd"/><path d="M12 5h2v4h-2zM16 5h2v4h-2zM12 24h2v3h-2zM16 24h2v3h-2z"/></g>',
  ETH: '<circle cx="16" cy="16" r="16" fill="#627eea"/><path fill="#fff" d="M16 4 9 16l7 4zm0 17-7-4 7 11z"/><path fill="#c1cffd" d="m16 4 7 12-7 4zm0 17 7-4-7 11z"/><path fill="#445aa9" opacity=".55" d="m9 16 7-3 7 3-7 4z"/>',
  SOL: '<circle cx="16" cy="16" r="15.5" fill="#090a0e" stroke="#34353a"/><path fill="#45e6be" d="M9 8h17l-3.5 4H5.5z"/><path fill="#65b6ee" d="M5.5 14h17l3.5 4H9z"/><path fill="#ab78ff" d="M9 20h17l-3.5 4H5.5z"/>',
  XRP: '<circle cx="16" cy="16" r="15.5" fill="#16181c" stroke="#525963"/><path fill="#fff" d="M5 8h4l4.3 4.2a3.9 3.9 0 0 0 5.4 0L23 8h4l-6.3 6a6.8 6.8 0 0 1-9.4 0ZM5 24h4l4.3-4.2a3.9 3.9 0 0 1 5.4 0L23 24h4l-6.3-6a6.8 6.8 0 0 0-9.4 0Z"/>',
  DOGE: '<circle cx="16" cy="16" r="16" fill="#ad963e"/><circle cx="16" cy="16" r="13.5" fill="none" stroke="#dece88"/><path fill="white" fill-rule="evenodd" d="M10 7h6a9 9 0 0 1 0 18h-6v-8H7v-2h3zm3.5 3v5H19v2h-5.5v5H16a6 6 0 0 0 0-12z"/>',
  ADA:
    '<circle cx="16" cy="16" r="16" fill="#1645a6"/><g fill="#fff">' +
    radial(
      '<circle cx="16" cy="11.8" r="1.75"/><circle cx="12.2" cy="9.4" r="1.25"/><circle cx="16" cy="5.8" r="1.05"/><circle cx="12.7" cy="4.2" r=".74"/><circle cx="19.3" cy="4.2" r=".74"/>',
    ) +
    "</g>",
  LINK: '<circle cx="16" cy="16" r="16" fill="#315bd4"/><path fill="#fff" fill-rule="evenodd" d="M16 4 26.4 10v12L16 28 5.6 22V10zm0 4.5L9.5 12.25v7.5L16 23.5l6.5-3.75v-7.5z"/>',
  AVAX: '<circle cx="16" cy="16" r="16" fill="#df4144"/><path fill="white" d="M15 6.5q1-1.8 2 0l2.7 4.7q.5.9 0 1.8l-5.1 8.9q-.6 1.1-1.8 1.1H7q-1.7 0-.8-1.6zm6.8 10.2q.8-1.4 1.6 0l2.8 4.9q.8 1.4-.9 1.4h-5.4q-1.7 0-.9-1.4z"/>',
  LTC: '<circle cx="16" cy="16" r="16" fill="#345d9d"/><path fill="white" d="M14 6h4.5l-2.1 8 4.2-1.5-.8 3-4.2 1.5-1.2 4.5H24l-1 3.5H9.1l1.7-6.3-3.2 1.1.8-3 3.2-1.1z"/>',
  SUI: '<circle cx="16" cy="16" r="16" fill="#478dd9"/><path d="M16 5C14 9 8.5 14 8.5 18.3a7.5 7.5 0 0 0 15 0C23.5 14 18 9 16 5ZM15.7 6c-4.5 10 6.5 8.9 5.1 17.8" fill="none" stroke="#fff" stroke-width="2" stroke-linejoin="round"/>',
  XLM: '<circle cx="16" cy="16" r="16" fill="#f0f2f5"/><path d="M8 17a8.1 8.1 0 0 1 13-7.4M24 15a8.1 8.1 0 0 1-13 7.4M5 18.6 27 7.5M5 24.5l22-11.1" fill="none" stroke="#131519" stroke-width="2.1"/>',
  DOT:
    '<circle cx="16" cy="16" r="15.5" fill="#110913" stroke="#47213a"/><g fill="#f62892">' +
    radial('<ellipse cx="16" cy="6.6" rx="4.4" ry="2.35"/>') +
    "</g>",
  coinbase:
    '<circle cx="16" cy="16" r="16" fill="#2365ff"/><circle cx="16" cy="16" r="10" fill="white"/><rect x="12" y="12" width="8" height="8" rx="1.5" fill="#2365ff"/>',
  kraken:
    '<path d="M2 24v-8a14 14 0 0 1 28 0v9a2.5 2.5 0 0 1-5 0v-6a1.4 1.4 0 0 0-2.8 0v6a2.3 2.3 0 0 1-4.6 0v-6a1.6 1.6 0 0 0-3.2 0v6a2.3 2.3 0 0 1-4.6 0v-6a1.4 1.4 0 0 0-2.8 0v6a2.5 2.5 0 0 1-5 0z" fill="#976cff"/>',
  bitstamp:
    '<rect x="1" y="1" width="30" height="30" rx="8" fill="#24b079"/><path fill="white" d="M9 7h5v6c7-4 13 3 9 10-3 4-8 3-10 1v2H9zm5 12a2.8 2.8 0 1 0 5.6 0 2.8 2.8 0 1 0-5.6 0" fill-rule="evenodd"/>',
  bitfinex:
    '<path fill="#82c95c" d="M4 27C0 11 18 8 29 3 28 22 19 31 4 27"/><path fill="#43835d" d="M4 27 29 3C27 22 19 31 4 27"/>',
};
export function mark(name) {
  return '<svg viewBox="0 0 32 32" aria-hidden="true">' + logos[name] + "</svg>";
}
