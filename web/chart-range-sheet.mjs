import { formatChange, formatMarketPrice, venues } from "./catalog.mjs";
import { intervalLabel } from "./chart-intervals.mjs";
import { rangeStats } from "./chart-range.mjs";
import { icon } from "./marks.mjs";

const units = new Intl.NumberFormat("en-US", { maximumSignificantDigits: 7 });

// Each run starts again after a missing bucket. The zero line is the running
// high. Markers locate the peak and the subsequent worst close on this curve.
function drawdownTrace(bars, stats, minutes) {
  const { points, drawdown, peak, trough } = stats;
  const step = minutes * 60_000;
  const start = bars[0].time;
  const duration = bars.at(-1).time - start;
  const x = (i) => 5 + ((bars[i].time - start) / duration) * 410;
  const y = (i) => 6 + (points[i] / drawdown) * 72;
  const paths = [];
  for (let i = 0; i < bars.length; i++) {
    const begin = i;
    let line = `M${x(i)},${y(i)}`;
    while (i + 1 < bars.length && bars[i + 1].time - bars[i].time === step) {
      i++;
      line += ` L${x(i)},${y(i)}`;
    }
    if (begin === i) paths.push(`<circle cx="${x(i)}" cy="${y(i)}" r="2"/>`);
    else
      paths.push(`<path opacity=".12" d="${line} V6 H${x(begin)}Z"/>
      <path d="${line}" fill="none" stroke="currentColor" stroke-width="1.6" vector-effect="non-scaling-stroke"/>`);
  }
  return `<svg class="drawdown-trace" viewBox="0 0 420 86" preserveAspectRatio="none" aria-hidden="true">
    <path d="M0 6h420M0 42h420M0 78h420" stroke="var(--border)" fill="none"/>
    <path d="M${x(peak)} 6v72M${x(trough)} 6v72" stroke="var(--muted)" stroke-dasharray="3 4"/>
    ${paths.join("")}
    <circle cx="${x(peak)}" cy="6" r="3.6" fill="var(--ink)"/>
    <circle cx="${x(trough)}" cy="78" r="3.6"/>
  </svg>`;
}

export function showRangeStats({ asset, venue, minutes, bars, kind, replay }, showSheet, fromTime) {
  const stats = rangeStats(bars, minutes);
  const { peak, trough, recovery, change, drawdown, count, missing, partial } = stats;
  const money = (value) => formatMarketPrice(value, asset, "$");
  const stamp = (i, name) => {
    const iso = new Date(bars[i].time).toISOString();
    const label = minutes === 1440 ? iso.slice(0, 10) : iso.slice(5, 16).replace("T", " ");
    return `<time data-stat="${name}" datetime="${iso}">${label}</time>`;
  };
  const event = (label, name, i) =>
    `<div><dt>${label}</dt><dd>${stamp(i, name)} <b>${money(bars[i].close)}</b></dd></div>`;
  const bucket = intervalLabel(minutes);
  const quality = [];
  if (missing) quality.push(`${missing} missing`);
  if (partial) quality.push(`${partial} partial`);
  const declined = peak !== null;
  const display = change < 0 ? "down" : change > 0 ? "up" : "";
  const decline = declined
    ? `
    ${drawdownTrace(bars, stats, minutes)}
    <div class="drawdown-axis">${stamp(0, "start")}${stamp(count - 1, "end")}</div>
    <dl class="range-events">
      ${event("Peak", "peak", peak)}
      ${event("Trough", "trough", trough)}
      ${
        recovery === null
          ? "<div><dt>Recovery</dt><dd>Not in range</dd></div>"
          : event("Recovery", "recovery", recovery)
      }
    </dl>`
    : `<p>${count === 1 ? "Show more candles to measure a decline." : "No candle closed below an earlier close."}</p>`;
  showSheet(
    "Range stats",
    `<section id="rangeSummary">
    <div class="range-source">${asset}/USD · ${venues[venue]} · ${bucket} <span>${replay ? "Replay" : "Snapshot"}</span></div>
    <div class="range-period">${stamp(0, "first")} – ${stamp(count - 1, "last")} UTC</div>
    <div class="range-return"><strong class="${display}" data-stat="change">${formatChange(change)}</strong><span>Open to close</span></div>
    <dl class="range-values">
      <div><dt>Open</dt><dd>${money(stats.open)}</dd></div>
      <div><dt>Close</dt><dd>${money(stats.close)}</dd></div>
      <div><dt>High</dt><dd>${money(stats.high)}</dd></div>
      <div><dt>Low</dt><dd>${money(stats.low)}</dd></div>
      <div><dt>Volume · ${asset}</dt><dd>${units.format(stats.volume)}</dd></div>
      <div><dt>Candles</dt><dd data-stat="count">${count}</dd></div>
    </dl>
    ${quality.length ? `<p class="incomplete-range">${quality.join(" · ")}. Totals include only observed prices and volume.</p>` : ""}
    <h3>Max drawdown <strong class="${declined ? "down" : ""}" data-stat="drawdown">${formatChange(drawdown)}</strong></h3>
    ${decline}
    <p>${declined ? "Largest drop from a closing high to a later close. " : ""}${kind === "heikin" ? "Uses original candles. " : ""}The last candle may still be open.</p>
    ${declined ? `<button id="replayPeak">${icon("replayBars")}Replay from peak</button>` : ""}
  </section>`,
  );
  if (declined) {
    const action = document.getElementById("replayPeak");
    action.onclick = () => {
      action.closest("dialog").close();
      fromTime(bars[peak].time);
    };
  }
}
