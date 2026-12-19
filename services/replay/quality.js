"use strict";

const { minimumGrace, wholeSeconds, fractionalMicros } =
  typeof module !== "undefined" ? require("./deadline.js") : FluxDeadline;

// Subtract whole seconds before adding microseconds to avoid cancellation
// when two timestamps differ by only a few microseconds.
function arrivalLagMicros(event, time = wholeSeconds(event.time), arrival = wholeSeconds(event.arrival)) {
  return (arrival - time) * 1e6 + fractionalMicros(event.arrival) - fractionalMicros(event.time);
}

function summarizeTape(markets) {
  // Grouping by market hides the shared arrival clock. Sort a private array
  // once, then collect one lag per valid row and one deadline per identity.
  const events = markets.flatMap((m) => m.events).sort((a, b) => a.row - b.row);
  const counts = { rows: events.length, accepted: 0, duplicate: 0, late: 0, invalid: 0, conflicts: 0 };
  const lags = [],
    grace = [];
  let watermark = -Infinity;

  for (const event of events) {
    counts[event.status]++;
    if (event.status === "invalid") continue;
    const time = wholeSeconds(event.time),
      arrival = wholeSeconds(event.arrival);
    lags.push(arrivalLagMicros(event, time, arrival) / 1000);
    watermark = Math.max(watermark, arrival);
    if (event.projection === "conflict") counts.conflicts++;
    if (event.projection !== "new") continue;

    grace.push(minimumGrace(time, watermark));
  }

  // Two numeric sorts give nearest-rank percentiles without replaying each
  // candidate grace window. Total time O(n log n), extra space O(n).
  const ascending = (a, b) => a - b;
  lags.sort(ascending);
  grace.sort(ascending);
  const rank = (values, percent) => values[Math.ceil((values.length * percent) / 100) - 1] ?? null;
  return {
    ...counts,
    unique: grace.length,
    p50_ms: rank(lags, 50),
    p99_ms: rank(lags, 99),
    grace99: rank(grace, 99),
    grace100: rank(grace, 100),
  };
}

if (typeof module !== "undefined") module.exports = summarizeTape;
