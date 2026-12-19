"use strict";

// Deadline evidence is calculated on inspection. Seeking and playback never
// sort the tape, replay it a second time, or retain a second copy of the rows.
const FluxDeadline = (() => {
  const tape = typeof module !== "undefined" ? require("./tape.js") : FluxTape;
  const wholeSeconds = (iso) => Date.parse(iso.slice(0, 19) + "Z") / 1000;
  const fractionalMicros = (iso) => Number(iso.slice(20, -1).padEnd(6, "0"));
  const minuteEnd = (seconds) => (Math.floor(seconds / 60) + 1) * 60;

  // Seal before insertion. Even equality needs one more whole second of grace.
  function minimumGrace(eventSeconds, watermarkSeconds) {
    return Math.max(0, watermarkSeconds + 1 - minuteEnd(eventSeconds));
  }

  function inspect(markets, event, graceSeconds) {
    if (event.status === "invalid") return null;
    const minute = event.time.slice(0, 16);
    let source,
      owner,
      firstRow,
      candle = null;
    let highest = "";
    for (const market of markets) {
      // Rows remain in physical order inside each market, but not across markets.
      let first,
        snapshot = null;
      for (const row of market.events) {
        if (row.row > event.row) break;
        if (row.status === "invalid") continue;
        const arrival = tape.precise(row.arrival);
        if (arrival > highest || (arrival === highest && row.row < source.row)) {
          highest = arrival;
          source = row;
          owner = market;
        }
        if (!row.time.startsWith(minute)) continue;
        if (row.id === event.id) first ??= row.row;
        if (row.candle) snapshot = row.candle;
        if (row.row === event.row) {
          firstRow = first;
          candle = snapshot;
        }
      }
    }
    const time = wholeSeconds(event.time);
    const watermark = wholeSeconds(source.arrival);
    const deadline = minuteEnd(time) + graceSeconds;
    return {
      deadline: new Date(deadline * 1000).toISOString(),
      minuteEnd: new Date(minuteEnd(time) * 1000).toISOString(),
      watermark: source.arrival,
      watermarkRow: source.row,
      exchange: owner.exchange,
      product: owner.product,
      offsetMicros: (watermark - deadline) * 1e6 + fractionalMicros(source.arrival),
      requiredGrace: minimumGrace(time, watermark),
      firstRow,
      candle,
    };
  }

  function preview(markets, event, seconds) {
    if (event.status === "invalid") return null;
    const minute = event.time.slice(0, 16);
    const target = markets.find((m) => m.events.some((e) => e.row === event.row));
    const { requiredGrace } = inspect(markets, event, seconds);
    // If the minute is still open, it was open for every earlier row too.
    // Only this market and minute can affect its candle. For a shorter window
    // keep all markets so the engine also sees the receipt that sealed it.
    const open = seconds >= requiredGrace;
    const prefix = (open ? [target] : markets).map((m) => ({
      ...m,
      events: m.events.filter((e) => e.row <= event.row && (!open || e.time.startsWith(minute))),
    }));
    const replay = tape.replay(prefix, seconds);
    const rows = replay.find((m) => m.events.at(-1)?.row === event.row).events;
    const last = rows.findLast((e) => e.candle && e.time.startsWith(minute));
    return { status: rows.at(-1).status, candle: last?.candle ?? null };
  }

  return { inspect, preview, minimumGrace, wholeSeconds, fractionalMicros };
})();

if (typeof module !== "undefined") module.exports = FluxDeadline;
