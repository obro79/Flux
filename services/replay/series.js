"use strict";

const FluxSeries = (() => {
  function rollup(bucket, event, i) {
    const minute = event.candle;
    // The minute snapshots already resolve time and ID ties. An edit to the
    // earliest or latest minute may change that endpoint even after later rows.
    if (minute.timestamp <= bucket.first) {
      bucket.first = minute.timestamp;
      bucket.open = minute.open;
    }
    if (minute.timestamp >= bucket.last) {
      bucket.last = minute.timestamp;
      bucket.close = minute.close;
    }
    bucket.high = Math.max(bucket.high, minute.high);
    bucket.low = Math.min(bucket.low, minute.low);
    // Only this trade is new. Summing cumulative minute volumes would recount it.
    bucket.volume += event.size;
    bucket.notional += event.price * event.size;
    return {
      timestamp: bucket.timestamp,
      open: bucket.open,
      high: bucket.high,
      low: bucket.low,
      close: bucket.close,
      volume: bucket.volume,
      trades: bucket.history.length + 1,
      vwap: bucket.notional / bucket.volume,
      i,
    };
  }

  function snapshot(history, index) {
    let lo = 0,
      hi = history.length;
    while (lo < hi) {
      const mid = (lo + hi) >>> 1;
      if (history[mid].i <= index) lo = mid + 1;
      else hi = mid;
    }
    return history[lo - 1];
  }

  function build(events, intervalMinutes = 1) {
    if (![1, 5, 15, 60].includes(intervalMinutes)) throw new RangeError("Unsupported candle interval");
    const width = intervalMinutes * 60000;
    const buckets = new Map();
    const opens = [];
    let earliest = Infinity,
      open;
    events.forEach((event, i) => {
      if (event.status === "accepted" && event.candle) {
        const minute = event.candle;
        const start = Math.floor(Date.parse(minute.timestamp) / width) * width;
        if (!buckets.has(start)) {
          buckets.set(start, {
            timestamp: new Date(start).toISOString(),
            first: minute.timestamp,
            last: minute.timestamp,
            high: minute.high,
            low: minute.low,
            volume: 0,
            notional: 0,
            history: [],
          });
        }
        const bucket = buckets.get(start);
        const next = intervalMinutes === 1 ? { ...minute, i } : rollup(bucket, event, i);
        bucket.history.push(next);
        if (start <= earliest) {
          earliest = start;
          open = next.open;
        }
      }
      opens.push(open);
    });

    const histories = [...buckets.keys()].sort((a, b) => a - b).map((key) => buckets.get(key).history);
    const all = histories.map((history) => history.at(-1));
    // Each subtree records when its first candle appeared. Seeking backwards
    // can skip whole future ranges, even when buckets arrived in reverse order.
    let leaves = 1;
    while (leaves < histories.length) leaves *= 2;
    const first = new Float64Array(2 * leaves).fill(Infinity);
    histories.forEach((history, n) => {
      first[leaves + n] = history[0].i;
    });
    for (let n = leaves - 1; n > 0; n--) first[n] = Math.min(first[2 * n], first[2 * n + 1]);

    function at(index, limit = 120) {
      const result = [];
      function visit(n) {
        if (result.length >= limit || first[n] > index || first[n] === Infinity) return;
        if (n >= leaves) result.push(snapshot(histories[n - leaves], index));
        else {
          visit(2 * n + 1);
          visit(2 * n);
        }
      }
      visit(1);
      return result.reverse();
    }
    return { at, all, openAt: (index) => opens[Math.min(index, opens.length - 1)] };
  }

  return { build };
})();
if (typeof module !== "undefined") module.exports = FluxSeries;
