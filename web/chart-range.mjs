// Timestamps count missing UTC buckets. Only observed closes establish a
// peak, a drawdown or a recovery, including the last unfinished candle.
export function rangeStats(bars, minutes) {
  if (!bars.length) return null;
  const first = bars[0];
  const last = bars.at(-1);
  const missing = (last.time - first.time) / (minutes * 60_000) + 1 - bars.length;
  let high = first.high,
    low = first.low,
    volume = 0,
    partial = 0;
  let highest = 0,
    drawdown = 0,
    peak = null,
    trough = null,
    recovery = null;
  const points = [];

  for (const [i, bar] of bars.entries()) {
    high = Math.max(high, bar.high);
    low = Math.min(low, bar.low);
    volume += bar.volume;
    if (bar.partial === true) partial++;

    // Strict comparisons keep the earliest pair when losses tie.
    if (bar.close > bars[highest].close) highest = i;
    const level = bars[highest].close;
    const drop = ((bar.close - level) / level) * 100;
    points.push(drop);
    if (drop < drawdown) {
      drawdown = drop;
      peak = highest;
      trough = i;
      recovery = null;
    } else if (peak !== null && recovery === null && bar.close >= bars[peak].close) {
      recovery = i;
    }
  }

  return {
    count: bars.length,
    missing,
    partial,
    open: first.open,
    close: last.close,
    high,
    low,
    volume,
    change: ((last.close - first.open) / first.open) * 100,
    drawdown,
    peak,
    trough,
    recovery,
    points,
  };
}
