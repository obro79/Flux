// Native UTC candle sizes common to all four USD feeds, in minutes.
export const chartMinutes = Object.freeze([1, 5, 15, 60, 1440]);

export function intervalLabel(minutes) {
  return minutes === 1440 ? "1D" : minutes === 60 ? "1h" : minutes + "m";
}

// Whole UTC boundaries stay in place while panning. On daily charts
// use real calendar months rather than labelling fixed 30-day intervals.
const tickMinutes = [
  1, 2, 3, 5, 10, 15, 20, 30, 60, 120, 180, 240, 360, 480, 720, 1440, 2880, 4320, 7200, 10080, 20160,
];
export function* utcGrid(start, end, minMinutes) {
  const minutes = tickMinutes.find((n) => n >= minMinutes);
  if (minutes) {
    const step = minutes * 60_000;
    const monday = minutes >= 10080 ? 4 * 86400000 : 0;
    const first = Math.ceil((start - monday) / step) * step + monday;
    for (let t = first; t < end; t += step) yield t;
    return;
  }
  const months = Math.max(1, Math.ceil(minMinutes / (31 * 1440)));
  const date = new Date(start);
  const year = date.getUTCFullYear();
  const month = Math.ceil(date.getUTCMonth() / months) * months;
  for (let m = month; Date.UTC(year, m, 1) < end; m += months) {
    const t = Date.UTC(year, m, 1);
    if (t >= start) yield t;
  }
}
