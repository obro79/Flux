export { usd, signed } from "./usd.mjs";

export const count = (n) => n.toLocaleString("en-US");
export const hue = (v) => (v > 0 ? "gain" : v < 0 ? "loss" : "");
export const change = (s) => (s.matched ? (s.awareTotal - s.currentTotal) / s.matched : null);

const metrics = [
  "n", "matched", "currentTotal", "awareTotal", "overrides", "matchedOverrides",
  "avoided", "missed", "currentLosses", "awareLosses", "currentFull", "awareFull",
];

export function totals(rows) {
  const aggregate = {};
  for (const key of metrics) aggregate[key] = rows.reduce((sum, row) => sum + row[key], 0);
  return aggregate;
}

// For sensitivity to delay, intersect complete outcomes at the decision level.
// The per-delay report above deliberately includes all eligible decisions instead.
export function pairedDelays(cohorts) {
  const matched = cohorts.reduce((sum, row) => sum + row.matched, 0);
  return [250, 1000].map((delay) => {
    const result = { delay, matched };
    for (const key of ["currentTotal", "awareTotal", "currentLosses", "awareLosses", "overrides"]) {
      result[key] = cohorts.reduce((sum, row) => {
        const sample = row.delays.find((item) => item.delay === delay);
        return sum + sample[key];
      }, 0);
    }
    return result;
  });
}
