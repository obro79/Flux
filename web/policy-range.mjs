// What chance alone could do to each whole recording at 1×: the middle 95% of
// 4,000 draws of whole 30-second blocks within each market, in cents per order.
// `python3 -m scripts.policy_range` prints these, and policy-range.test.js runs
// it again. They cover no single market, delay, half or other risk weight.
const ranges = new Map([
  ["3c22cf67ac2da3c06a9861dab455d7c27ec7675af17d44de48d3e1e47f0dd6d2", [-0.29, -0.02]],
  ["abffa9fa2be62ba741f794a18b3e2045c1735917d3aeaac898626e608b1f74b7", [-9.8, 7.73]],
]);

export const rangeOf = (report) => ranges.get(report?.csvSha256) ?? null;

export const cents = (value, digits = Math.abs(value) < 1 ? 2 : 1) =>
  (value < 0 ? "−" : "+") + Math.abs(value).toFixed(digits) + "¢";

export const rangeText = (range) => (range ? range.map((value) => cents(value)).join(" to ") : "—");

export const isWhole = ({ asset, delay, period, percent }) =>
  !asset && !delay && period === "all" && percent === 100;

export const includesZero = ([low, high]) => low <= 0 && high >= 0;

export const rangeVerdict = (range) =>
  `95% range ${rangeText(range)}, ` +
  (includesZero(range) ? "which cannot be told from zero." : "only just outside what chance could do.");

// The careful router either keeps the split or sends the order to the very
// exchange it is graded against, and that order can only tie.
export const lossRule =
  "A loss is an order that did worse than one exchange alone. The router falls back to that exchange, so losses could not rise.";
