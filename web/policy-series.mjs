import { signed } from "./usd.mjs";
import { units } from "./order-size.mjs";

export function switchSeries(switches, mode) {
  let total = 0;
  const perSwitch = mode === "each";
  const values = switches.map((row) => {
    if (row[4] == null) return null;
    const change = -row[4] || 0;
    total += change;
    return perSwitch ? change : total;
  });
  return {
    noun: "Switch",
    title: perSwitch ? "Change per switch" : "Cumulative change",
    style: perSwitch ? "bars" : "steps",
    context: perSwitch ? "vs. quote only" : "across matched switches",
    values,
    total: perSwitch ? null : total,
    format: signed,
  };
}

export function orderSeries(rows, mode) {
  // At a single-venue quote there is no split to compare with that venue.
  // Actual order quantity still varies as the reference midpoint changes.
  if (rows.every((row) => row.reason === "single")) {
    return {
      noun: "Order",
      title: "Order size",
      style: "quantity",
      context: rows[0].asset + " at the reference midpoint",
      values: rows.map((row) => row.quantity),
      format: units,
    };
  }
  return {
    noun: "Order",
    title: "Savings at arrival",
    style: "line",
    context: "vs. one venue after " + (rows[0].delay === 1000 ? "1 s" : "250 ms"),
    values: rows.map((row) => mode === "quoted" ? row.currentSavings : row.awareSavings),
    format: signed,
  };
}

// Keep the same decision time when moving between the two timelines.
export function positionAt(rows, timestamp) {
  const distance = (row) => Math.abs((row.asOf ?? row[0]) - timestamp);
  return rows.reduce((best, row, i) => distance(row) < distance(rows[best]) ? i : best, 0);
}

export function nextMatch(rows, start, matches) {
  for (let offset = 1; offset <= rows.length; offset++) {
    const i = (start + offset) % rows.length;
    if (matches(rows[i])) return i;
  }
  return start;
}
