import { marketKey } from "./catalog.mjs";

const HEADER =
  "kind,exchange,product_id,received_at_utc,side,book_side,requested_base,status," +
  "filled_base,remaining_base,notional_usd,best_usd,vwap_usd,impact_bps," +
  "level,price_usd,available_base,taken_base,cumulative_base,subtotal_usd";
const MAX_LEVELS = 25; // Visible levels per side delivered by depth.mjs.

// Preserve the number's round-trip digits, including sub-tick values.
function decimal(value, allowZero = false) {
  if (!Number.isFinite(value) || value < 0 || (!allowZero && value === 0))
    throw new Error("Invalid simulated fill value");
  const [coefficient, exponent] = String(value).split("e");
  if (!exponent) return coefficient;
  const digits = coefficient.replace(".", "");
  const point = 1 + Number(exponent);
  if (point <= 0) return "0." + "0".repeat(-point) + digits;
  return digits.padEnd(point, "0");
}

export function impactCSV({ venue, asset, received, quantity, result }) {
  // Only catalog identifiers, fixed labels, unsigned decimals and UTC times enter cells.
  if (!marketKey(venue, asset)) throw new Error("Unknown market");
  if (!Number.isSafeInteger(received) || received < 0 || received >= Date.UTC(10000, 0, 1))
    throw new Error("Invalid book timestamp");

  const snapshot = ["simulated", venue, asset + "-USD", new Date(received).toISOString()];
  const requested = decimal(quantity);
  const rows = [HEADER];
  for (const side of ["buy", "sell"]) {
    const { best, filled, remaining, notional, vwap, impactBps, complete, levels } = result[side];
    if (!Array.isArray(levels) || !levels.length || levels.length > MAX_LEVELS)
      throw new Error("Invalid simulated fill levels");
    if (complete !== (remaining === 0)) throw new Error("Invalid simulated fill status");
    const summary = [
      ...snapshot,
      side,
      side === "buy" ? "asks" : "bids",
      requested,
      complete ? "complete" : "partial",
      decimal(filled),
      decimal(remaining, true),
      decimal(notional),
      decimal(best),
      decimal(vwap),
      decimal(impactBps, true),
    ];
    for (let i = 0; i < levels.length; i++) {
      const { price, available, taken, cumulative, subtotal } = levels[i];
      rows.push(
        [
          ...summary,
          i + 1,
          decimal(price),
          decimal(available),
          decimal(taken),
          decimal(cumulative),
          decimal(subtotal),
        ].join(","),
      );
    }
  }
  return rows.join("\r\n") + "\r\n";
}
