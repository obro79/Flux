import { symbols, venues } from "./catalog.mjs";
import { validBps } from "./router.mjs";

const exchanges = Object.keys(venues);
const states = ["open", "stale", "connecting", "offline", "unavailable", "retrying", "excluded"];
const metadata =
  "kind,row_type,as_of_utc,product_id,side,requested_base,baseline_exchange,savings_usd,savings_bps";
const venueFields = "exchange,state,changed_at_utc,seen_at_utc,fee_bps,allocated_base";
const totals =
  "status,filled_base,remaining_base,best_usd,notional_usd,vwap_usd,impact_bps,fee_usd,net_usd,net_vwap_usd";
const fillFields =
  "step,level,price_usd,available_base,taken_base,cumulative_base,subtotal_usd,level_fee_usd,level_net_usd";
const blank = (fields) => Array(fields.split(",").length).fill("");

function timestamp(ms) {
  if (!Number.isSafeInteger(ms) || ms < 0 || ms >= Date.UTC(10000, 0, 1))
    throw new Error("Invalid routing timestamp");
  return new Date(ms).toISOString();
}

// Preserve round-trip digits without exponent notation or locale separators.
function decimal(value) {
  if (!Number.isFinite(value) || value < 0) throw new Error("Invalid routing amount");
  const [coefficient, exponent] = String(value).split("e");
  if (!exponent) return coefficient;
  const digits = coefficient.replace(".", "");
  const point = 1 + Number(exponent);
  return point <= 0 ? "0." + "0".repeat(-point) + digits : digits.padEnd(point, "0");
}

function positive(value) {
  if (!(typeof value === "number" && value > 0)) throw new Error("Expected positive routing amount");
  return decimal(value);
}

function summary(order) {
  if (order.complete !== (order.remaining === 0)) throw new Error("Invalid routing status");
  return [
    order.complete ? "complete" : "partial",
    positive(order.filled),
    decimal(order.remaining),
    positive(order.best),
    positive(order.notional),
    positive(order.vwap),
    decimal(order.impactBps),
    decimal(order.fee),
    positive(order.net),
    positive(order.netVwap),
  ];
}

export function routerCSV({ asset, side, quantity, fees = {}, asOf, snapshot, result }) {
  if (!symbols.includes(asset) || !["buy", "sell"].includes(side)) throw new Error("Invalid market or side");
  const { singles, route, baseline, savings, savingsBps, allocations } = result;
  if (baseline !== null && (!exchanges.includes(baseline) || !singles[baseline]?.complete))
    throw new Error("Invalid routing baseline");
  if (baseline === null && (savings !== null || savingsBps !== null))
    throw new Error("Savings require a complete baseline");
  const context = [
    timestamp(asOf),
    asset + "-USD",
    side,
    positive(quantity),
    baseline ?? "",
    savings === null ? "" : decimal(savings),
    savingsBps === null ? "" : decimal(savingsBps),
  ];
  const rows = [[metadata, venueFields, totals, fillFields].join(",")];
  function append(type, venue, order, fill = blank(fillFields)) {
    rows.push(["simulated", type, ...context, ...venue, ...order, ...fill].join(","));
  }

  append("route", blank(venueFields), summary(route));
  const active = new Map();
  for (const venue of exchanges) {
    const { state, book, seen } = snapshot[venue];
    const fee = Object.hasOwn(fees, venue) ? fees[venue] : 0;
    const allocated = Object.hasOwn(allocations, venue) ? allocations[venue] : 0;
    if (!validBps(fee)) throw new Error("Invalid fee rate");
    if (!states.includes(state) || (state === "open") !== Boolean(book))
      throw new Error("Invalid venue state");
    const single = singles[venue];
    if (Boolean(single) !== Boolean(book) || (!single && allocated !== 0))
      throw new Error("Inconsistent venue allocation");
    const fields = [
      venue,
      state,
      book ? timestamp(book.received) : "",
      !book && (seen == null || seen === 0) ? "" : timestamp(seen),
      fee,
      decimal(allocated),
    ];
    if (single) active.set(venue, fields);
    append("venue", fields, single ? summary(single) : blank(totals));
  }

  const { levels } = route;
  if (!Array.isArray(levels) || !levels.length || levels.length > 25 * active.size)
    throw new Error("Invalid route length");
  for (let i = 0; i < levels.length; i++) {
    const { venue, level, price, available, taken, cumulative, subtotal, fee, net } = levels[i];
    if (!active.has(venue) || !Number.isInteger(level) || level < 1 || level > 25)
      throw new Error("Invalid venue or level");
    append("fill", active.get(venue), blank(totals), [
      i + 1,
      level,
      positive(price),
      positive(available),
      positive(taken),
      positive(cumulative),
      positive(subtotal),
      decimal(fee),
      positive(net),
    ]);
  }
  return rows.join("\r\n") + "\r\n";
}
