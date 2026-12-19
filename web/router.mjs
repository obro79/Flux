import { venues } from "./catalog.mjs";
import { prepareSweep, ratio, validBook } from "./impact.mjs";

// Round-trip the decimal input. A valid value such as 0.29 can have a
// non-integer binary product when multiplied by 100.
export function validBps(value) {
  return Number.isFinite(value) && value >= 0 && value <= 1000 && Math.round(value * 100) / 100 === value;
}

function record(value) {
  return (
    value !== null &&
    typeof value === "object" &&
    [null, Object.prototype].includes(Object.getPrototypeOf(value))
  );
}

// The caller supplies fresh snapshots. Each book must be uncrossed on its
// own, but price differences between venues are part of the comparison.
export function rankedDepth(books, quantity, side, fees) {
  if (!record(books) || !record(fees) || !Number.isFinite(quantity) || quantity <= 0) return null;
  if (side !== "buy" && side !== "sell") return null;
  const buy = side === "buy";
  const rows = [];
  for (const venue of Object.keys(venues)) {
    const bps = Object.hasOwn(fees, venue) ? fees[venue] : 0;
    if (!validBps(bps)) return null;
    if (!Object.hasOwn(books, venue) || !validBook(books[venue])) continue;
    const depth = buy ? books[venue].asks : books[venue].bids;
    depth.forEach(([price, available], i) => {
      rows.push({ price, available, venue, level: i + 1, bps });
    });
  }
  if (!rows.length) return null;

  // A signed rate lets one stable sort handle both sides, preserving
  // catalog order for ties. The curve and fill table use identical ranks.
  const prepared = prepareSweep(rows, quantity, buy);
  const byVenue = {};
  for (const row of prepared.candidates) {
    row.rate = buy ? row.netUnits : -row.netUnits;
    (byVenue[row.venue] ??= []).push(row);
  }
  prepared.candidates.sort((a, b) => (a.rate === b.rate ? 0 : a.rate < b.rate ? -1 : 1));
  return { ...prepared, byVenue };
}

export function routeImpact(books, quantity, side, fees = {}) {
  const prepared = rankedDepth(books, quantity, side, fees);
  if (!prepared) return null;
  const { candidates, sweep, dollars, byVenue } = prepared;
  const buy = side === "buy";
  const better = (a, b) => (buy ? a < b : a > b);
  const singles = {};
  let baseline = null;
  let baselineNet = 0n;
  for (const [venue, depth] of Object.entries(byVenue)) {
    const result = sweep(depth);
    if (!result) return null;
    singles[venue] = result.summary;
    if (result.summary.complete && (!baseline || better(result.net, baselineNet))) {
      baseline = venue;
      baselineNet = result.net;
    }
  }

  // Raw impact uses the best displayed quote before fees.
  const best = candidates.reduce((a, b) => (better(b.priceUnits, a.priceUnits) ? b : a));
  const result = sweep(candidates, best);
  if (!result) return null;
  const { summary: route, allocations, net } = result;
  let savings = null;
  let savingsBps = null;
  if (baseline && route.complete && Object.keys(singles).length >= 2) {
    const delta = buy ? baselineNet - net : net - baselineNet;
    savings = dollars(delta);
    savingsBps = ratio(delta, baselineNet, 4);
    if (!Number.isFinite(savingsBps) || delta < 0n) return null;
  }
  return { singles, route, baseline, savings, savingsBps, allocations };
}
