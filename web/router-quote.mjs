import { validBook } from "./impact.mjs";
import { routeImpact } from "./router.mjs";
import { savingsCurve } from "./router-curve.mjs";
import { ids } from "./router-settings.mjs";

function sameSide(a, b) {
  return a.length === b.length && a.every(([price, size], i) => price === b[i][0] && size === b[i][1]);
}

function sameLiquidity(a, b, ladder) {
  // Pool snapshots are immutable. A buy only consumes asks, but an updated
  // bid can cross them and invalidate the entire book. Check both snapshots.
  if (a === b) return true;
  return validBook(a) && validBook(b) && sameSide(a[ladder], b[ladder]);
}

// Only price and quantity affect the quote and the curve. Identical levels can
// arrive with new timestamps. Retain those receipts for age, risk and exports.
export function priceBooks(frame, previous, previousCurve) {
  const { asset, side, quantity, snapshot, fees } = frame;
  const ladder = side === "buy" ? "asks" : "bids";
  const unchanged =
    previous?.asset === asset &&
    previous.side === side &&
    previous.fees === fees &&
    ids.every((id) => sameLiquidity(previous.snapshot[id].book, snapshot[id].book, ladder));
  if (unchanged && previous.quantity === quantity) {
    const { result, grossSavings } = previous;
    return { curve: previousCurve, quoted: { ...frame, result, grossSavings } };
  }
  const books = {};
  for (const id of ids) if (snapshot[id].book) books[id] = snapshot[id].book;
  const curve = unchanged ? previousCurve : savingsCurve(books, side, fees);
  const result = routeImpact(books, quantity, side, fees);
  const grossSavings =
    result?.savings == null
      ? null
      : ids.some((id) => fees[id] !== 0)
        ? routeImpact(books, quantity, side)?.savings
        : result.savings;
  return { curve, quoted: { ...frame, result, grossSavings } };
}
