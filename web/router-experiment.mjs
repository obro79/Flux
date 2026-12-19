import { routeImpact } from "./router.mjs";
import { evaluateExecution } from "./router-execution.mjs";
import { observeArrival, observeHorizons } from "./router-timing.mjs";
import { chooseRoute } from "./router-policy.mjs";
import { ids, perVenue, restrictBooks } from "./router-settings.mjs";

export const horizons = Object.freeze([0, 50, 100, 250, 500, 1000, 2000]);

export function quoteFrame({ asset, quantity, side, fees, enabled }, source, asOf) {
  const snapshot = restrictBooks(source, enabled);
  const books = Object.fromEntries(
    ids.filter((id) => snapshot[id].book).map((id) => [id, snapshot[id].book]),
  );
  if (Object.keys(books).length < 2) throw new Error("Wait for two live books, then run the test again.");
  const result = routeImpact(books, quantity, side, fees);
  if (!result) throw new Error("Check the size and fees, then try again.");
  return { asset, quantity, side, fees: Object.freeze({ ...fees }), snapshot, asOf, result };
}

// Each trial makes a new decision. Neither the allocation nor the comparison
// venue can change between that decision and the venue-specific arrival times.
export async function measureTrial(pool, settings, signal) {
  let frame, decision, history;
  const receipt = await observeArrival(pool, settings.delays, {
    signal,
    onDecision(snapshot, asOf) {
      frame = quoteFrame(settings, snapshot, asOf);
      history = settings.history?.snapshot(asOf, frame.asset);
      if (history) decision = chooseRoute(frame, settings.delays, history);
    },
  });
  return priceTrial(frame, receipt, receipt.elapsedMs, decision, history);
}

// All horizons share one decision and one observation window. Only the
// arrival books and their cutoffs differ from one sample to the next.
export async function measureHorizons(pool, settings, signal) {
  let frame, decisions, history;
  const { samples, elapsedMs } = await observeHorizons(pool, horizons, {
    signal,
    onDecision(snapshot, asOf) {
      frame = quoteFrame(settings, snapshot, asOf);
      history = settings.history?.snapshot(asOf, frame.asset);
      if (history)
        decisions = horizons.map((ms) =>
          chooseRoute(
            frame,
            perVenue(() => ms),
            history,
          ),
        );
    },
  });
  return samples.map((sample, i) => priceTrial(frame, sample, elapsedMs, decisions?.[i], history));
}

function priceTrial(frame, sample, elapsedMs, decision, history) {
  const { delays } = sample;
  const enabled = ids.filter((id) => frame.snapshot[id].state !== "excluded");
  const arrivals = restrictBooks(sample.arrivals, enabled);
  const outcome = evaluateExecution(frame, arrivals);
  if (outcome.status === "invalid") throw new Error("Could not price this observation. Run a fresh test.");
  const trial = { frame, delays, elapsedMs, arrivals, outcome };
  // BookHistory rows are immutable. Hold the quote-time references only,
  // including the empty array when there was no history to consult yet.
  if (decision) Object.assign(trial, { decision, history });
  return trial;
}
