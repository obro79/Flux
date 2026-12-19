import { horizons } from "./router-experiment.mjs";
import { replayTrial } from "./router-receipt.mjs";
import { ids, perVenue, restrictBooks } from "./router-settings.mjs";
import { validBps } from "./router.mjs";

function venueMap(map, valid) {
  if (!map || typeof map !== "object" || Array.isArray(map)) return false;
  return (
    Object.keys(map).length === ids.length && ids.every((id) => Object.hasOwn(map, id) && valid(map[id]))
  );
}

// verifyReceipt normalizes map order and validates observations. A recorded
// batch is eligible only when all seven rows describe the same decision.
export function isSweep(trials) {
  if (!Array.isArray(trials) || trials.length !== horizons.length) return false;
  let seed;
  for (const [i, trial] of trials.entries()) {
    if (!trial?.frame || !venueMap(trial.delays, (delay) => delay === horizons[i])) return false;
    const { asset, quantity, side, asOf, fees, snapshot } = trial.frame;
    if (!venueMap(fees, validBps) || !venueMap(snapshot, Boolean) || !venueMap(trial.arrivals, Boolean))
      return false;
    const decision = JSON.stringify([asset, quantity, side, asOf, fees, snapshot, trial.elapsedMs]);
    if (i === 0) seed = decision;
    else if (decision !== seed) return false;
  }
  return true;
}

export function simulateScenario(trials, { fees, enabled, delays } = {}) {
  if (!isSweep(trials)) throw new Error("Choose a verified delay sweep with one decision.");
  if (!venueMap(fees, validBps)) throw new Error("Set a valid fee for each venue.");
  if (!venueMap(delays, (ms) => horizons.includes(ms)))
    throw new Error("Choose a recorded delay for each venue.");
  const { asset, quantity, side, asOf, snapshot } = trials[0].frame;
  if (
    !Array.isArray(enabled) ||
    enabled.length < 2 ||
    new Set(enabled).size !== enabled.length ||
    !enabled.every((id) => ids.includes(id) && snapshot[id].state === "open" && snapshot[id].book)
  )
    throw new Error("Choose at least two distinct venues open at the decision.");

  // Each leg gets its exact recorded observation, even if it was offline.
  // replayTrial plans from the decision alone, then prices that fixed plan.
  const arrivals = perVenue((id) => trials[horizons.indexOf(delays[id])].arrivals[id]);
  return replayTrial({
    asset,
    quantity,
    side,
    asOf,
    fees,
    snapshot: restrictBooks(snapshot, enabled),
    history: trials[0].history,
    delays: { ...delays },
    arrivals: restrictBooks(arrivals, enabled),
  });
}
