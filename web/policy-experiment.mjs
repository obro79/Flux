import { quoteFrame } from "./router-experiment.mjs";
import { evaluateExecution } from "./router-execution.mjs";
import { referenceFees, takerBps } from "./router-fees.mjs";
import { ids, perVenue } from "./router-settings.mjs";
import { chooseRoute, scoreChoice } from "./router-policy.mjs";

const profiles = { entry: referenceFees, active: perVenue((id) => takerBps(id, 1e6)) };
const delays = [250, 1000];

// Dollar buckets scale the test across BTC and lower-priced tokens. Convert
// once per decision, before applying either strategy, fee tier or direction.
export function planBatch(asset, snapshot, asOf, history) {
  const mids = ids
    .map((id) => {
      const { bids, asks } = snapshot[id].book;
      return (bids[0][0] + asks[0][0]) / 2;
    })
    .sort((a, b) => a - b);
  const mid = (mids[1] + mids[2]) / 2;
  const plans = [];
  for (const usd of [10000, 50000]) {
    const quantity = Number((usd / mid).toFixed(8));
    for (const side of ["buy", "sell"]) {
      for (const [profile, fees] of Object.entries(profiles)) {
        const frame = quoteFrame({ asset, side, quantity, fees, enabled: ids }, snapshot, asOf);
        for (const delay of delays) {
          const decision = chooseRoute(
            frame,
            perVenue(() => delay),
            history,
          );
          plans.push({ usd, profile, delay, frame, decision });
        }
      }
    }
  }
  return plans;
}

export function gradeBatch(plans, samples) {
  const byDelay = new Map(
    samples.map(({ delays, arrivals }) => {
      if (!ids.every((id) => delays[id] === delays.coinbase)) throw Error("Mismatched policy deadlines");
      return [delays.coinbase, arrivals];
    }),
  );
  if (byDelay.size !== samples.length) throw Error("Duplicate policy deadline");
  if (byDelay.size !== delays.length || delays.some((ms) => !byDelay.has(ms)))
    throw Error("Incomplete arrival sample");
  return plans.map(({ usd, profile, delay, frame, decision }) => {
    const { asset, asOf, side, quantity, result } = frame;
    const outcome = evaluateExecution(frame, byDelay.get(delay));
    if (outcome.status === "invalid") throw Error("Invalid policy observation");
    return {
      asset,
      asOf,
      side,
      usd,
      quantity,
      delay,
      profile,
      baseline: result.baseline,
      legs: Object.keys(result.allocations).length,
      quote: result.savings,
      ...decision,
      status: outcome.status,
      ...scoreChoice(decision, outcome),
    };
  });
}
