import { splitRisk } from "./router-risk.mjs";

// Policy v1. Commit using only information available when the order was
// priced. Never substitute a different venue after seeing the arrival books.
export function chooseRoute(frame, delays, history) {
  const result = frame?.result;
  const keep = (reason) => ({ choice: "keep", reason, riskUsd: null, samples: 0, attempts: 0 });
  if (!result?.route.complete) return keep("partial");
  if (Object.keys(result.allocations).length === 1) return keep("single");
  if (result.savings == null || !result.baseline) return keep("capacity");
  const { riskUsd, samples, attempts } = splitRisk(frame, delays, history);
  if (riskUsd == null) return { ...keep("cold"), samples, attempts };
  const preferSingle = result.savings <= riskUsd;
  return {
    choice: preferSingle ? "single" : "keep",
    reason: preferSingle ? "risk" : "edge",
    riskUsd,
    samples,
    attempts,
  };
}

// Both arrival calculations already exist in evaluateExecution. The guided
// policy can only keep the quote-time route or take its original benchmark.
export function scoreChoice(decision, outcome) {
  const currentFull = outcome.route?.complete === true;
  const singleFull = outcome.single?.complete === true;
  const single = decision.choice === "single";
  return {
    currentFull,
    singleFull,
    awareFull: single ? singleFull : currentFull,
    currentSavings: outcome.savings,
    awareSavings: outcome.status !== "complete" ? null : single ? 0 : outcome.savings,
  };
}
