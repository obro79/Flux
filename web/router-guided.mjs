import { rankedDepth } from "./router.mjs";

// Display and held-quote export only. Execution trials need the original decision.
export function selectedFrame(frame, decision) {
  if (decision?.choice === "keep") return frame;
  if (decision?.choice !== "single") throw new Error("Unknown route choice");

  const { result, snapshot, quantity, side, fees = {} } = frame;
  const baseline = result?.baseline;
  const single = result?.singles?.[baseline];
  if (!baseline || !single?.complete || single.filled !== quantity || single.remaining !== 0)
    throw new Error("A complete single-venue baseline is required");

  // A venue summary measures impact from its own best. The route row uses
  // the best raw quote across all eligible books, including unallocated ones.
  const books = Object.fromEntries(Object.keys(result.singles).map((id) => [id, snapshot[id]?.book]));
  const depth = rankedDepth(books, quantity, side, fees);
  const rows = depth?.byVenue[baseline];
  const best = depth?.candidates.find((row) => row.price === result.route.best);
  const selected = rows && best && depth.sweep(rows, best);
  if (!selected?.summary.complete || selected.summary.net !== single.net)
    throw new Error("The selected baseline does not match the quoted books");

  return {
    ...frame,
    result: {
      ...result,
      route: selected.summary,
      allocations: selected.allocations,
      savings: 0,
      savingsBps: 0,
    },
  };
}
