import { symbols, venues } from "./catalog.mjs";

// These are the recording's assumptions, independent of later live fee changes.
export const recordedRates = Object.freeze({
  entry: Object.freeze([60, 80, 40, 0]),
  active: Object.freeze([18, 18, 18, 0]),
});
const ids = Object.keys(venues);
const periods = [250, 1000];
const validMarket = (asset, side) => symbols.includes(asset) && ["buy", "sell"].includes(side);

export function policyLink({ asset, side, fees, delays }, enabled) {
  if (!validMarket(asset, side)) return "/policy.html";
  const profile = Object.keys(recordedRates).find((key) =>
    ids.every((id, i) => fees?.[id] === recordedRates[key][i]),
  );
  const delay = periods.find((ms) => ids.every((id) => delays?.[id] === ms));
  const fallback = [];
  if (!profile) fallback.push("fees");
  if (!delay) fallback.push("delay");
  if (!Array.isArray(enabled) || enabled.length !== ids.length || !ids.every((id) => enabled.includes(id)))
    fallback.push("venues");

  const query = new URLSearchParams({
    asset,
    side,
    profile: profile ?? "entry",
    delay: delay ?? 250,
    usd: 10000,
    from: "router",
  });
  if (fallback.length) query.set("fallback", fallback.join(","));
  return "/policy.html?" + query;
}

export function policyOriginNote(params) {
  if (params.get("from") !== "router") return "";
  const fallback = new Set((params.get("fallback") ?? "").split(","));
  const changes = [];
  if (fallback.has("fees")) changes.push("entry fees");
  if (fallback.has("delay")) changes.push("250 ms on each venue");
  if (fallback.has("venues")) changes.push("all four venues");
  const note = "The recording uses fixed USD amounts, so your Router quantity doesn’t carry over.";
  return changes.length
    ? note + " Unavailable settings were replaced with " + new Intl.ListFormat("en").format(changes) + "."
    : note;
}

const decimal = new Intl.NumberFormat("en-US", { useGrouping: false, maximumFractionDigits: 8 });

export function liveRouteLink({ profile, delay, side }, asset, quantity) {
  if (!validMarket(asset, side) || !Object.hasOwn(recordedRates, profile) || !periods.includes(delay))
    return "/?view=router";
  const query = new URLSearchParams({
    view: "router",
    asset,
    side,
    policy: "aware",
    fees: recordedRates[profile].join(","),
    delays: ids.map(() => delay).join(","),
  });
  if (Number.isFinite(quantity) && quantity > 0 && quantity <= 1e9) {
    const size = decimal.format(quantity);
    if (Number(size) === quantity) query.set("size", size);
  }
  return "/?" + query;
}
