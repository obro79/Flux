import { venues } from "./catalog.mjs";
import { referenceFees, takerBps } from "./router-fees.mjs";
import { validBps } from "./router.mjs";

export const ids = Object.keys(venues);
export const perVenue = (fn) => Object.fromEntries(ids.map((id) => [id, fn(id)]));
export const defaultDelays = Object.freeze(perVenue(() => 250));

export function parseRate(value) {
  return typeof value === "string" &&
    /^(?:\d{1,4}(?:\.\d{1,2})?|\.\d{1,2})$/.test(value) &&
    validBps(Number(value))
    ? Number(value)
    : null;
}

export function parseDelay(value) {
  return typeof value === "string" && /^\d{1,4}$/.test(value) && Number(value) <= 5000 ? Number(value) : null;
}

function parseList(params, key, parse, fallback) {
  if (!params.has(key)) return fallback;
  const values = params.get(key).split(",").map(parse);
  if (params.getAll(key).length !== 1 || values.length !== ids.length || values.includes(null)) return null;
  return Object.fromEntries(ids.map((id, index) => [id, values[index]]));
}

export function readSettings(params) {
  const fees = parseList(params, "fees", parseRate, referenceFees);
  const delays = parseList(params, "delays", parseDelay, defaultDelays);
  const chosen = params.has("venues") ? params.get("venues").split(",") : ids;
  const valid =
    params.getAll("venues").length <= 1 &&
    chosen.length >= 2 &&
    new Set(chosen).size === chosen.length &&
    chosen.every((id) => ids.includes(id));
  return { fees, delays, enabled: valid ? ids.filter((id) => chosen.includes(id)) : null };
}

export function writeSettings(params, { fees, enabled, delays }) {
  // Persist explicit zero fees. An omitted parameter opens the latest entry schedule.
  params.set("fees", fees ? ids.map((id) => fees[id]).join(",") : "invalid");
  if (enabled?.length !== ids.length) params.set("venues", enabled ? enabled.join(",") : "invalid");
  else params.delete("venues");
  if (!delays || ids.some((id) => delays[id] !== defaultDelays[id]))
    params.set("delays", delays ? ids.map((id) => delays[id]).join(",") : "invalid");
  else params.delete("delays");
}

export function restrictBooks(snapshot, enabled) {
  return perVenue((id) =>
    enabled?.includes(id) ? snapshot[id] : { state: "excluded", book: null, seen: null },
  );
}

export function feeLabel(fees) {
  if (!fees) return "Check fees";
  if (ids.every((id) => fees[id] === referenceFees[id])) return "Entry fees";
  if (ids.every((id) => fees[id] === takerBps(id, 100000))) return "$100K tier";
  if (ids.every((id) => fees[id] === takerBps(id, 1e6))) return "$1M tier";
  return ids.every((id) => fees[id] === 0) ? "Zero fees" : "Custom fees";
}

// The study used these exact fee profiles. A custom route should never be
// presented as a recorded match, even if its size happens to be in the study.
const recordedProfiles = new Map([
  ["60,80,40,0", "reference"],
  ["18,18,18,0", "active"],
  ["0,0,0,0", "zero"],
]);
export function studyLink({ asset, side, quantity, fees }, enabled) {
  const study = "/study.html";
  if (asset !== "BTC" || enabled?.length !== ids.length || !fees) return study;
  const profile = recordedProfiles.get(ids.map((id) => fees[id]).join(","));
  const sizes = side === "buy" ? [1, 5, 10, 15] : [5];
  return profile && sizes.includes(quantity)
    ? study + "?" + new URLSearchParams({ order: side + "-" + quantity, profile })
    : study;
}
