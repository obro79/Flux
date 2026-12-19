import { horizons } from "./router-experiment.mjs";
import { ids, parseRate, perVenue } from "./router-settings.mjs";

const kinds = ["decision", "replay"];
const keys = new Set(["delay", "fees", "delays", "venues"]);
const timings = horizons.map(String);

export function recording(hash) {
  const name = hash.slice(1).split("?", 1)[0];
  return kinds.includes(name) ? name : null;
}

export class ScenarioError extends Error {
  constructor() {
    super("This link has invalid fees, venues or delays. Open the original example to start again.");
  }
}

function requireValid(condition) {
  if (!condition) throw new ScenarioError();
}

function numbers(raw, parse) {
  const values = raw.split(",").map(parse);
  requireValid(values.length === ids.length && values.every(Number.isFinite));
  return perVenue((id) => values[ids.indexOf(id)]);
}

export function readScenario(hash) {
  requireValid(recording(hash) && hash.length <= 512);
  const query = new URLSearchParams(hash.split("?").slice(1).join("?"));
  for (const key of query.keys()) requireValid(keys.has(key) && query.getAll(key).length === 1);
  const index = timings.indexOf(query.get("delay") ?? "1000");
  requireValid(index >= 0);
  const fees = query.has("fees") ? numbers(query.get("fees"), parseRate) : null;
  const enabled = query.get("venues")?.split(",") ?? [...ids];
  requireValid(enabled.length >= 2 && enabled.length === new Set(enabled).size);
  requireValid(enabled.every((id) => ids.includes(id)));
  requireValid(!query.has("venues") || query.has("delays"));
  const delays = query.has("delays")
    ? numbers(query.get("delays"), (ms) => timings.includes(ms) ? Number(ms) : null)
    : null;
  return { index, fees, mix: delays ? { delays, enabled } : null };
}

// Only the two built-in recordings are addressable. Keep rates explicit so
// a later exchange schedule update cannot silently reprice a shared example.
// All simulation inputs stay in the fragment, outside the HTTP request.
export function scenarioHash(kind, { index, fees, mix }) {
  requireValid(kinds.includes(kind));
  const query = new URLSearchParams();
  const list = (values) => ids.map((id) => values[id]).join(",");
  if (horizons[index] !== 1000) query.set("delay", horizons[index]);
  if (fees) query.set("fees", list(fees));
  if (mix) {
    query.set("delays", list(mix.delays));
    if (mix.enabled.length !== ids.length) query.set("venues", mix.enabled.join(","));
  }
  const fields = query.toString().replaceAll("%2C", ",");
  return "#" + kind + (fields ? "?" + fields : "");
}
