import { symbols, venues } from "./catalog.mjs";
import { validBook } from "./impact.mjs";
import { validBps } from "./router.mjs";
import { horizons, quoteFrame } from "./router-experiment.mjs";
import { evaluateExecution } from "./router-execution.mjs";
import { trialCSV } from "./router-trials.mjs";
import { chooseRoute } from "./router-policy.mjs";
import { policyCSV } from "./router-policy-trials.mjs";
import { encodeHistories, decodeHistories } from "./router-history-codec.mjs";

const FORMAT = "flux-execution-v1";
const PAIRED = "flux-execution-v2";
export const MAX_RECEIPT_BYTES = 2 * 1024 * 1024;
const ids = Object.keys(venues);
const states = ["open", "stale", "connecting", "offline", "unavailable", "retrying", "excluded"];
const fields = ["asset", "side", "quantity", "asOf", "fees", "snapshot", "delays", "arrivals"];

function check(condition, reason) {
  if (!condition) throw new Error(reason);
}

function shape(value, keys) {
  check(
    value &&
      typeof value === "object" &&
      !Array.isArray(value) &&
      Object.keys(value).length === keys.length &&
      keys.every((key) => Object.hasOwn(value, key)),
    "Unexpected or missing receipt fields",
  );
}

function timestamp(ms, limit) {
  check(Number.isSafeInteger(ms) && ms >= 0 && ms <= limit, "Invalid observation time");
}

function entry(value, cutoff) {
  shape(value, ["state", "seen", "book"]);
  const { state, seen, book } = value;
  check(states.includes(state), "Unknown venue state");
  if (seen !== null) timestamp(seen, cutoff);
  if (state !== "open") {
    check(book === null && (state !== "excluded" || seen === null), "Inactive venue contains data");
    return { state, seen, book: null };
  }
  check(seen !== null && cutoff - seen < 10000, "Missing or stale observation");
  shape(book, ["received", "bids", "asks"]);
  const { received, bids, asks } = book;
  timestamp(received, seen);
  check(validBook(book), "Invalid visible depth");
  return { state, seen, book: { received, bids, asks } };
}

// Read only the fields needed to replay this decision. Keep the same ordering
// across JSON pretty-printing and object key reordering.
function inputs(record) {
  const { asset, side, quantity, asOf, elapsedMs } = record;
  check(symbols.includes(asset) && ["buy", "sell"].includes(side), "Unknown market or side");
  check(
    Number.isFinite(quantity) &&
      quantity >= 1e-8 &&
      quantity <= 1e9 &&
      Number(quantity.toFixed(8)) === quantity,
    "Invalid base quantity",
  );
  timestamp(asOf, Date.UTC(10000, 0, 1) - 5001);
  for (const map of [record.fees, record.delays, record.snapshot, record.arrivals]) shape(map, ids);
  const fees = {},
    delays = {},
    snapshot = {},
    arrivals = {};
  for (const id of ids) {
    const fee = record.fees[id];
    const delay = record.delays[id];
    check(validBps(fee), "Invalid venue fee");
    check(Number.isInteger(delay) && delay >= 0 && delay <= 5000, "Invalid venue delay");
    const before = entry(record.snapshot[id], asOf);
    const after = entry(record.arrivals[id], asOf + delay);
    // An inactive venue cannot rejoin, and zero delay locks the decision.
    // A quiet feed can carry its exact pre-decision snapshot forward.
    // A new observation can share the decision millisecond.
    if (!before.book || delay === 0 || (after.book && after.seen < asOf)) {
      check(JSON.stringify(before) === JSON.stringify(after), "Inconsistent locked observation");
    } else {
      check(after.state !== "excluded", "Venue selection changed");
    }
    fees[id] = fee;
    delays[id] = delay;
    snapshot[id] = before;
    arrivals[id] = after;
  }
  const result = { asset, side, quantity, asOf, fees, snapshot, delays, arrivals };
  if (elapsedMs !== undefined) {
    check(Number.isInteger(elapsedMs), "Invalid elapsed time");
    result.elapsedMs = elapsedMs;
  }
  return result;
}

// A horizon sweep uses one timer for every row. Only that exact schedule can
// report a longer elapsed time than the individual venue deadlines allow.
function validateTiming(records) {
  const isSweep =
    records.length === horizons.length &&
    records.every((r, i) => ids.every((id) => r.delays[id] === horizons[i]));
  const decision = ({ asset, side, quantity, asOf, fees, snapshot, elapsedMs }) =>
    JSON.stringify([asset, side, quantity, asOf, fees, snapshot, elapsedMs]);
  for (const [index, r] of records.entries()) {
    const duration = isSweep ? horizons.at(-1) : Math.max(...Object.values(r.delays));
    if (r.elapsedMs !== undefined)
      check(r.elapsedMs >= duration && r.elapsedMs <= duration + 100, "Invalid elapsed time");
    if (!isSweep || !index) continue;
    check(decision(r) === decision(records[0]), "Inconsistent horizon decision");
    for (const id of ids) {
      const last = records[index - 1].arrivals[id];
      const next = r.arrivals[id];
      if (next.book) check(last.book && next.seen >= last.seen, "Inconsistent horizon observations");
    }
  }
  return isSweep;
}

export function replayTrial({ asset, side, quantity, asOf, fees, snapshot, delays, arrivals, elapsedMs, history }) {
  const enabled = ids.filter((id) => snapshot[id].state !== "excluded");
  const frame = quoteFrame({ asset, side, quantity, fees, enabled }, snapshot, asOf);
  // Only pre-decision books enter the policy. An empty history is a recorded
  // cold start. An absent history is a legacy file with no policy evidence.
  const decision = history && chooseRoute(frame, delays, history);
  const outcome = evaluateExecution(frame, arrivals);
  check(outcome.status !== "invalid", "Could not replay trial");
  const trial = { frame, delays, arrivals, outcome };
  if (decision) Object.assign(trial, { decision, history });
  if (elapsedMs !== undefined) trial.elapsedMs = elapsedMs;
  return trial;
}

// FNV-1a over normalized ASCII inputs catches accidental edits to unfilled
// depth as well. Anyone can regenerate this checksum. It proves no provenance.
function checksum(records) {
  let hash = 2166136261;
  const data = JSON.stringify(records);
  for (let i = 0; i < data.length; i++) hash = Math.imul(hash ^ data.charCodeAt(i), 16777619);
  return (hash >>> 0).toString(16).padStart(8, "0");
}

function count(trials) {
  check(Array.isArray(trials) && trials.length > 0 && trials.length <= 30, "Expected 1 to 30 trials");
}

function compare(records, data, verifyChecksum = false) {
  const sweep = validateTiming(records);
  const paired = data.format === PAIRED;
  const histories = paired ? decodeHistories(data.histories, records, { shared: sweep }) : null;
  if (verifyChecksum)
    check(data.checksum === checksum(paired ? [records, data.histories] : records), "Trial input checksum mismatch");
  const trials = records.map((record, i) => replayTrial({ ...record, history: histories?.[i] }));
  check(trialCSV(trials) === data.expectedCSV, "Recomputed trial CSV differs from the saved results");
  if (paired)
    check(policyCSV(trials) === data.expectedPolicyCSV, "Recomputed policy CSV differs from the saved results");
  return trials;
}

export function executionReceipt(trials, { quoteOnly = false } = {}) {
  count(trials);
  const records = trials.map(({ frame, delays, arrivals, elapsedMs }) => {
    const { asset, side, quantity, asOf, fees, snapshot } = frame;
    return inputs({ asset, side, quantity, asOf, fees, snapshot, delays, arrivals, elapsedMs });
  });
  const paired = !quoteOnly && trials.some((t) => t.decision != null || t.history != null);
  const data = { format: paired ? PAIRED : FORMAT, trials: records, expectedCSV: trialCSV(trials) };
  if (paired) {
    check(trials.every((t) => t.decision && Array.isArray(t.history)), "Incomplete policy history");
    data.histories = encodeHistories(trials);
    data.expectedPolicyCSV = policyCSV(trials);
  }
  data.checksum = checksum(paired ? [records, data.histories] : records);
  const text = JSON.stringify(data);
  if (text.length > MAX_RECEIPT_BYTES) throw new RangeError("Receipt too large");
  compare(records, data);
  return text;
}

export function verifyReceipt(text) {
  check(
    typeof text === "string" &&
      text.length <= MAX_RECEIPT_BYTES &&
      new TextEncoder().encode(text).length <= MAX_RECEIPT_BYTES,
    "Invalid receipt size",
  );
  let data;
  try {
    data = JSON.parse(text);
  } catch {
    throw new SyntaxError("Invalid receipt JSON");
  }
  const paired = data?.format === PAIRED;
  const keys = ["format", "trials", "expectedCSV", "checksum"];
  shape(data, paired ? [...keys, "histories", "expectedPolicyCSV"] : keys);
  check((paired || data.format === FORMAT) && typeof data.expectedCSV === "string", "Invalid receipt format");
  if (paired) check(typeof data.expectedPolicyCSV === "string", "Missing policy results");
  count(data.trials);
  const records = data.trials.map((record) => {
    shape(record, record && Object.hasOwn(record, "elapsedMs") ? [...fields, "elapsedMs"] : fields);
    return inputs(record);
  });
  return compare(records, data, true);
}
