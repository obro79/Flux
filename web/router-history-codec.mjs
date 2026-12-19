import { validSide } from "./impact.mjs";
import { MAX_GAP_MS, MAX_SAMPLES, WINDOW_MS } from "./router-motion.mjs";
import { ids } from "./router-settings.mjs";

function check(condition, reason) {
  if (!condition) throw new Error("Invalid history " + reason);
}

function tuple(value, size) {
  check(Array.isArray(value) && value.length === size, "tuple");
}

function timestamp(time, cutoff) {
  check(Number.isSafeInteger(time) && time >= 0 && time <= cutoff, "timestamp");
}

function validateWindow(frame, rows) {
  check(Array.isArray(rows) && rows.length <= MAX_SAMPLES, "window");
  check(frame.side === "buy" || frame.side === "sell", "side");
  timestamp(frame.asOf, Number.MAX_SAFE_INTEGER);
  let previous = -1;
  return (time, position) => {
    timestamp(time, frame.asOf);
    check(time > previous && frame.asOf - time <= WINDOW_MS, "sample order or age");
    // The live sampler resets after a pause, including one before the quote.
    if (position > 0) check(time - previous <= MAX_GAP_MS, "sample gap");
    if (position === rows.length - 1) check(frame.asOf - time <= MAX_GAP_MS, "decision gap");
    previous = time;
  };
}

// First-use indices make both tables canonical. Identical price ladders can
// have different receipts. Identical times can have different nulls after a
// disconnect, so share the full sample only when every slot matches.
function dictionary() {
  const values = [];
  const indices = new Map();
  // Scoped to this synchronous pass. Overlapping windows normally share
  // immutable ladder objects, even before comparing their numeric contents.
  const references = new WeakMap();
  function add(value) {
    if (references.has(value)) return references.get(value);
    const key = JSON.stringify(value);
    if (!indices.has(key)) {
      indices.set(key, values.length);
      values.push(value);
    }
    const index = indices.get(key);
    references.set(value, index);
    return index;
  }
  return { values, add };
}

function reference(table, index) {
  check(Number.isInteger(index) && index >= 0 && index < table.length, "reference");
  return table[index];
}

// Wire format: [ladders, samples, windows]. Each window indexes the samples.
// Each sample is [time, ...slots] in catalog order, with null or [received,
// ladderIndex] per venue. Keep all levels: splitRisk also uses the last price
// to decide when to switch to decimal arithmetic.
export function encodeHistories(trials) {
  check(Array.isArray(trials) && trials.length >= 1 && trials.length <= 30, "trial count");
  const ladders = dictionary();
  const samples = dictionary();
  const windows = trials.map(({ frame, history }) => {
    const buy = frame.side === "buy";
    const checkTime = validateWindow(frame, history);
    return Array.from(history, ({ time, books }, position) => {
      checkTime(time, position);
      const slots = ids.map((id) => {
        if (frame.snapshot[id].state === "excluded" || books[id] === null) return null;
        const book = books[id];
        timestamp(book?.received, time);
        const rows = buy ? book.asks : book.bids;
        check(validSide(rows, buy), "depth");
        return [book.received, ladders.add(rows)];
      });
      return samples.add([time, ...slots]);
    });
  });
  return [ladders.values, samples.values, windows];
}

export function decodeHistories(encoded, frames, { shared = false } = {}) {
  check(Array.isArray(frames) && frames.length >= 1 && frames.length <= 30, "trial count");
  tuple(encoded, 3);
  const [ladders, samples, windows] = encoded;
  tuple(windows, frames.length);
  check(Array.isArray(samples) && samples.length <= frames.length * MAX_SAMPLES, "sample count");
  check(Array.isArray(ladders) && ladders.length <= samples.length * ids.length, "ladder count");
  const usedSamples = dictionary();
  const usedLadders = dictionary();
  const histories = frames.map((frame, i) => {
    const buy = frame.side === "buy";
    const checkTime = validateWindow(frame, windows[i]);
    if (shared && i > 0) {
      tuple(windows[i], windows[0].length);
      check(windows[i].every((ref, j) => ref === windows[0][j]), "shared window");
    }
    return Array.from(windows[i], (index, position) => {
      const sample = reference(samples, index);
      tuple(sample, 1 + ids.length);
      const time = sample[0];
      checkTime(time, position);
      const books = {};
      for (const [venueIndex, id] of ids.entries()) {
        const slot = sample[venueIndex + 1];
        if (slot === null) {
          books[id] = null;
          continue;
        }
        check(frame.snapshot[id].state !== "excluded", "excluded venue");
        tuple(slot, 2);
        const [received, ref] = slot;
        timestamp(received, time);
        const rows = reference(ladders, ref);
        check(validSide(rows, buy), "depth");
        check(usedLadders.add(rows) === ref, "ladder index");
        books[id] = { received, [buy ? "asks" : "bids"]: rows };
      }
      check(usedSamples.add(sample) === index, "sample index");
      return { time, books };
    });
  });
  check(
    usedSamples.values.length === samples.length && usedLadders.values.length === ladders.length,
    "unused data",
  );
  return histories;
}
