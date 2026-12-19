import { venues } from "./catalog.mjs";

const ids = Object.keys(venues);
const STALE_MS = 10_000;
const MAX_LATE_MS = 100;
const MAX_DRIFT_MS = 50;

function sample(entry, now) {
  const { state = "offline", book, seen } = entry ?? {};
  const validSeen = Number.isFinite(seen) && seen <= now;
  if (state !== "open") return { state, book: null, seen: validSeen ? seen : null };
  if (!validSeen || now - seen >= STALE_MS || !Number.isFinite(book?.received) || book.received > seen)
    return { state: "stale", book: null, seen: validSeen ? seen : null };
  return { state, book, seen };
}

const validDelay = (ms) => Number.isInteger(ms) && ms >= 0 && ms <= 5000;

export async function observeArrival(pool, delays, { signal, onDecision } = {}) {
  if (signal?.aborted) throw new DOMException("Observation cancelled", "AbortError");
  if (
    !delays ||
    typeof delays !== "object" ||
    Array.isArray(delays) ||
    Object.keys(delays).length !== ids.length
  )
    throw new RangeError("Set a delay for each venue.");
  const locked = { ...delays };
  if (!ids.every((id) => validDelay(locked[id])))
    throw new RangeError("Venue delays must be whole milliseconds from 0 to 5000.");

  const { asOf, snapshot, elapsedMs, samples } = await observe(pool, [locked], signal, onDecision);
  return { asOf, snapshot, elapsedMs, ...samples[0] };
}

export async function observeHorizons(pool, horizons, { signal, onDecision } = {}) {
  if (signal?.aborted) throw new DOMException("Observation cancelled", "AbortError");
  if (!Array.isArray(horizons) || !horizons.length || horizons.length > 12)
    throw new RangeError("Choose between 1 and 12 horizons.");
  const schedule = [];
  let previous = -1;
  for (const ms of horizons) {
    if (!validDelay(ms) || ms <= previous)
      throw new RangeError("Horizons must increase in whole milliseconds from 0 to 5000.");
    schedule.push(Object.fromEntries(ids.map((id) => [id, ms])));
    previous = ms;
  }
  return observe(pool, schedule, signal, onDecision);
}

async function observe(pool, schedule, signal, onDecision) {
  const duration = Math.max(...Object.values(schedule.at(-1)));
  const firstDeadline = Math.min(...schedule.flatMap(Object.values).filter((ms) => ms > 0));
  const samples = schedule.map((delays) => ({ delays, arrivals: {} }));
  const snapshot = {};
  const latest = {};
  const pending = {};
  const page = globalThis.document;
  let timer, unsubscribe, abort, interrupted;
  try {
    return await new Promise((resolve, reject) => {
      abort = () => reject(new DOMException("Observation cancelled", "AbortError"));
      interrupted = () => reject(new Error("Observation interrupted. Keep this tab visible and try again."));
      signal?.addEventListener("abort", abort);
      page?.addEventListener("visibilitychange", interrupted);
      page?.addEventListener("freeze", interrupted);
      if (page?.hidden) return interrupted();

      const start = performance.now();
      const asOf = Date.now();
      let previous = asOf;
      function checkClock(now) {
        const elapsed = now - asOf;
        const drift = Math.abs(elapsed - (performance.now() - start));
        if (page?.hidden || now < previous || drift > MAX_DRIFT_MS || elapsed > duration + MAX_LATE_MS) {
          interrupted();
          return false;
        }
        previous = now;
        return true;
      }

      // Each venue advances independently. Commit the last validated book
      // only when a later event crosses a deadline, or at the final timer.
      // This keeps a single current book per feed, even during busy periods.
      function closeBefore(id, elapsed) {
        while (pending[id] < samples.length) {
          const { delays, arrivals } = samples[pending[id]];
          if (delays[id] >= elapsed) break;
          arrivals[id] = sample(latest[id], asOf + delays[id]);
          pending[id]++;
        }
      }

      unsubscribe = pool.watch((id, entry) => {
        const last = latest[id];
        if (!last?.book || pending[id] === samples.length) return;
        const now = Date.now();
        if (!checkClock(now)) return;
        // Receipt precedes parsing. Only the callback time establishes that
        // a validated book was available to the caller by the cutoff.
        closeBefore(id, now - asOf);
        if (pending[id] === samples.length) return;
        const next = sample(entry, now);
        // A late refresh cannot repair a gap or reconnect during this trial.
        if (next.book && (next.seen < last.seen || now - last.seen >= STALE_MS)) {
          latest[id] = { state: "stale", book: null, seen: last.seen };
        } else {
          latest[id] = next;
        }
      });
      const initial = pool.latest(asOf);
      for (const id of ids) {
        snapshot[id] = latest[id] = sample(initial[id], asOf);
        pending[id] = 0;
        closeBefore(id, 1); // Zero delay always uses the decision, even within the same millisecond.
      }

      // Commit to the decision before yielding to the next socket event.
      onDecision?.(snapshot, asOf);
      // A synchronous decision blocks socket events. Do not count a trial
      // if that work already consumed the first positive arrival window.
      if (onDecision && performance.now() - start >= firstDeadline) return interrupted();
      function finish() {
        const now = Date.now();
        if (!checkClock(now)) return;
        const elapsedMs = now - asOf;
        if (elapsedMs < duration) {
          timer = setTimeout(finish, duration - elapsedMs);
          return;
        }
        for (const id of ids) closeBefore(id, Infinity);
        resolve({ asOf, snapshot, elapsedMs, samples });
      }
      timer = setTimeout(finish, Math.max(0, asOf + duration - Date.now()));
    });
  } finally {
    clearTimeout(timer);
    unsubscribe?.();
    signal?.removeEventListener("abort", abort);
    page?.removeEventListener("visibilitychange", interrupted);
    page?.removeEventListener("freeze", interrupted);
  }
}
