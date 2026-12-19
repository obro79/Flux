import { venues } from "./catalog.mjs";

const ids = Object.keys(venues);
const INTERVAL_MS = 125;
export const MAX_GAP_MS = 4 * INTERVAL_MS;
const STALE_MS = 10_000;
export const WINDOW_MS = 25_000;
export const MAX_SAMPLES = 205;

function fresh(entry, now) {
  return (
    entry?.state === "open" &&
    Number.isFinite(entry.seen) &&
    entry.seen <= now &&
    now - entry.seen < STALE_MS &&
    Number.isFinite(entry.book?.received) &&
    entry.book.received <= entry.seen
  );
}

// DepthPool already freezes the full ladder. Keep its references on the hot
// path and make an immutable copy only for an unfrozen pool implementation.
function immutable(book) {
  const frozen = (rows) => Object.isFrozen(rows) && rows.every(Object.isFrozen);
  if (Object.isFrozen(book) && frozen(book.bids) && frozen(book.asks)) return book;
  const levels = (rows) => Object.freeze(rows.map(([price, size]) => Object.freeze([price, size])));
  return Object.freeze({ received: book.received, bids: levels(book.bids), asks: levels(book.asks) });
}

function row(time, books) {
  return Object.freeze({ time, books: Object.freeze(books) });
}

export class BookHistory {
  #rows = [];
  #seen = {};
  #lastClock;
  #timer;
  #unsubscribe;
  #asset;
  #page;

  constructor(pool) {
    this.pool = pool;
  }

  start(asset) {
    if (this.#unsubscribe && this.#asset === asset) return;
    this.stop();
    this.#asset = asset;
    this.#page = globalThis.document;
    this.#page?.addEventListener("visibilitychange", this.#reset);
    this.#page?.addEventListener("freeze", this.#reset);
    this.#unsubscribe = this.pool.watch((id, entry) => {
      // Status transitions can begin and end between consecutive samples.
      // Never append a tick here: active venues must not be overweighted.
      if (this.#page?.hidden || !Object.hasOwn(venues, id)) return;
      const now = Date.now();
      this.#checkClock(now);
      this.#observe(id, entry, now);
    });
    this.#sample();
    this.#timer = setInterval(() => this.#sample(), INTERVAL_MS);
  }

  stop() {
    clearInterval(this.#timer);
    this.#unsubscribe?.();
    this.#unsubscribe = undefined;
    this.#page?.removeEventListener("visibilitychange", this.#reset);
    this.#page?.removeEventListener("freeze", this.#reset);
    this.#reset();
  }

  snapshot(asOf, asset) {
    if (!this.#unsubscribe || asset !== this.#asset || !Number.isFinite(asOf)) return [];
    this.#checkClock(Date.now());
    return this.#rows.filter(({ time }) => time >= asOf - WINDOW_MS && time <= asOf);
  }

  #reset = () => {
    this.#rows = [];
    this.#seen = {};
    this.#lastClock = undefined;
  };

  #checkClock(now) {
    const last = this.#rows.at(-1)?.time;
    if (this.#page?.hidden || now < this.#lastClock || now - last > MAX_GAP_MS) this.#reset();
    this.#lastClock = now;
  }

  #observe(id, entry, now) {
    const previous = this.#seen[id];
    const valid = fresh(entry, now);
    if (previous !== undefined && (!valid || entry.seen < previous || now - previous >= STALE_MS)) {
      // Rebuild instead of changing any snapshot already used for a decision.
      this.#rows = this.#rows.map((sample) =>
        sample.books[id] ? row(sample.time, { ...sample.books, [id]: null }) : sample,
      );
    }
    this.#seen[id] = valid ? entry.seen : undefined;
    return valid;
  }

  #sample() {
    const time = Date.now();
    this.#checkClock(time);
    if (this.#page?.hidden || time === this.#rows.at(-1)?.time) return;
    const current = this.pool.latest(time);
    const books = {};
    for (const id of ids) {
      const entry = current[id];
      books[id] = this.#observe(id, entry, time) ? immutable(entry.book) : null;
    }
    this.#rows.push(row(time, books));
    while (this.#rows.length > MAX_SAMPLES || time - this.#rows[0].time > WINDOW_MS) this.#rows.shift();
  }
}
