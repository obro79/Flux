import { subscribeDepth } from "./depth.mjs";

const STALE_MS = 10_000;

function immutableBook({ bids, asks, received }) {
  const copy = (levels) => Object.freeze(levels.map(([price, size]) => Object.freeze([price, size])));
  return Object.freeze({ bids: copy(bids), asks: copy(asks), received });
}

export class DepthPool {
  #entries = new Map();
  #watchers = new Set();

  constructor({ onBook = () => {}, onStatus = () => {}, subscribe = subscribeDepth } = {}) {
    this.onBook = onBook;
    this.onStatus = onStatus;
    this.subscribe = subscribe;
  }

  // Start with latest() after registration. Pull even when a chart delivery is pending.
  watch(consumer) {
    if (!this.#watchers.size) {
      for (const entry of this.#entries.values()) {
        const book = entry.readTop?.();
        if (book) entry.latest = immutableBook(book);
      }
    }
    const listener = { consumer };
    this.#watchers.add(listener);
    return () => {
      if (!this.#watchers.delete(listener) || this.#watchers.size) return;
      for (const entry of this.#entries.values()) entry.latest = null;
    };
  }

  #notify(venue, state, book, seen) {
    if (!this.#watchers.size) return;
    const observation = Object.freeze({ state, book, seen });
    for (const listener of [...this.#watchers]) {
      // An earlier listener can switch markets synchronously.
      if (book && this.#entries.get(venue)?.latest !== book) break;
      if (!this.#watchers.has(listener)) continue;
      try {
        listener.consumer(venue, observation);
      } catch (error) {
        // A failing observer must not interrupt other listeners or the chart delivery.
        console.error("Depth observer failed", error);
      }
    }
  }

  sync(asset, venues) {
    const wanted = new Set(venues);
    for (const [venue, entry] of this.#entries) {
      if (entry.asset === asset && wanted.has(venue)) continue;
      this.#entries.delete(venue);
      entry.stop?.();
      this.#notify(venue, "offline", null, entry.latest?.received ?? entry.lastSeen ?? entry.seen);
    }
    for (const venue of wanted) {
      if (this.#entries.has(venue)) continue;
      const entry = { asset, state: "connecting", book: null, seen: null };
      this.#entries.set(venue, entry);
      const current = () => this.#entries.get(venue) === entry;
      entry.stop = this.subscribe({
        venue,
        asset,
        onStatus: (state) => {
          if (!current()) return;
          entry.state = state;
          if (state !== "open") {
            entry.book = entry.readTop = null;
            entry.lastSeen = entry.latest?.received ?? entry.lastSeen;
            entry.latest = null;
            this.#notify(venue, state, null, entry.lastSeen ?? entry.seen);
          }
          if (!current()) return;
          this.onStatus(venue, state);
        },
        onUpdate: (readTop) => {
          if (!current() || entry.state !== "open") return;
          entry.readTop = readTop;
          entry.lastSeen = null;
          if (!this.#watchers.size) return;
          const book = readTop();
          if (!book) return;
          entry.latest = immutableBook(book);
          this.#notify(venue, "open", entry.latest, book.received);
        },
        onSample: (received) => {
          if (!current() || entry.state !== "open") return;
          const { book, seen } = entry;
          entry.seen = received;
          if (!book || Date.now() - seen < STALE_MS) return;
          // A venue selected while stale has an empty ladder. Changed levels
          // publish synchronously after onSample, so only restore an unchanged book.
          queueMicrotask(() => {
            if (!current() || entry.book !== book || entry.seen !== received) return;
            const age = Date.now() - received;
            if (age >= 0 && age < STALE_MS && book.received <= received) this.onBook(venue, book);
          });
        },
        onBook: (book) => {
          if (!current() || entry.state !== "open") return;
          entry.seen = book.received;
          entry.book = immutableBook(book);
          this.onBook(venue, entry.book);
        },
      });
      // subscribeDepth can synchronously notify a listener that stops the pool.
      if (!current()) {
        entry.stop();
        return;
      }
    }
  }

  snapshot(now = Date.now()) {
    return this.#snapshot(now, false);
  }

  latest(now = Date.now()) {
    return this.#snapshot(now, this.#watchers.size > 0);
  }

  #snapshot(now, watching) {
    const result = {};
    for (const [venue, entry] of this.#entries) {
      let { state, book, seen } = entry;
      if (watching) {
        book = entry.latest ?? book;
        seen = entry.latest?.received ?? entry.lastSeen ?? seen;
      }
      if (!Number.isFinite(seen) || seen > now) seen = null;
      if (state === "open") {
        if (!book) state = "connecting";
        else if (seen === null || now - seen >= STALE_MS || book.received > now) state = "stale";
      }
      result[venue] = { state, book: state === "open" ? book : null, seen };
    }
    return result;
  }

  stop() {
    this.sync(null, []);
    this.#watchers.clear();
  }
}
