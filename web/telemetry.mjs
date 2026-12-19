// Tab-scoped measurements. Signed lag includes the difference between browser and exchange clocks.
export function feedSnapshot(store, venue, assets) {
  const totals = { new: 0, duplicate: 0, conflict: 0, invalid: 0 };
  for (const asset of assets) {
    const stats = store.stats(venue, asset);
    for (const key of Object.keys(totals)) totals[key] += stats[key];
  }
  const lag = store
    .recent(venue, null, 256)
    .map((t) => t.received - t.time)
    .sort((a, b) => a - b);
  return { ...totals, p95: lag[Math.ceil(lag.length * 0.95) - 1] ?? null };
}

// Five seconds of 250ms buckets cap memory independent of the message rate.
export class TradeMeter {
  #start;
  #total = 0;
  #buckets = Array.from({ length: 20 }, () => ({ index: -1, count: 0 }));
  constructor(now = performance.now()) {
    this.#start = now;
  }
  add(now = performance.now()) {
    const index = Math.floor(now / 250);
    const bucket = this.#buckets[index % this.#buckets.length];
    if (bucket.index !== index) {
      bucket.index = index;
      bucket.count = 0;
    }
    bucket.count++;
    this.#total++;
  }
  read(now = performance.now()) {
    const first = Math.floor(now / 250) - this.#buckets.length + 1;
    const count = this.#buckets.reduce((n, b) => n + (b.index >= first ? b.count : 0), 0);
    const seconds = (now - Math.max(this.#start, first * 250)) / 1000;
    return { total: this.#total, rate: seconds < 1 ? null : count / seconds };
  }
}
