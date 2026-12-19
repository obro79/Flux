// Offline benchmark of the exact store used by the Markets page.
import assert from "node:assert/strict";
import { cpus } from "node:os";
import { pathToFileURL } from "node:url";
import { parseArgs } from "node:util";
import { symbols } from "../web/catalog.mjs";
import { chartMinutes as intervals } from "../web/chart-intervals.mjs";
import { LiveStore } from "../web/live-store.mjs";

const venues = ["coinbase", "kraken", "bitstamp", "bitfinex"];
const markets = venues.flatMap((venue) => symbols.map((asset) => ({ venue, asset })));
const capacity = 65_536;
const tapeLimit = 4096;
const sampleStride = 101;
const epoch = Date.UTC(2026, 0, 1);

function workload(events, seed) {
  let state = seed;
  function random() {
    state = (Math.imul(1664525, state) + 1013904223) >>> 0;
    return state / 2 ** 32;
  }
  // Label by construction. A repeated ID spans all 48 markets in each round.
  const rows = [],
    expected = [];
  let unique = 0,
    oldest,
    evictions = 0;
  function send(trade, status) {
    rows.push({ ...trade, received: epoch + rows.length * 50 });
    expected.push(status);
  }
  while (rows.length < events) {
    const probe = unique % (capacity + 1) === capacity;
    if (probe) {
      // A repeat just before eviction must not refresh the FIFO position.
      send(oldest, "duplicate");
      if (rows.length === events) break;
    }
    const trade = {
      ...markets[unique % markets.length],
      id: String(Math.floor(unique / markets.length)),
      time: epoch + rows.length * 50 - Math.floor(random() * 30_000),
      price: Math.round(100_000 * random() + 1) / 100,
      size: (1 + Math.floor(random() * 128)) / 128,
      side: random() < 0.5 ? "BUY" : "SELL",
    };
    send(trade, "new");
    if (probe && rows.length < events) {
      send(oldest, "new");
      evictions++;
    }
    if (unique % (capacity + 1) === 0) oldest = trade;
    unique++;
    if (unique % 25 === 0 && rows.length < events) {
      const duplicate = unique % 50 === 0;
      send(duplicate ? trade : { ...trade, price: trade.price + 1 }, duplicate ? "duplicate" : "conflict");
    }
  }
  return { rows, expected, evictions };
}

// Reduce in event-time order, independently of the store's streaming updates.
// Binary fractions make volume exact even when accumulation order changes.
function referenceBars(sorted, minutes) {
  const width = minutes * 60_000;
  const bars = [];
  for (const { time, price, size } of sorted) {
    const bucket = time - (time % width);
    const bar = bars.at(-1);
    if (bar?.time !== bucket) {
      bars.push({ time: bucket, open: price, high: price, low: price, close: price, volume: size });
    } else {
      bar.high = Math.max(price, bar.high);
      bar.low = Math.min(price, bar.low);
      bar.close = price;
      bar.volume += size;
    }
  }
  return bars.slice(-300);
}

function reference({ rows, expected, evictions }) {
  const groups = markets.map(() => ({
    trades: [],
    counts: { new: 0, duplicate: 0, conflict: 0, invalid: 0 },
  }));
  const counts = { new: 0, duplicate: 0, conflict: 0 };
  let outOfOrder = 0,
    candles = 0;
  rows.forEach((row, i) => {
    const group = groups[venues.indexOf(row.venue) * symbols.length + symbols.indexOf(row.asset)];
    const status = expected[i];
    group.counts[status]++;
    counts[status]++;
    if (status === "new") {
      if (row.time < group.trades.at(-1)?.time) outOfOrder++;
      group.trades.push(row);
    }
  });
  for (const group of groups) {
    group.tape = group.trades.slice(-tapeLimit).reverse();
    group.trades.sort((a, b) => a.time - b.time || (a.id < b.id ? -1 : a.id > b.id ? 1 : 0));
    group.bars = intervals.map((minutes) => referenceBars(group.trades, minutes));
    candles += group.bars.reduce((n, bars) => n + bars.length, 0);
    delete group.trades;
  }
  return {
    groups,
    summary: { counts, out_of_order_new: outOfOrder, post_eviction_replays: evictions, candles },
  };
}

function verify(store, groups) {
  markets.forEach(({ venue, asset }, i) => {
    const { counts, tape, bars } = groups[i];
    assert.deepEqual(store.stats(venue, asset), counts, `counts for ${venue} ${asset}`);
    assert.deepEqual(store.recent(venue, asset, Infinity), tape, `tape for ${venue} ${asset}`);
    intervals.forEach((minutes, j) => {
      assert.deepEqual(store.bars(venue, asset, minutes), bars[j], `OHLCV for ${venue} ${asset} ${minutes}m`);
    });
  });
}

function replay(rows, expected, groups, samples) {
  const store = new LiveStore();
  const statuses = new Array(rows.length);
  const start = performance.now();
  if (samples) {
    for (let i = 0; i < rows.length; i++) {
      if (i % sampleStride) statuses[i] = store.add(rows[i]);
      else {
        const before = performance.now();
        statuses[i] = store.add(rows[i]);
        samples.push((performance.now() - before) * 1000);
      }
    }
  } else {
    for (let i = 0; i < rows.length; i++) statuses[i] = store.add(rows[i]);
  }
  const seconds = (performance.now() - start) / 1000;
  for (let i = 0; i < rows.length; i++) {
    if (statuses[i] !== expected[i]) assert.fail(`event ${i}: ${statuses[i]} != ${expected[i]}`);
  }
  verify(store, groups);
  return seconds;
}

export function benchmark({ events = 250_000, runs = 3, seed = 42 } = {}) {
  if (!Number.isSafeInteger(events) || events < 100) throw new Error("events must be an integer >= 100");
  if (!Number.isSafeInteger(runs) || runs < 1) throw new Error("runs must be a positive integer");
  if (seed !== seed >>> 0) throw new Error("seed must be an unsigned 32-bit integer");
  const input = workload(events, seed);
  const { groups, summary } = reference(input);
  const run = (samples) => replay(input.rows, input.expected, groups, samples);
  const seconds = Array.from({ length: runs }, () => run());
  const rates = seconds.map((s) => events / s);
  const sorted = [...rates].sort((a, b) => a - b);
  const samples = [];
  const sampleSeconds = run(samples);
  samples.sort((a, b) => a - b);
  const percentile = (p) => samples[Math.ceil(p * samples.length) - 1];
  return {
    runtime: {
      node: process.version,
      platform: process.platform,
      arch: process.arch,
      cpu: cpus()[0]?.model ?? "unknown",
    },
    events,
    runs,
    seed,
    markets: markets.length,
    intervals_minutes: intervals,
    workload:
      "Round-robin markets, 50 ms between attempts, up to 30 s jitter. Every 25 fresh ticks alternate conflict and duplicate. Probe FIFO at 65,536.",
    verified_per_run: summary,
    scope:
      "One Node thread, fresh LiveStore per pass. Timed loop includes add and saving its status. All attempts count. No discarded warm-up.",
    exclusions:
      "Generation, validation, tape and bar reads, history merging, exchange adapters, networking, DOM and rendering.",
    seconds,
    events_per_second: rates,
    median_events_per_second: (sorted[Math.floor((runs - 1) / 2)] + sorted[Math.floor(runs / 2)]) / 2,
    latency: {
      method: "Separate pass, first and every 101st attempt, nearest rank including timer overhead.",
      seconds: sampleSeconds,
      samples: samples.length,
      microseconds: { p50: percentile(0.5), p95: percentile(0.95), p99: percentile(0.99) },
    },
  };
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  const { values } = parseArgs({
    options: { events: { type: "string" }, runs: { type: "string" }, seed: { type: "string" } },
  });
  const options = Object.fromEntries(Object.entries(values).map(([key, value]) => [key, Number(value)]));
  console.log(JSON.stringify(benchmark(options), null, 2));
}
