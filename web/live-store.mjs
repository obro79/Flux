import { marketKey } from "./catalog.mjs";
import { chartMinutes } from "./chart-intervals.mjs";

const TAPE = 4096,
  IDENTITIES = 65536,
  BARS = 300;
const counts = () => ({ new: 0, duplicate: 0, conflict: 0, invalid: 0 });
const start = (time, minutes) => Math.floor(time / (60000 * minutes)) * 60000 * minutes;
const positive = (value) => Number.isFinite(value) && value > 0;
const timestamp = (time) => Number.isSafeInteger(time) && time >= 0 && time <= 8640000000000000;

function valid(t) {
  return (
    typeof t.id === "string" &&
    t.id.length > 0 &&
    t.id.length <= 256 &&
    !/[\s\0]/.test(t.id) &&
    timestamp(t.time) &&
    timestamp(t.received) &&
    positive(t.price) &&
    positive(t.size) &&
    (t.side === "BUY" || t.side === "SELL")
  );
}

function before(a, b) {
  return a.time < b.time || (a.time === b.time && a.id < b.id);
}

function update(bar, time, trade) {
  if (!bar) {
    return {
      time,
      open: trade.price,
      high: trade.price,
      low: trade.price,
      close: trade.price,
      volume: trade.size,
      first: trade,
      last: trade,
    };
  }
  if (before(trade, bar.first)) {
    bar.first = trade;
    bar.open = trade.price;
  }
  if (before(bar.last, trade)) {
    bar.last = trade;
    bar.close = trade.price;
  }
  bar.high = Math.max(bar.high, trade.price);
  bar.low = Math.min(bar.low, trade.price);
  bar.volume += trade.size;
  return bar;
}

function snapshot({ time, open, high, low, close, volume, partial }) {
  const row = { time, open, high, low, close, volume };
  if (partial) row.partial = true;
  return row;
}

// A history snapshot owns ticks through the last observed update of its newest bucket.
// Cache just the uncovered suffix. Only changing the cutoff can require a scan.
function extend(tail, trade) {
  if (trade.time > tail.asOf && start(trade.time, tail.minutes) === tail.time)
    tail.bar = update(tail.bar, tail.time, trade);
}

function record(market, trade, sequence, minuteStart) {
  for (const tail of market.tails.values()) extend(tail, trade);
  let minute;
  for (const [minutes, bars] of market.intervals) {
    const time = minutes === 1 ? minuteStart : start(trade.time, minutes);
    // Existing candles update in place. Only a new bucket needs a Map write
    // or retention check, regardless of how many prints share the interval.
    const existing = bars.get(time);
    const bar = update(existing, time, trade);
    if (minutes === 1) minute = bar;
    if (existing) continue;
    bars.set(time, bar);
    // Prune in batches by event time, never by arrival order.
    if (bars.size >= 2 * BARS) {
      const oldest = [...bars.keys()].sort((a, b) => a - b).slice(0, BARS);
      if (minutes === 1) market.prunedThrough = Math.max(market.prunedThrough, oldest.at(-1));
      if (minutes === 60) market.prunedHour = Math.max(market.prunedHour, oldest.at(-1));
      for (const key of oldest) bars.delete(key);
    }
  }
  const slot = market.length++ % TAPE;
  // The same entry belongs to both retention windows. Keep only the
  // latest evicted event time per window on its minute aggregate.
  const old = market.tape[slot];
  if (old) old.minute.tapeThrough = Math.max(old.minute.tapeThrough ?? -1, old.trade.time);
  const entry = { trade, sequence, minute, market };
  market.tape[slot] = entry;
  return entry;
}

export class LiveStore {
  #markets = new Map();
  #fifo = [];
  #sequence = 0;

  add(input) {
    const key = marketKey(input?.venue, input?.asset);
    if (!key) return "invalid";
    if (!this.#markets.has(key)) {
      this.#markets.set(key, {
        counts: counts(),
        idsByMinute: new Map(),
        tape: [],
        firstSequence: this.#sequence,
        prunedThrough: -1,
        prunedHour: -1,
        length: 0,
        tails: new Map(),
        intervals: new Map(chartMinutes.map((minutes) => [minutes, new Map()])),
      });
    }
    const market = this.#markets.get(key);
    if (!valid(input)) {
      market.counts.invalid++;
      return "invalid";
    }

    const { venue, asset, id, time, received, price, size, side } = input;
    const minuteStart = start(time, 1);
    // A venue can reuse an ID on another pair or in a later minute.
    // Group by those fields and keep the original ID as the final key.
    const prior = market.idsByMinute.get(minuteStart)?.get(id);
    if (prior) {
      const same = prior.time === time && prior.price === price && prior.size === size && prior.side === side;
      const status = same ? "duplicate" : "conflict";
      market.counts[status]++;
      return status;
    }
    // Match RecentTrades: a shared insertion-order FIFO, no refresh on repeats.
    const slot = this.#sequence % IDENTITIES;
    const old = this.#fifo[slot];
    if (old) {
      old.minute.fifoThrough = Math.max(old.minute.fifoThrough ?? -1, old.trade.time);
      const index = old.market.idsByMinute;
      const ids = index.get(old.minute.time);
      ids.delete(old.trade.id);
      if (!ids.size) index.delete(old.minute.time);
    }
    // The global eviction above may have removed this very bucket.
    let ids = market.idsByMinute.get(minuteStart);
    if (!ids) {
      ids = new Map();
      market.idsByMinute.set(minuteStart, ids);
    }
    const trade = Object.freeze({ venue, asset, id, time, received, price, size, side });
    ids.set(id, trade);
    this.#fifo[slot] = record(market, trade, this.#sequence++, minuteStart);
    market.counts.new++;
    return "new";
  }

  stats(venue, asset) {
    const market = this.#markets.get(marketKey(venue, asset));
    return market ? { ...market.counts } : counts();
  }

  recent(venue = null, asset = null, limit = 100) {
    // Merge the matching ring cursors by local receipt order, not exchange time.
    const cursors = [];
    for (const market of this.#markets.values()) {
      if (!market.length) continue;
      const trade = market.tape[0].trade;
      if ((venue === null || trade.venue === venue) && (asset === null || trade.asset === asset))
        cursors.push({ market, index: market.length - 1, left: market.tape.length });
    }
    const result = [];
    while (result.length < limit) {
      let newest, chosen;
      for (const cursor of cursors) {
        if (!cursor.left) continue;
        const item = cursor.market.tape[cursor.index % TAPE];
        if (!newest || item.sequence > newest.sequence) {
          newest = item;
          chosen = cursor;
        }
      }
      if (!chosen) break;
      result.push(newest.trade);
      chosen.index--;
      chosen.left--;
    }
    return result;
  }

  // A tick can outlive its short market tape in the shared deduplication FIFO,
  // or the other way around. Both retain suffixes of the same arrival order.
  // Read one, never their sum. For a busy market the longer one can be the FIFO.
  #replayRange(market, tail, live, pruned = false) {
    const needsEarlier = pruned || live.tapeThrough > tail.asOf;
    const fifoStart = this.#sequence - this.#fifo.length;
    const first = market.length - market.tape.length;
    const oldest = market.tape[first % TAPE];
    if (needsEarlier && oldest.sequence > fifoStart) {
      for (let i = fifoStart; i < this.#sequence; i++) {
        const entry = this.#fifo[i % IDENTITIES];
        if (entry.market === market) extend(tail, entry.trade);
      }
    } else {
      for (let i = first; i < market.length; i++) extend(tail, market.tape[i % TAPE].trade);
    }
    // For retained minutes, the two time bounds describe exactly which
    // side of the cutoff was lost. Older aggregates may lack those bounds.
    tail.partial = pruned
      ? market.length > TAPE && market.firstSequence < fifoStart
      : needsEarlier && live.fifoThrough > tail.asOf;
    // A later burst of out-of-order arrivals can evict even the known close.
    if (tail.partial && tail.bar?.last !== live.last) extend(tail, live.last);
  }

  #rebuildTail(market, minutes, asOf) {
    const time = start(asOf, minutes);
    const tail = { time, minutes, asOf };
    // A cutoff moving through a gap changes no trades in the cached suffix.
    const previous = market.tails.get(minutes);
    if (previous?.asOf === asOf) return previous;
    if (
      previous &&
      !previous.partial &&
      previous.time === time &&
      previous.asOf < asOf &&
      previous.bar?.first.time > asOf
    )
      return { ...tail, bar: previous.bar };

    const live = market.intervals.get(minutes).get(time);
    if (!live || live.last.time <= asOf) return tail;
    if (live.first.time > asOf) return { ...tail, bar: { ...live } };

    // Split a day into hours first. Only the hour containing the cutoff
    // needs finer detail, even when the early minutes have been evicted.
    const unit = minutes === 1440 ? 60 : 1;
    const split = start(asOf, unit);
    const pruned = unit === 60 ? market.prunedHour : market.prunedThrough;
    if (pruned >= split) {
      this.#replayRange(market, tail, live, true);
      return tail;
    }

    const buckets = market.intervals.get(unit);
    const overlap = buckets.get(split);
    if (overlap?.first.time > asOf) tail.bar = { ...overlap };
    else if (overlap?.last.time > asOf) {
      if (unit === 60) {
        const hour = this.#rebuildTail(market, 60, asOf);
        // Never append the rest of the day to a cached hourly suffix.
        tail.bar = hour.bar && { ...hour.bar };
        tail.partial = hour.partial;
      } else {
        const part = { time: split, asOf, minutes: 1 };
        this.#replayRange(market, part, overlap);
        tail.bar = part.bar;
        tail.partial = part.partial;
      }
    }
    for (let t = split + unit * 60000; t < time + minutes * 60000; t += unit * 60000) {
      const next = buckets.get(t);
      if (!next) continue;
      if (!tail.bar) tail.bar = { ...next };
      else {
        tail.bar.high = Math.max(tail.bar.high, next.high);
        tail.bar.low = Math.min(tail.bar.low, next.low);
        tail.bar.volume += next.volume;
        tail.bar.close = next.close;
        tail.bar.last = next.last;
      }
    }
    return tail;
  }

  bars(venue, asset, minutes, history = null) {
    const key = marketKey(venue, asset);
    if (!key || !chartMinutes.includes(minutes)) return [];
    const market = this.#markets.get(key);
    const merged = new Map(market?.intervals.get(minutes));
    if (history && timestamp(history.asOf) && Array.isArray(history.bars)) {
      // A repeated candle can be collected again without covering newer prints.
      const cutoff = history.coveredThrough ?? history.asOf;
      const current = start(cutoff, minutes);
      for (const row of history.bars) {
        if (row.time > current) continue;
        const bar = snapshot(row);
        if (market && row.time === current) {
          let tail = market.tails.get(minutes);
          if (tail?.asOf !== cutoff) {
            tail = this.#rebuildTail(market, minutes, cutoff);
            market.tails.set(minutes, tail);
          }
          if (tail.partial) bar.partial = true;
          const extra = tail.bar;
          if (extra) {
            bar.high = Math.max(bar.high, extra.high);
            bar.low = Math.min(bar.low, extra.low);
            bar.close = extra.close;
            bar.volume += extra.volume;
          }
        }
        merged.set(row.time, bar);
      }
    }
    return [...merged.values()]
      .sort((a, b) => a.time - b.time)
      .slice(-BARS)
      .map(snapshot);
  }
}
