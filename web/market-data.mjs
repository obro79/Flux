import { marketKey } from "./catalog.mjs";

const QUOTE_TTL = 90_000;
const LIVE_TTL = 30_000;
const HISTORY_TTL = 300_000;
const HISTORY_LIMIT = 240;
const QUARTER_HOUR = 900_000;
const DAY = 86_400_000;
const noChange = Object.freeze({ delta: null, basis: null, basisTime: null });
const positive = (value) => Number.isFinite(value) && value > 0;

function dailyChange(price, open, basis, basisTime) {
  const delta = (price / open - 1) * 100;
  return Number.isFinite(delta) ? { delta, basis, basisTime } : noChange;
}

function recent(timestamp, now, ttl = QUOTE_TTL) {
  return (
    Number.isSafeInteger(timestamp) && timestamp > 0 && timestamp >= now - ttl && timestamp <= now + QUOTE_TTL
  );
}

// Last price is required. Omitted statistics are legitimate for some venues.
function validQuote(quote) {
  return (
    positive(quote?.price) &&
    [quote.open, quote.high, quote.low, quote.bid, quote.ask].every(
      (value) => value == null || positive(value),
    ) &&
    (quote.volume == null || (Number.isFinite(quote.volume) && quote.volume >= 0))
  );
}

// Validate the complete response before touching the cached chart. Gaps are
// legitimate on quiet markets. Overlapping, unsorted or impossible rows are not.
function readHistory(data, venue, asset, minutes, previous) {
  const { bars, asOf } = data;
  if (
    data.asset !== asset ||
    data.venue !== venue ||
    data.minutes !== minutes ||
    !recent(asOf, Date.now(), HISTORY_TTL) ||
    (previous && asOf < previous.asOf) ||
    !Array.isArray(bars) ||
    !bars.length ||
    bars.length > HISTORY_LIMIT
  )
    throw Error("Missing or stale candles");

  const step = minutes * 60_000;
  let priorTime = 0;
  const candles = bars.map(({ time, open, high, low, close, volume }) => {
    if (
      !Number.isSafeInteger(time) ||
      time <= priorTime ||
      time > asOf ||
      time % step !== 0 ||
      !positive(low) ||
      !positive(open) ||
      !positive(high) ||
      !positive(close) ||
      low > Math.min(open, close) ||
      high < Math.max(open, close) ||
      !Number.isFinite(volume) ||
      volume < 0
    )
      throw Error("Invalid history candle");
    priorTime = time;
    return { time, open, high, low, close, volume };
  });

  const latest = candles.at(-1);
  const last = previous?.bars.at(-1);
  if (last && latest.time < last.time) throw Error("History moved backwards");

  // A cached exchange response can arrive with a new collection timestamp.
  // Keep the original split until the candle changes or the next one arrives.
  const repeated =
    last &&
    latest.time === last.time &&
    latest.open === last.open &&
    latest.high === last.high &&
    latest.low === last.low &&
    latest.close === last.close &&
    latest.volume === last.volume;
  const coveredThrough = repeated ? previous.coveredThrough : asOf;
  return { venue, asset, minutes, bars: candles, asOf, coveredThrough };
}

// History and 24h statistics are independent of the browser's retained trade tape.
async function getJSON(path, fallback, signal) {
  const timeout = AbortSignal.timeout(6500);
  try {
    const response = await fetch(path, { signal: signal ? AbortSignal.any([signal, timeout]) : timeout });
    if (response.ok) return await response.json();
  } catch {
    // Some networks permit the public exchange endpoints but block the proxy.
  }
  signal?.throwIfAborted();
  return fallback();
}

export class MarketData {
  #history = new Map();
  #requests = new Map();
  #errors = new Set();
  #tickers = new Map();
  #rolling = new Map();
  #quoteTime = 0;
  #selected;
  #comparison = new Set();
  #sparklines = [];
  #workers = 0;

  constructor(onUpdate) {
    this.onUpdate = onUpdate;
  }

  #request(key, load, onSuccess) {
    if (this.#requests.has(key)) return this.#requests.get(key).promise;
    const controller = new AbortController();
    const { signal } = controller;
    const promise = load(signal)
      .then((data) => {
        if (signal.aborted) return;
        onSuccess(data);
        this.#errors.delete(key);
      })
      .catch(() => {
        if (!signal.aborted) this.#errors.add(key);
      })
      .finally(() => {
        if (signal.aborted) return;
        this.#requests.delete(key);
        // An in-flight sparkline can join either chart.
        this.onUpdate({ chartChanged: key === this.#selected || this.#comparison.has(key) });
      });
    this.#requests.set(key, { controller, promise });
    return promise;
  }

  refreshQuotes() {
    return this.#request(
      "quotes",
      () => getJSON("/api/quotes", async () => (await import("./quotes.mjs")).fetchQuotes()),
      ({ quotes, asOf }) => {
        if (
          !Array.isArray(quotes) ||
          !Number.isSafeInteger(asOf) ||
          asOf <= 0 ||
          asOf > Date.now() + QUOTE_TTL ||
          asOf < this.#quoteTime
        )
          throw Error("Missing or stale market snapshots");
        // The proxy can return a subset of the 48 markets. Only a valid row
        // for the same pair can replace a price or extend its expiry.
        let accepted = false;
        for (const quote of quotes) {
          const key = marketKey(quote?.venue, quote?.asset);
          if (!key || !validQuote(quote)) continue;
          this.#tickers.set(key, { quote, asOf });
          accepted = true;
        }
        if (!accepted) throw Error("No usable quotes");
        this.#quoteTime = asOf;
      },
    );
  }

  quote(venue, asset, now = Date.now()) {
    const entry = this.#tickers.get(marketKey(venue, asset));
    return entry && recent(entry.asOf, now) ? entry.quote : null;
  }

  quoteAsOf(venue, asset) {
    return this.#tickers.get(marketKey(venue, asset))?.asOf ?? 0;
  }

  get quoteTime() {
    return this.#quoteTime;
  }

  // Kraken REST reports a UTC day open. The ticker supplies the rolling
  // reference through its signed price change, independent of trade delivery.
  recordTicker({ venue, asset, last, change, time, received }) {
    const key = marketKey(venue, asset);
    const now = Date.now();
    if (venue !== "kraken" || !key || !positive(last) || !Number.isFinite(change)) return false;
    const open = last - change;
    if (!positive(open) || !recent(time, now) || !recent(received, now)) return false;
    const prior = this.#rolling.get(key);
    if (prior && time <= prior.time) return false;
    this.#rolling.set(key, { open, time, received });
    return true;
  }

  #change(venue, asset, price, quote, asOf, now) {
    if (!positive(price)) return noChange;
    const ticker = this.#rolling.get(marketKey(venue, asset));
    if (ticker && recent(ticker.time, now) && recent(ticker.received, now))
      return dailyChange(price, ticker.open, "ticker", ticker.time);
    if (positive(quote?.open)) return dailyChange(price, quote.open, "quote", asOf);

    // Approximate only from the candle containing the boundary. A sparse
    // series may skip it entirely. Never substitute the next available bar.
    const snapshot = this.history(venue, asset, 15).snapshot;
    if (!snapshot || !recent(snapshot.asOf, now, HISTORY_TTL)) return noChange;
    const bucket = Math.floor((now - DAY) / QUARTER_HOUR) * QUARTER_HOUR;
    const bar = snapshot.bars.find((bar) => bar.time === bucket);
    return positive(bar?.open) ? dailyChange(price, bar.open, "candle", bucket) : noChange;
  }

  // A socket reopening does not make its last pre-disconnect print live.
  // Compare a retained trade against the timestamp of its own market only.
  observe(venue, asset, trade, currentSession, now = Date.now()) {
    const quote = this.quote(venue, asset, now);
    const asOf = this.quoteAsOf(venue, asset);
    const elapsed = trade ? Math.max(0, now - trade.time, now - trade.received) : Infinity;
    const fresh = currentSession && elapsed < LIVE_TTL;
    const useTrade = fresh || (elapsed < QUOTE_TTL && trade.time > asOf);
    const price = useTrade ? trade.price : quote?.price;
    const cached =
      !fresh && (useTrade || (!!quote && (asOf < this.#quoteTime || this.#errors.has("quotes"))));
    const age = trade ? Math.max(0, now - trade.time) / 1000 : Infinity;
    return {
      quote,
      price,
      age,
      trade,
      fresh,
      cached,
      ...this.#change(venue, asset, price, quote, asOf, now),
    };
  }

  get refreshingHistory() {
    return this.#requests.has(this.#selected);
  }

  historyPending(venue, asset, minutes) {
    return this.#requests.has([venue, asset, minutes].join("-"));
  }

  history(venue, asset, minutes) {
    const key = [venue, asset, minutes].join("-");
    return { snapshot: this.#history.get(key), failed: this.#errors.has(key) };
  }

  refresh(venue, asset, minutes, maxAge = 30000) {
    const key = [venue, asset, minutes].join("-");
    if (this.#selected !== key) {
      const previous = this.#selected;
      this.#selected = key;
      this.#releaseHistory(previous);
    }
    return this.#refreshHistory(venue, asset, minutes, maxAge);
  }

  // The primary, comparison and watchlist share one request per series.
  #releaseHistory(key) {
    const request = this.#requests.get(key);
    if (!request || request.sparkline || key === this.#selected || this.#comparison.has(key)) return;
    request.controller.abort();
    this.#requests.delete(key);
  }

  compare(venues, asset, minutes, maxAge = 30000) {
    const unique = [...new Set(venues)];
    const previous = this.#comparison;
    this.#comparison = new Set(unique.map((venue) => [venue, asset, minutes].join("-")));
    for (const key of previous) this.#releaseHistory(key);
    return Promise.all(unique.map((venue) => this.#refreshHistory(venue, asset, minutes, maxAge)));
  }

  // Keep the chart independent of slow background requests. Workers finish their
  // active requests, then take the next item from the most recent page only.
  refreshSparklines(venue, assets) {
    this.#sparklines = [...new Set(assets)].map((asset) => ({ venue, asset }));
    if (globalThis.document?.hidden) return;
    while (this.#workers < 2 && this.#sparklines.length) this.#loadSparklines();
  }

  async #loadSparklines() {
    this.#workers++;
    try {
      while (this.#sparklines.length && !globalThis.document?.hidden) {
        const { venue, asset } = this.#sparklines.shift();
        await this.#refreshHistory(venue, asset, 15, 180000, { sparkline: true });
      }
    } finally {
      this.#workers--;
    }
  }

  #refreshHistory(venue, asset, minutes, maxAge, { sparkline = false } = {}) {
    const key = [venue, asset, minutes].join("-");
    const last = this.#history.get(key);
    // A cached sparkline need not occupy a worker waiting for a forced chart refresh.
    if (last && Date.now() - last.asOf < maxAge)
      return sparkline ? undefined : this.#requests.get(key)?.promise;
    const query = new URLSearchParams({ venue, asset, minutes });
    const pending = this.#request(
      key,
      (signal) =>
        getJSON(
          "/api/history?" + query,
          async () => (await import("./history.mjs")).fetchHistory(venue, asset, minutes, { signal }),
          signal,
        ),
      (data) => {
        this.#history.set(key, readHistory(data, venue, asset, minutes, last));
      },
    );
    if (sparkline) this.#requests.get(key).sparkline = true;
    return pending;
  }
}
