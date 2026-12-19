// Shared by the Vercel function and the direct browser fallback.
import { symbols, bitfinexSymbol, krakenPair } from "../catalog.mjs";
import { chartMinutes, intervalLabel } from "../chart-intervals.mjs";

const LIMIT = 240;

const feeds = {
  coinbase: {
    url(asset, minutes) {
      // The unbounded Coinbase response can be cached upstream for five minutes.
      const end = Math.floor(Date.now() / 15000) * 15000;
      const range = new URLSearchParams({
        granularity: minutes * 60,
        start: new Date(end - LIMIT * minutes * 60000).toISOString(),
        end: new Date(end).toISOString(),
      });
      return `https://api.exchange.coinbase.com/products/${asset}-USD/candles?${range}`;
    },
    rows: (body) => body,
    fields: ([time, low, high, open, close, volume]) => [time * 1000, open, high, low, close, volume],
  },
  kraken: {
    url: (asset, minutes) =>
      `https://api.kraken.com/0/public/OHLC?pair=${krakenPair(asset).query}&interval=${minutes}`,
    rows({ error, result }, asset) {
      const { key, query } = krakenPair(asset);
      return error.length ? null : (result[key] ?? result[query]);
    },
    fields: ([time, open, high, low, close, , volume]) => [time * 1000, open, high, low, close, volume],
  },
  bitstamp: {
    url: (asset, minutes) =>
      `https://www.bitstamp.net/api/v2/ohlc/${asset.toLowerCase()}usd/?step=${minutes * 60}&limit=${LIMIT}`,
    rows: (body) => body.data.ohlc,
    fields: ({ timestamp, open, high, low, close, volume }) => [
      timestamp * 1000,
      open,
      high,
      low,
      close,
      volume,
    ],
  },
  bitfinex: {
    url: (asset, minutes) =>
      `https://api-pub.bitfinex.com/v2/candles/trade:${intervalLabel(minutes)}:${bitfinexSymbol(asset)}/hist?limit=${LIMIT}`,
    rows: (body) => body,
    fields: ([time, open, close, high, low, volume]) => [time, open, high, low, close, volume],
  },
};

class HistoryError extends Error {
  constructor(status, message) {
    super(message);
    this.status = status;
  }
}

function numeric(value) {
  if (typeof value === "number") return value;
  if (typeof value === "string" && value.trim()) return Number(value);
  return NaN;
}

function normalize(feed, body, asset, minutes) {
  const rows = feed.rows(body, asset);
  if (!Array.isArray(rows) || !rows.length) throw new Error("Missing candles");
  const seen = new Set();
  const bars = rows.map((row) => {
    const [time, open, high, low, close, volume] = feed.fields(row).map(numeric);
    if (
      !Number.isSafeInteger(time) ||
      time <= 0 ||
      time % (minutes * 60000) ||
      seen.has(time) ||
      ![open, high, low, close, volume].every(Number.isFinite) ||
      volume < 0 ||
      low <= 0 ||
      low > Math.min(open, close) ||
      high < Math.max(open, close)
    ) {
      throw new Error("Invalid candle");
    }
    seen.add(time);
    return { time, open, high, low, close, volume };
  });
  return bars.sort((a, b) => a.time - b.time).slice(-LIMIT);
}

export async function fetchHistory(venue, asset, minutes, options = {}) {
  if (
    typeof venue !== "string" ||
    !Object.hasOwn(feeds, venue) ||
    !symbols.includes(asset) ||
    !chartMinutes.includes(minutes)
  ) {
    throw new HistoryError(
      400,
      `Expected one of ${symbols.join(", ")}, venue coinbase, kraken, bitstamp or bitfinex, and a candle interval of ${chartMinutes.slice(0, -1).join(", ")} or ${chartMinutes.at(-1)} minutes.`,
    );
  }
  const feed = feeds[venue];
  const timeout = AbortSignal.timeout(6000);
  const signal = options.signal ? AbortSignal.any([options.signal, timeout]) : timeout;
  try {
    const response = await fetch(feed.url(asset, minutes), {
      signal,
      redirect: "error",
      credentials: "omit",
      cache: "no-store",
    });
    if (!response.ok) {
      throw new HistoryError(
        response.status === 429 ? 503 : 502,
        `${venue} returned HTTP ${response.status}.`,
      );
    }
    const bars = normalize(feed, await response.json(), asset, minutes);
    return { asset, venue, minutes, bars, asOf: Date.now() };
  } catch (error) {
    if (options.signal?.aborted) throw options.signal.reason;
    if (timeout.aborted || error.name === "TimeoutError")
      throw new HistoryError(504, `${venue} history timed out.`);
    if (error instanceof HistoryError) throw error;
    throw new HistoryError(502, `Could not load valid ${venue} candles.`);
  }
}

export default async function history(req, res) {
  res.setHeader("Cache-Control", "no-store");
  if (req.method !== "GET") {
    res.setHeader("Allow", "GET");
    return res.status(405).json({ error: "Use GET for candle history." });
  }
  const { venue, asset, minutes } = req.query ?? {};
  try {
    const interval = chartMinutes.find((value) => String(value) === minutes);
    const data = await fetchHistory(venue, asset, interval);
    res.setHeader("Cache-Control", "public, max-age=0, s-maxage=15");
    return res.status(200).json(data);
  } catch (error) {
    if (error instanceof HistoryError) return res.status(error.status).json({ error: error.message });
    return res.status(500).json({ error: "History unavailable." });
  }
}
