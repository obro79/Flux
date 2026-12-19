// Fixed public USD spot markets. This module also runs in browsers where upstream CORS permits.
import { symbols, bitfinexSymbol, krakenPair } from "../catalog.mjs";

async function load(url, signal) {
  try {
    const response = await fetch(url, { signal, redirect: "error", credentials: "omit" });
    return response.ok ? await response.json() : null;
  } catch {
    // A venue may time out, reject requests or return an HTML outage page.
    return null;
  }
}

function number(value) {
  if (typeof value !== "number" && !(typeof value === "string" && value.trim())) return null;
  return Number.isFinite(Number(value)) ? Number(value) : null;
}

function positive(value) {
  const n = number(value);
  return n > 0 ? n : null;
}

function quote(venue, asset, price, { open, high, low, volume, bid, ask }) {
  price = positive(price);
  if (!price) return null;
  volume = number(volume);
  return {
    venue,
    asset,
    price,
    open: positive(open),
    high: positive(high),
    low: positive(low),
    volume: volume !== null && volume >= 0 ? volume : null,
    bid: positive(bid),
    ask: positive(ask),
  };
}

async function coinbaseTicks(signal) {
  // Coinbase's bulk statistics omit bid/ask. Limit ticker requests to three in
  // flight, pacing each worker even when responses are immediate.
  const pending = symbols.values();
  const ticks = new Map();
  async function worker() {
    let nextAt = 0;
    for (const asset of pending) {
      const wait = nextAt - Date.now();
      if (wait > 0 && !signal.aborted) await new Promise((resolve) => setTimeout(resolve, wait));
      if (signal.aborted) break;
      nextAt = Date.now() + 450;
      const tick = await load(`https://api.exchange.coinbase.com/products/${asset}-USD/ticker`, signal);
      ticks.set(asset, tick);
    }
  }
  await Promise.all([worker(), worker(), worker()]);
  return ticks;
}

function coinbase(asset, data, ticks) {
  const stats = data?.[asset + "-USD"]?.stats_24hour;
  const tick = ticks.get(asset);
  return quote("coinbase", asset, positive(tick?.price) ?? stats?.last, {
    open: stats?.open,
    high: stats?.high,
    low: stats?.low,
    volume: stats?.volume ?? tick?.volume,
    bid: tick?.bid,
    ask: tick?.ask,
  });
}

function kraken(asset, data) {
  if (data?.error?.length) return null;
  const { key, query } = krakenPair(asset);
  const row = data?.result?.[key] ?? data?.result?.[query];
  if (!Array.isArray(row?.c)) return null;
  // "o" is today's UTC open. Index 1 in volume/high/low is the trailing 24h.
  const at = (field, index) => (Array.isArray(row[field]) ? row[field][index] : null);
  return quote("kraken", asset, row.c[0], {
    high: at("h", 1),
    low: at("l", 1),
    volume: at("v", 1),
    bid: at("b", 0),
    ask: at("a", 0),
  });
}

function bitstamp(asset, data) {
  const row =
    Array.isArray(data) &&
    data.find(
      (r) => (r?.market ?? r?.pair) === asset + "/USD" && (!r.market_type || r.market_type === "SPOT"),
    );
  return row ? quote("bitstamp", asset, row.last, { ...row, open: row.open_24 }) : null;
}

function bitfinex(asset, data) {
  const row = Array.isArray(data) && data.find((r) => Array.isArray(r) && r[0] === bitfinexSymbol(asset));
  if (!row) return null;
  const price = positive(row[7]);
  const change = number(row[5]); // DAILY_CHANGE is an absolute price difference.
  return quote("bitfinex", asset, price, {
    open: change === null ? null : price - change,
    high: row[9],
    low: row[10],
    volume: row[8],
    bid: row[1],
    ask: row[3],
  });
}

export async function fetchQuotes() {
  // Every venue shares one deadline, including response body reads.
  const signal = AbortSignal.timeout(4500);
  const pairs = symbols.map((asset) => krakenPair(asset).query).join(",");
  const [cb, ticks, kr, bs, bf] = await Promise.all([
    load("https://api.exchange.coinbase.com/products/stats", signal),
    coinbaseTicks(signal),
    load("https://api.kraken.com/0/public/Ticker?pair=" + pairs, signal),
    load("https://www.bitstamp.net/api/v2/ticker/", signal),
    load("https://api-pub.bitfinex.com/v2/tickers?symbols=" + symbols.map(bitfinexSymbol).join(","), signal),
  ]);
  const quotes = [
    ...symbols.map((asset) => coinbase(asset, cb, ticks)),
    ...symbols.map((asset) => kraken(asset, kr)),
    ...symbols.map((asset) => bitstamp(asset, bs)),
    ...symbols.map((asset) => bitfinex(asset, bf)),
  ].filter(Boolean);
  // Collection time. Venues don't publish a common trade timestamp.
  return { asOf: Date.now(), quotes };
}

export default async function handler(req, res) {
  if (req.method !== "GET") {
    res.setHeader("Allow", "GET");
    return res.status(405).json({ error: "GET required" });
  }
  const result = await fetchQuotes();
  const available = result.quotes.length > 0;
  res.setHeader("Cache-Control", available ? "public, max-age=0, s-maxage=20" : "no-store");
  return res.status(available ? 200 : 503).json(result);
}
