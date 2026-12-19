"use strict";
// Opt in with: node tests/browser/coverage-live.cjs --live
// Public market subscriptions only. Quiet trades are not failed subscriptions.
const { setTimeout: wait } = require("node:timers/promises");
const { symbols, bitfinexSymbol } = require("../../web/catalog.mjs");
const { subscribeTrades } = require("../../web/feeds.mjs");
const { subscribeDepth } = require("../../web/depth.mjs");

const endpoints = new Map([
  ["wss://advanced-trade-ws.coinbase.com", "coinbase"],
  ["wss://ws.kraken.com/v2", "kraken"],
  ["wss://ws.bitstamp.net", "bitstamp"],
  ["wss://api-pub.bitfinex.com/ws/2", "bitfinex"],
]);
const venues = [...endpoints.values()];
const results = new Map(venues.map(venue => [venue, new Map(symbols.map(asset =>
  [asset, { tradeAck: false, bookAck: false, book: false, trades: 0 }]))]));

const awaitingAck = new Map();
function observe(venue, frame) {
  const rows = results.get(venue);
  if (frame.type === "error" || frame.event === "error" || frame.event === "bts:error" || frame.success === false)
    console.error(venue, "rejected", JSON.stringify(frame).slice(0, 300));
  for (const [asset, row] of rows) {
    if (venue === "coinbase" && frame.channel === "subscriptions") {
      for (const { subscriptions } of frame.events) {
        if (subscriptions.market_trades?.includes(asset + "-USD")) row.tradeAck = true;
        if (subscriptions.level2?.includes(asset + "-USD")) row.bookAck = true;
      }
    } else if (venue === "kraken" && frame.success && frame.result?.symbol === asset + "/USD") {
      if (frame.result.channel === "trade") row.tradeAck = true;
      if (frame.result.channel === "book") row.bookAck = true;
    } else if (venue === "bitstamp" && frame.event === "bts:subscription_succeeded") {
      if (frame.channel === "live_trades_" + asset.toLowerCase() + "usd") row.tradeAck = true;
      if (frame.channel === "order_book_" + asset.toLowerCase() + "usd") row.bookAck = true;
    } else if (venue === "bitfinex" && frame.event === "subscribed" && frame.symbol === bitfinexSymbol(asset)) {
      if (frame.channel === "trades") row.tradeAck = true;
      if (frame.channel === "book") row.bookAck = true;
    }
    if (row.bookAck && row.book) awaitingAck.get(row)?.();
  }
}

// Tap the actual browser adapters' subscription replies without counting
// handshakes, historical snapshots or heartbeats as live executions.
const NativeSocket = globalThis.WebSocket;
class Probe extends NativeSocket {
  constructor(url) {
    const venue = endpoints.get(url);
    if (!venue) throw new Error("Unexpected endpoint");
    super(url);
    this.addEventListener("message", ({ data }) => {
      if (typeof data === "string" && data.length < 8192 && data.startsWith("{")) {
        try {
          observe(venue, JSON.parse(data));
        } catch (error) {
          console.error(venue, "invalid subscription reply", error.message);
        }
      }
    });
    this.addEventListener("error", e => console.error(venue, e.error?.message ?? e.message));
  }
}

async function depth(venue, asset) {
  const row = results.get(venue).get(asset);
  let stop, timer;
  await new Promise(resolve => {
    // Coinbase can send its initial snapshot before the subscription reply.
    awaitingAck.set(row, resolve);
    timer = setTimeout(resolve, 7500);
    stop = subscribeDepth({
      venue, asset,
      onStatus(state) {
        if (state === "retrying" || state === "unavailable") resolve();
      },
      onBook({ bids, asks }) {
        row.book = bids.length > 0 && asks.length > 0 && bids[0][0] < asks[0][0];
        if (row.bookAck) resolve();
      },
    });
  });
  awaitingAck.delete(row);
  clearTimeout(timer);
  stop();
  if (!row.book || !row.bookAck) console.error(venue, asset, "depth", row);
}

async function main() {
  globalThis.WebSocket = Probe;
  const started = Date.now();
  const stop = subscribeTrades({
    onTrade({ venue, asset }) { results.get(venue).get(asset).trades++; },
    onSubscriptionError(venue, asset) { console.error(venue, asset, "trade subscription rejected"); },
  });
  try {
    await wait(3000);
    for (const [venue, rows] of results) {
      const pending = [...rows].filter(([, row]) => !row.tradeAck).map(([asset]) => asset);
      if (pending.length) console.error(venue, "trade acknowledgments pending:", pending);
    }
    // One depth subscription at a time per venue. Avoid reconnect bursts.
    await Promise.all(venues.map(async (venue, index) => {
      await wait(index * 300);
      for (const asset of symbols) {
        if (Date.now() - started > 45000) break;
        const before = Date.now();
        await depth(venue, asset);
        await wait(Math.max(0, 2000 - (Date.now() - before)));
      }
    }));
  } finally {
    stop();
    globalThis.WebSocket = NativeSocket;
  }
  const markets = Object.fromEntries([...results].map(([venue, rows]) => [venue, Object.fromEntries(rows)]));
  console.log(JSON.stringify({ startedAt: new Date(started), elapsedMs: Date.now() - started, markets }, null, 2));
  for (const rows of results.values())
    for (const row of rows.values())
      if (!row.tradeAck || !row.bookAck || !row.book) process.exitCode = 1;
}

if (require.main === module && process.argv.includes("--live")) main().catch(error => {
  console.error(error);
  process.exitCode = 1;
});
