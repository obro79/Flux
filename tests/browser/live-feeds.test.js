"use strict";
const test = require("node:test");
const assert = require("node:assert/strict");

const symbols = ["BTC", "ETH", "SOL", "XRP", "DOGE", "ADA", "LINK", "AVAX", "LTC", "SUI", "XLM", "DOT"];
const pairs = [
  "tBTCUSD",
  "tETHUSD",
  "tSOLUSD",
  "tXRPUSD",
  "tDOGE:USD",
  "tADAUSD",
  "tLINK:USD",
  "tAVAX:USD",
  "tLTCUSD",
  "tSUIUSD",
  "tXLMUSD",
  "tDOTUSD",
];
const time = "2026-01-01T00:00:00.123456Z";
const ms = Date.parse(time);
const btc = { product_id: "BTC-USD", trade_id: "42", price: "10", size: "2", side: "SELL", time };
const coinbase = (...trades) => ({ channel: "market_trades", events: [{ type: "update", trades }] });

async function setup(t, onTrade, onTicker) {
  const { subscribeTrades, WSS_ORIGINS } = await import("../../web/feeds.mjs");
  const trades = [],
    states = [],
    rejected = [],
    sockets = [];
  const timers = new Map();
  const events = new EventTarget();
  class FakeSocket {
    sent = [];
    closed = false;
    constructor(url) {
      this.url = url;
      sockets.push(this);
    }
    open() {
      this.onopen();
    }
    send(request) {
      this.sent.push(JSON.parse(request));
    }
    receive(frame) {
      this.onmessage({ data: JSON.stringify(frame) });
    }
    close() {
      this.closed = true;
    }
  }
  const overrides = {
    WebSocket: FakeSocket,
    addEventListener: events.addEventListener.bind(events),
    removeEventListener: events.removeEventListener.bind(events),
    setTimeout(callback, delay) {
      const handle = Symbol();
      timers.set(handle, { callback, delay });
      return handle;
    },
    clearTimeout(handle) {
      timers.delete(handle);
    },
  };
  for (const [key, value] of Object.entries(overrides)) {
    const previous = Object.getOwnPropertyDescriptor(globalThis, key);
    Object.defineProperty(globalThis, key, { configurable: true, value });
    t.after(() => {
      if (previous) Object.defineProperty(globalThis, key, previous);
      else delete globalThis[key];
    });
  }
  const stop = subscribeTrades({
    onTicker,
    onTrade: onTrade || ((row) => trades.push(row)),
    onSubscriptionError: (venue, asset) => rejected.push([venue, asset]),
    onStatus: (venue, state) => states.push([venue, state]),
  });
  t.after(stop);
  assert.deepEqual(
    sockets.map((s) => new URL(s.url).origin),
    WSS_ORIGINS,
  );
  for (const socket of sockets) socket.open();
  function fireNext() {
    const [key, timer] = [...timers].sort((a, b) => a[1].delay - b[1].delay)[0];
    timers.delete(key);
    timer.callback();
    return timer.delay;
  }
  return { trades, states, rejected, sockets, timers, events, stop, fireNext };
}

test("four spot subscriptions normalize USD executions with taker direction", async (t) => {
  const { sockets, trades, states } = await setup(t);
  const [cb, kr, bs, bf] = sockets;
  const open = () => states.filter(([, status]) => status === "open").map(([venue]) => venue);
  assert.deepEqual(open(), [], "a socket that has not answered is not a working feed");
  assert.deepEqual(
    cb.sent.map((x) => x.channel),
    ["market_trades", "heartbeats"],
  );
  assert.deepEqual(
    cb.sent[0].product_ids,
    symbols.map((asset) => asset + "-USD"),
  );
  assert.equal(kr.sent.length, 1);
  assert.deepEqual(kr.sent[0].params, {
    channel: "trade",
    snapshot: false,
    symbol: symbols.map((asset) => asset + "/USD"),
  });
  assert.deepEqual(
    bs.sent.map((x) => x.data.channel),
    symbols.map((asset) => "live_trades_" + asset.toLowerCase() + "usd"),
  );
  assert.deepEqual(
    bf.sent.map((x) => x.symbol),
    pairs,
  );
  const before = Date.now();
  cb.receive(coinbase(btc));
  kr.receive({
    channel: "trade",
    type: "update",
    data: [{ symbol: "ETH/USD", timestamp: time, price: 10, qty: 2, side: "sell", trade_id: 43 }],
  });
  bs.receive({
    event: "trade",
    channel: "live_trades_solusd",
    data: { price: 10, type: 0, id: 44, amount: 2, microtimestamp: String(ms * 1000 + 456) },
  });
  bf.receive({ event: "subscribed", channel: "trades", symbol: "tSOLUSD", chanId: 5 });
  bf.receive([5, "te", [45, ms, -2, 10]]);
  bf.receive([5, "tu", [45, ms, -2, 10]]);
  assert.deepEqual(
    trades.map((t) => [t.venue, t.asset, t.id, t.side]),
    [
      ["coinbase", "BTC", "42", "BUY"],
      ["kraken", "ETH", "43", "SELL"],
      ["bitstamp", "SOL", "44", "BUY"],
      ["bitfinex", "SOL", "45", "SELL"],
    ],
  );
  assert.deepEqual(open(), ["coinbase", "kraken", "bitstamp", "bitfinex"]);
  for (const row of trades) {
    assert.equal(row.price, 10);
    assert.equal(row.size, 2);
    assert.equal(row.time, ms);
    assert.ok(row.received >= before && row.received <= Date.now());
  }
});

test("malformed and historical frames never create trades or hide valid siblings", async (t) => {
  const {
    sockets: [cb, kr, bs, bf],
    trades,
  } = await setup(t);
  for (const s of [cb, kr, bs, bf]) {
    s.onmessage({ data: "{" });
    for (const frame of [null, 42, {}, [], [1, "hb"]]) s.receive(frame);
  }
  cb.receive({ channel: "market_trades", events: [{ type: "snapshot", trades: [btc] }] });
  cb.receive(
    coinbase(
      null,
      ...[
        { price: "NaN" },
        { size: false },
        { price: 0 },
        { side: "hold" },
        { time: "bad" },
        { product_id: "BTC-USDT" },
        { trade_id: null },
      ].map((p) => ({ ...btc, ...p })),
      btc,
    ),
  );
  kr.receive({
    channel: "trade",
    type: "snapshot",
    data: [{ symbol: "BTC/USD", timestamp: time, qty: 1, price: 9, side: "sell", trade_id: 22 }],
  });
  bs.receive({
    event: "trade",
    channel: "live_trades_btcusd",
    data: { type: 1, microtimestamp: { toString: null } },
  });
  bf.receive([3, [[8, ms, 2, 10]]]);
  bf.receive([3, "te", [8, ms, 2, 10]]);
  assert.equal(trades.length, 1);
});

test("watchdog, reconnect and offline handling have one timer per venue and no stale callbacks", async (t) => {
  const { sockets, states, timers, stop, fireNext, events, trades } = await setup(t);
  const [cb, , , bf] = sockets;
  const stale = cb.onmessage;
  bf.receive({ event: "subscribed", channel: "trades", symbol: "tBTCUSD", chanId: 9 });
  bf.receive({ event: "info", code: 20051 });
  assert.equal(bf.closed, true);
  assert.deepEqual(states.at(-1), ["bitfinex", "retrying"]);
  const delay = fireNext();
  assert.ok(delay >= 1000 && delay <= 2000);
  const next = sockets.at(-1);
  next.open();
  next.receive([9, "te", [8, ms, 2, 10]]);
  assert.equal(trades.length, 0);
  assert.equal(timers.size, 4);
  assert.equal(fireNext(), 45000);
  assert.ok(cb.closed);
  stale({ data: JSON.stringify(coinbase(btc)) });
  assert.equal(trades.length, 0);
  events.dispatchEvent(new Event("offline"));
  assert.equal(timers.size, 0);
  assert.ok(sockets.every((s) => s.closed));
  events.dispatchEvent(new Event("online"));
  assert.equal(timers.size, 4);
  const pending = [...timers.values()];
  stop();
  stop();
  const count = sockets.length;
  events.dispatchEvent(new Event("online"));
  for (const timer of pending) timer.callback();
  assert.equal(timers.size, 0);
  assert.equal(sockets.length, count);
});

test("stopping during a trade batch discards remaining rows", async (t) => {
  let count = 0;
  const { stop, sockets, timers } = await setup(t, () => {
    count++;
    stop();
  });
  sockets[0].receive(coinbase(btc, { ...btc, trade_id: "43" }));
  assert.equal(count, 1);
  assert.equal(timers.size, 0);
});

test("heartbeats refresh idle checks and rejected subscriptions back off without double retries", async (t) => {
  t.mock.method(Math, "random", () => 0);
  const { sockets, timers, trades, fireNext, stop } = await setup(t);
  const cb = sockets[0];
  const firstWatch = [...timers.keys()][0];
  cb.receive({ channel: "heartbeats", events: [] });
  assert.ok(!timers.has(firstWatch));
  assert.equal(trades.length, 0);
  for (const delay of [1000, 2000, 4000, 8000, 16000, 30000, 30000]) {
    const current = sockets.filter((s) => s.url === cb.url).at(-1);
    const close = current.onclose;
    current.receive({ type: "error" });
    close();
    assert.equal(timers.size, 4);
    assert.equal(fireNext(), delay);
    assert.equal(sockets.filter((s) => s.url === cb.url && !s.closed).length, 1);
    sockets.at(-1).open();
  }
  sockets.at(-1).onerror();
  const queued = [...timers.values()];
  stop();
  const count = sockets.length;
  for (const timer of queued) timer.callback();
  assert.equal(sockets.length, count);
  assert.equal(timers.size, 0);
});

test("all 48 spot markets normalize to the catalog without losing sub-cent prices", async (t) => {
  const {
    sockets: [cb, kr, bs, bf],
    trades,
  } = await setup(t);
  const price = 0.123456;
  for (const [i, asset] of symbols.entries()) {
    cb.receive(coinbase({ ...btc, price, product_id: asset + "-USD" }));
    kr.receive({
      channel: "trade",
      type: "update",
      data: [{ symbol: asset + "/USD", timestamp: time, price, qty: 2, side: "buy", trade_id: 43 }],
    });
    bs.receive({
      event: "trade",
      channel: "live_trades_" + asset.toLowerCase() + "usd",
      data: { price, type: 0, id: 44, amount: 2, microtimestamp: String(ms * 1000) },
    });
    bf.receive({ event: "subscribed", channel: "trades", symbol: pairs[i], chanId: i + 1 });
    bf.receive([i + 1, "te", [45, ms, 2, price]]);
    assert.equal(trades.length, (i + 1) * 4);
    assert.ok(trades.slice(-4).every((trade) => trade.asset === asset && trade.price === price));
  }
});

test("a rejected market is reported once and leaves sibling subscriptions running", async (t) => {
  const { sockets, rejected, trades, timers } = await setup(t);
  const failures = [
    { type: "error", product_id: "XRP-USD" },
    { success: false, error: "Currency pair not supported DOGE/USD" },
    { event: "bts:error", channel: "live_trades_adausd" },
    { event: "error", symbol: "tLINK:USD" },
  ];
  for (const [i, socket] of sockets.entries()) {
    socket.receive(failures[i]);
    socket.receive(failures[i]);
    assert.equal(socket.closed, false);
  }
  assert.deepEqual(rejected, [
    ["coinbase", "XRP"],
    ["kraken", "DOGE"],
    ["bitstamp", "ADA"],
    ["bitfinex", "LINK"],
  ]);
  sockets[0].receive(coinbase(btc));
  assert.equal(trades.length, 1);
  assert.equal(timers.size, 4);
});

test("Bitfinex drops superseded and unsubscribed channels without losing healthy pairs", async (t) => {
  const { sockets, rejected, trades } = await setup(t);
  const socket = sockets[3];
  for (const [chanId, symbol] of [
    [1, "tDOGE:USD"],
    [2, "tDOGE:USD"],
    [3, "tXRPUSD"],
  ])
    socket.receive({ event: "subscribed", channel: "trades", symbol, chanId });
  socket.receive({ event: "unsubscribed", chanId: 2 });
  for (const id of [1, 2, 3]) socket.receive([id, "te", [45, ms, 1, 1]]);
  assert.deepEqual(rejected, [["bitfinex", "DOGE"]]);
  assert.deepEqual(
    trades.map((row) => row.asset),
    ["XRP"],
  );
});

test("Bitfinex reports another rejection after a valid trade on a rejoined channel", async (t) => {
  const { sockets, rejected, trades } = await setup(t);
  const socket = sockets[3];
  const subscription = { event: "subscribed", channel: "trades", symbol: "tDOGE:USD" };
  socket.receive({ ...subscription, chanId: 1 });
  socket.receive({ event: "unsubscribed", chanId: 1 });
  socket.receive({ ...subscription, chanId: 2 });
  socket.receive([2, "te", [45, ms, 1, 0.12]]);
  socket.receive({ event: "unsubscribed", chanId: 2 });
  assert.deepEqual(
    trades.map((trade) => trade.asset),
    ["DOGE"],
  );
  assert.deepEqual(rejected, [
    ["bitfinex", "DOGE"],
    ["bitfinex", "DOGE"],
  ]);
  assert.equal(socket.closed, false);
});

const ticker = { symbol: "DOGE/USD", last: 0.125, change: -0.015, timestamp: time };
const tickerFrame = (type, ...data) => ({ channel: "ticker", type, data });

test("optional Kraken tickers share the trade socket and preserve signed changes without trades", async (t) => {
  const ticks = [];
  const { sockets, trades } = await setup(t, undefined, (tick) => ticks.push(tick));
  const kr = sockets[1];
  assert.deepEqual(
    sockets.map((socket) => socket.sent.length),
    [2, 2, 12, 12],
  );
  assert.equal(kr.sent[0].params.channel, "trade");
  assert.deepEqual(kr.sent[1], {
    method: "subscribe",
    req_id: 2401,
    params: {
      channel: "ticker",
      event_trigger: "trades",
      snapshot: true,
      symbol: symbols.map((a) => a + "/USD"),
    },
  });
  const received = ms + 400;
  t.mock.method(Date, "now", () => received);
  kr.receive(tickerFrame("snapshot", ticker));
  kr.receive(tickerFrame("update", { ...ticker, change: 0 }, { ...ticker, symbol: "BTC/USD", change: 0.01 }));
  const base = { venue: "kraken", asset: "DOGE", last: ticker.last, time: ms, received };
  assert.deepEqual(ticks, [
    { ...base, change: -0.015 },
    { ...base, change: 0 },
    { ...base, asset: "BTC", change: 0.01 },
  ]);
  assert.deepEqual(trades, []);
});

test("invalid Kraken tickers do not hide valid rows or leak across venues", async (t) => {
  const ticks = [];
  const { sockets, trades } = await setup(t, undefined, (tick) => ticks.push(tick));
  const bad = [
    { symbol: "DOGE/USDT" },
    { symbol: "UNKNOWN/USD" },
    { last: 0 },
    { last: -1 },
    { last: "0.125" },
    { last: null },
    { change: "0" },
    { change: null },
    { change: false },
    { change: ticker.last },
    { change: 1 },
    { timestamp: "bad" },
    { timestamp: "2026-02-30T01:00:00Z" },
    { timestamp: "2026-01-01T01:00:00" },
  ];
  sockets[0].receive(tickerFrame("snapshot", ticker));
  sockets[1].receive(tickerFrame("update", null, ...bad.map((patch) => ({ ...ticker, ...patch })), ticker));
  assert.deepEqual(
    ticks.map((tick) => [tick.asset, tick.time, tick.change]),
    [["DOGE", ms, ticker.change]],
  );
  assert.deepEqual(trades, []);
});

test("Kraken ticker failures and reconnects stay isolated from trade rejections", async (t) => {
  const ticks = [];
  const { sockets, trades, rejected, fireNext } = await setup(t, undefined, (tick) => ticks.push(tick));
  const kr = sockets[1];
  const tradeError = { success: false, error: "Currency pair not supported DOGE/USD" };
  kr.receive(tradeError);
  const frame = tickerFrame("snapshot", ticker);
  kr.receive(frame);
  kr.receive(tradeError);
  for (const reason of [
    { req_id: 2401 },
    { channel: "ticker" },
    { result: { channel: "ticker", symbol: "BTC/USD" } },
    { params: { channel: "ticker", symbol: "BTC/USD" } },
  ]) {
    kr.receive({ success: false, ...reason });
    assert.equal(kr.closed, false);
  }
  assert.deepEqual(rejected, [["kraken", "DOGE"]]);
  const stale = kr.onmessage;
  kr.onerror();
  fireNext();
  const next = sockets.at(-1);
  next.open();
  assert.deepEqual(next.sent, kr.sent);
  stale({ data: JSON.stringify(frame) });
  next.receive(frame);
  assert.equal(ticks.length, 2);
  next.receive(tradeError);
  assert.equal(rejected.length, 2);
  assert.deepEqual(trades, []);
});
