"use strict";
const test = require("node:test");
const assert = require("node:assert/strict");
const { crc32 } = require("node:zlib");

async function setup(t, venue, asset = "BTC") {
  const { subscribeDepth } = await import("../../web/depth.mjs");
  const { WSS_ORIGINS } = await import("../../web/feeds.mjs");
  const sockets = [],
    books = [],
    samples = [],
    updates = [],
    states = [];
  class Socket {
    sent = [];
    constructor(url) {
      sockets.push(this);
      this.url = url;
    }
    send(request) {
      this.sent.push(JSON.parse(request));
    }
    receive(frame) {
      this.onmessage({ data: typeof frame === "string" ? frame : JSON.stringify(frame) });
    }
    close() {
      this.closed = true;
    }
  }
  t.mock.timers.enable({ apis: ["setTimeout", "Date"], now: 1_800_000_000_000 });
  const original = globalThis.WebSocket;
  globalThis.WebSocket = Socket;
  t.after(() => {
    globalThis.WebSocket = original;
  });
  const stop = subscribeDepth({
    venue,
    asset,
    onBook: (book) => books.push(book),
    onStatus: (state) => states.push(state),
    onSample: (received) => samples.push(received),
    onUpdate: (readTop) => updates.push(readTop),
  });
  t.after(stop);
  const [ws] = sockets;
  assert.ok(WSS_ORIGINS.includes(new URL(ws.url).origin));
  ws.onopen();
  assert.deepEqual(states, ["connecting"]);
  return { ws, sockets, books, states, samples, updates, stop };
}

function level(side, price, size) {
  return { side, price_level: String(price), new_quantity: String(size) };
}
function coinbase(sequence_num, updates, type = "update") {
  return { channel: "l2_data", sequence_num, events: [{ product_id: "BTC-USD", type, updates }] };
}
const start = coinbase(
  0,
  [level("bid", 99, 1), level("bid", 100, 3), level("offer", 103, 1), level("offer", 102, 4)],
  "snapshot",
);

test("Coinbase orders both sides and coalesces absolute updates including deletes", async (t) => {
  const { ws, states, books } = await setup(t, "coinbase");
  assert.equal(ws.sent[0].channel, "level2");
  ws.receive(start);
  assert.deepEqual(states, ["connecting", "open"]);
  assert.deepEqual(books[0].bids, [
    [100, 3],
    [99, 1],
  ]);
  assert.deepEqual(books[0].asks, [
    [102, 4],
    [103, 1],
  ]);
  ws.receive({ channel: "subscriptions", sequence_num: 1 });
  ws.receive(coinbase(2, [level("bid", 100, 0), level("offer", 102, 6)]));
  t.mock.timers.tick(50);
  ws.receive(coinbase(3, [level("offer", 102, 5), level("bid", 101, 7)]));
  const received = Date.now();
  t.mock.timers.tick(149);
  assert.equal(books.length, 1);
  t.mock.timers.tick(1);
  assert.deepEqual(books[1], {
    bids: [
      [101, 7],
      [99, 1],
    ],
    asks: [
      [102, 5],
      [103, 1],
    ],
    received,
  });
});

for (const [name, frame] of [
  ["gap", coinbase(3, [level("bid", 100, 1)])],
  ["crossed", coinbase(2, [level("bid", 103, 1)])],
  ["negative size", coinbase(2, [level("offer", 103, -1)])],
  ["malformed JSON", "{"],
])
  test("Coinbase drops pending data on " + name, async (t) => {
    const { ws, sockets, books, states, stop } = await setup(t, "coinbase");
    ws.receive(start);
    ws.receive(coinbase(1, [level("bid", 100, 5)]));
    ws.receive(frame);
    assert.ok(ws.closed);
    assert.equal(states.at(-1), "retrying");
    t.mock.timers.tick(2100);
    assert.equal(books.length, 1);
    assert.equal(sockets.length, 2);
    sockets[1].onopen();
    sockets[1].receive(coinbase(4, [level("bid", 100, 8)]));
    assert.equal(states.at(-1), "retrying");
    stop();
    t.mock.timers.tick(120000);
    assert.equal(sockets.length, 2);
  });

test("Kraken retains decimal scale for CRC and applies all changes before checking", async (t) => {
  const { ws, books, states } = await setup(t, "kraken");
  assert.equal(ws.sent[0].params.depth, 25);
  ws.receive(
    `{"channel":"book","type":"snapshot","data":[{"symbol":"BTC/USD","bids":[{"price":99.0,"qty":0.0200}],"asks":[{"price":101.0,"qty":2.00}],"checksum":${crc32("1010200990200")}}]}`,
  );
  assert.deepEqual(books[0].bids, [[99, 0.02]]);
  ws.receive(
    `{"channel":"book","type":"update","data":[{"symbol":"BTC/USD","bids":[{"price":99.0,"qty":0},{"price":99.0,"qty":0.1000}],"asks":[],"checksum":${crc32("10102009901000")}}]}`,
  );
  t.mock.timers.tick(200);
  assert.deepEqual(books[1].bids, [[99, 0.1]]);
  ws.receive({
    channel: "book",
    type: "update",
    data: [{ symbol: "BTC/USD", bids: [], asks: [], checksum: 1 }],
  });
  assert.equal(states.at(-1), "retrying");
});

test("Bitstamp snapshots fully replace old levels and stop cancels queued deliveries", async (t) => {
  const { ws, sockets, books, stop } = await setup(t, "bitstamp");
  const channel = "order_book_btcusd";
  assert.equal(ws.sent[0].data.channel, channel);
  const frame = (stamp, price) => ({
    event: "data",
    channel,
    data: { microtimestamp: String(stamp), bids: [[price, "2"]], asks: [["102", "3"]] },
  });
  ws.receive(frame(1800000000000001, "100"));
  ws.receive(frame(1800000000000002, "99"));
  ws.receive(frame(1800000000000001, "100"));
  t.mock.timers.tick(200);
  assert.deepEqual(books[1].bids, [[99, 2]]);
  ws.receive(frame(1800000000000003, "98"));
  const stale = ws.onmessage;
  stop();
  stop();
  stale({ data: JSON.stringify(frame(1800000000000004, "97")) });
  t.mock.timers.tick(120000);
  assert.equal(books.length, 2);
  assert.equal(sockets.length, 1);
});

test("Bitfinex sequenced heartbeats, signed sizes and deleted asks", async (t) => {
  const { ws, books, states } = await setup(t, "bitfinex");
  assert.equal(ws.sent[0].flags, 65536);
  ws.receive({ event: "subscribed", channel: "book", symbol: "tBTCUSD", chanId: 15 });
  ws.receive([
    15,
    [
      [100, 1, 2],
      [101, 2, -3],
      [102, 1, -5],
    ],
    1,
  ]);
  ws.receive([15, "hb", 2]);
  ws.receive([15, [101, 0, -1], 3]);
  ws.receive([15, [100, 3, 4], 4]);
  t.mock.timers.tick(200);
  assert.deepEqual(books[1].asks, [[102, 5]]);
  assert.deepEqual(books[1].bids, [[100, 4]]);
  ws.receive([15, [100, 1, 6], 6]);
  assert.equal(states.at(-1), "retrying");
});

async function bitfinex(t, snapshot = true) {
  const feed = await setup(t, "bitfinex");
  feed.ws.receive({ event: "subscribed", channel: "book", symbol: "tBTCUSD", chanId: 15 });
  if (snapshot) feed.ws.receive([15, [[100, 1, 2], [101, 1, -3]], 1]);
  return feed;
}

test("Bitfinex heartbeats keep the connection alive without refreshing depth", async (t) => {
  const { ws, books, states, samples, updates } = await bitfinex(t);
  const received = Date.now();
  for (const sequence of [2, 3, 4]) {
    t.mock.timers.tick(20_000);
    assert.ok(!ws.closed);
    ws.receive([15, "hb", sequence]);
  }
  t.mock.timers.tick(44_999);
  assert.deepEqual(states, ["connecting", "open"]);
  assert.deepEqual(samples, [received]);
  assert.equal(books.length, 1);
  assert.equal(books[0].received, received);
  assert.equal(updates.length, 1);
  assert.equal(updates[0]().received, received);
  t.mock.timers.tick(1);
  assert.ok(ws.closed);
  assert.equal(states.at(-1), "retrying");
});

test("Bitfinex heartbeats cannot postpone the initial snapshot deadline", async (t) => {
  const { ws, states, books, samples, updates } = await bitfinex(t, false);
  t.mock.timers.tick(14_000);
  ws.receive([15, "hb", 1]);
  t.mock.timers.tick(999);
  assert.deepEqual(states, ["connecting"]);
  t.mock.timers.tick(1);
  assert.ok(ws.closed);
  assert.equal(states.at(-1), "retrying");
  assert.deepEqual([books, samples, updates], [[], [], []]);
});

test("Bitfinex ignores heartbeats from another channel for the open socket deadline", async (t) => {
  const { ws, states } = await bitfinex(t);
  t.mock.timers.tick(44_000);
  ws.receive([16, "hb", 2]);
  t.mock.timers.tick(999);
  assert.equal(states.at(-1), "open");
  t.mock.timers.tick(1);
  assert.ok(ws.closed);
  assert.equal(states.at(-1), "retrying");
});

test("Bitfinex retries immediately on a gap in heartbeat sequence numbers", async (t) => {
  const { ws, states, sockets } = await bitfinex(t);
  ws.receive([15, "hb", 2]);
  ws.receive([15, "hb", 4]);
  assert.ok(ws.closed);
  assert.equal(states.at(-1), "retrying");
  t.mock.timers.tick(2100);
  assert.equal(sockets.length, 2);
});

test("hidden changes and reverted bursts do not republish the visible 25 levels", async (t) => {
  const { ws, books } = await setup(t, "coinbase");
  const bids = Array.from({ length: 30 }, (_, i) => level("bid", i + 1, 1));
  ws.receive(coinbase(0, [...bids, level("offer", 31, 1)], "snapshot"));
  assert.equal(books[0].bids.length, 25);
  assert.deepEqual(books[0].bids.at(-1), [6, 1]);
  for (let seq = 1; seq <= 100; seq++) {
    ws.receive(coinbase(seq, [level("bid", 5, seq + 1)]));
    t.mock.timers.tick(200);
  }
  ws.receive(coinbase(101, [level("offer", 31, 2)]));
  ws.receive(coinbase(102, [level("offer", 31, 1)]));
  t.mock.timers.tick(200);
  assert.equal(books.length, 1);
  ws.receive(coinbase(103, [level("bid", 6, 2)]));
  const received = Date.now();
  t.mock.timers.tick(200);
  assert.deepEqual(books[1].bids.at(-1), [6, 2]);
  assert.equal(books[1].received, received);
  ws.receive(coinbase(104, [level("bid", 30, 0)]));
  t.mock.timers.tick(200);
  assert.deepEqual(books[2].bids.at(-1), [5, 101]);
});

test("visible length changes publish independently of consumer mutations", async (t) => {
  const { ws, books } = await setup(t, "coinbase");
  ws.receive(start);
  books[0].bids[0][1] = 99;
  books[0].asks.pop();
  ws.receive(coinbase(1, [level("bid", 100, 3)]));
  t.mock.timers.tick(200);
  assert.equal(books.length, 1);
  ws.receive(coinbase(2, [level("offer", 103, 0)]));
  t.mock.timers.tick(200);
  assert.deepEqual(books[1].asks, [[102, 4]]);
  assert.deepEqual(books[1].bids[0], [100, 3]);
  ws.receive(coinbase(3, [level("offer", 103, 1)]));
  t.mock.timers.tick(200);
  assert.equal(books[2].asks.length, 2);
});

test("unchanged books refresh the watchdog and republish after reconnect", async (t) => {
  const { ws, books, sockets } = await setup(t, "coinbase");
  ws.receive(start);
  t.mock.timers.tick(40_000);
  ws.receive(coinbase(1, [level("bid", 100, 3)]));
  t.mock.timers.tick(44_999);
  assert.equal(books.length, 1);
  assert.equal(books[0].received, Date.now() - 84_999);
  assert.ok(!ws.closed);
  t.mock.timers.tick(1);
  assert.ok(ws.closed);
  t.mock.timers.tick(2100);
  sockets[1].onopen();
  sockets[1].receive(start);
  assert.deepEqual(books[1], { ...books[0], received: Date.now() });
});

test("Kraken DOGE checksum retains fractional precision and trailing zeros", async (t) => {
  const { ws, books } = await setup(t, "kraken", "DOGE");
  assert.deepEqual(ws.sent[0].params.symbol, ["DOGE/USD"]);
  ws.receive(
    `{"channel":"book","type":"snapshot","data":[{"symbol":"DOGE/USD","bids":[{"price":0.123450,"qty":1.00}],"asks":[{"price":0.123451,"qty":2.0}],"checksum":${crc32("12345120123450100")}}]}`,
  );
  assert.deepEqual(books[0].bids, [[0.12345, 1]]);
  assert.deepEqual(books[0].asks, [[0.123451, 2]]);
});

test("Bitfinex matches only the subscribed long ticker", async (t) => {
  const { ws, books } = await setup(t, "bitfinex", "AVAX");
  assert.equal(ws.sent[1].symbol, "tAVAX:USD");
  ws.receive({ event: "subscribed", channel: "book", symbol: "tAVAXUSD", chanId: 10 });
  ws.receive([
    10,
    [
      [1, 1, 2],
      [2, 1, -1],
    ],
    1,
  ]);
  assert.equal(books.length, 0);
  ws.receive({ event: "subscribed", channel: "book", symbol: "tAVAX:USD", chanId: 11 });
  ws.receive([
    11,
    [
      [10.1234, 1, 2],
      [10.1235, 1, -1],
    ],
    1,
  ]);
  assert.deepEqual(books[0].bids, [[10.1234, 2]]);
  assert.deepEqual(books[0].asks, [[10.1235, 1]]);
});
