"use strict";
const test = require("node:test");
const assert = require("node:assert/strict");

async function setup() {
  const { DepthPool } = await import("../../web/depth-pool.mjs");
  const feeds = [],
    books = [],
    states = [];
  const pool = new DepthPool({
    subscribe(feed) {
      feeds.push(feed);
      feed.onStatus("connecting");
      return () => {
        feed.stopped = true;
        feed.onStatus("offline");
      };
    },
    onBook: (...args) => books.push(args),
    onStatus: (...args) => states.push(args),
  });
  return { pool, feeds, books, states };
}

const book = (received) => ({ bids: [[10, 1]], asks: [[11, 2]], received });

test("a synchronous stop during startup cancels the pending subscription and later venues", async () => {
  const { DepthPool } = await import("../../web/depth-pool.mjs");
  const closed = [];
  const pool = new DepthPool({
    subscribe({ venue, onStatus }) {
      onStatus("connecting");
      return () => closed.push(venue);
    },
    onStatus: () => pool.stop(),
  });
  pool.sync("BTC", ["kraken", "coinbase"]);
  assert.deepEqual(closed, ["kraken"]);
  assert.deepEqual(pool.snapshot(), {});
});

test("sync reuses subscriptions and ignores callbacks from removed or replaced markets", async () => {
  const { pool, feeds, books, states } = await setup();
  pool.sync("BTC", ["kraken", "kraken"]);
  const [first] = feeds;
  first.onStatus("open");
  first.onBook(book(100));
  pool.sync("BTC", ["coinbase", "kraken"]);
  assert.equal(feeds.length, 2);
  assert.equal(pool.snapshot(100).kraken.book, books[0][1]);
  pool.sync("BTC", ["kraken"]);
  assert.equal(feeds[1].stopped, true);
  assert.equal(first.stopped, undefined);
  pool.sync("ETH", ["kraken"]);
  assert.equal(first.stopped, true);
  assert.equal(feeds[2].asset, "ETH");
  assert.deepEqual(pool.snapshot(110), { kraken: { state: "connecting", seen: null, book: null } });
  feeds[2].onStatus("open");
  feeds[2].onBook(book(120));
  first.onSample(125);
  first.onBook(book(130));
  first.onStatus("offline");
  assert.deepEqual(pool.snapshot(130).kraken, { state: "open", seen: 120, book: book(120) });
  assert.equal(books.length, 2);
  assert.deepEqual(states.at(-1), ["kraken", "open"]);
  pool.stop();
  feeds[2].onStatus("open");
  feeds[2].onBook(book(140));
  assert.deepEqual(pool.snapshot(), {});
  assert.equal(books.length, 2);
  pool.sync("ETH", ["kraken"]);
  assert.equal(feeds.length, 4);
});

test("snapshots preserve immutable visible prices and withhold stale or disconnected books", async () => {
  const { pool, feeds, books } = await setup();
  pool.sync("BTC", ["kraken"]);
  const [feed] = feeds;
  feed.onStatus("open");
  const original = book(100);
  feed.onBook(original);
  original.asks[0][0] = 1;
  const published = books[0][1];
  assert.deepEqual(published, book(100));
  assert.throws(() => {
    published.bids[0][1] = 0;
  }, TypeError);
  assert.throws(() => published.asks.pop(), TypeError);
  assert.throws(() => {
    published.received = 1;
  }, TypeError);
  assert.deepEqual(pool.snapshot(99).kraken, { state: "stale", seen: null, book: null });
  assert.equal(pool.snapshot(10099).kraken.state, "open");
  assert.deepEqual(pool.snapshot(10100).kraken, { state: "stale", seen: 100, book: null });
  feed.onSample(10200);
  assert.deepEqual(pool.snapshot(10201).kraken, { state: "open", seen: 10200, book: book(100) });
  for (const state of ["retrying", "offline", "unavailable", "connecting"]) {
    feed.onStatus(state);
    assert.deepEqual(pool.snapshot(10202).kraken, { state, seen: 10200, book: null });
  }
  feed.onStatus("open");
  assert.equal(pool.snapshot(10203).kraken.book, null);
  feed.onBook(book(10204));
  assert.equal(pool.snapshot(10204).kraken.book.received, 10204);
});

test("unchanged levels republish only when a fresh sample restores a stale ladder", async (t) => {
  const { DepthPool } = await import("../../web/depth-pool.mjs");
  t.mock.timers.enable({ apis: ["Date", "setTimeout"], now: 1000 });
  const original = globalThis.WebSocket;
  let socket;
  globalThis.WebSocket = class {
    constructor() {
      socket = this;
    }
    close() {}
  };
  const books = [];
  const pool = new DepthPool({ onBook: (_, value) => books.push(value) });
  t.after(() => {
    pool.stop();
    globalThis.WebSocket = original;
  });
  pool.sync("BTC", ["bitstamp"]);
  const frame = (microtimestamp) =>
    socket.onmessage({
      data: JSON.stringify({
        event: "data",
        channel: "order_book_btcusd",
        data: { ...book(0), microtimestamp },
      }),
    });
  frame(1);
  t.mock.timers.tick(90);
  frame(2);
  t.mock.timers.tick(109);
  assert.equal(pool.snapshot().bitstamp.seen, 1000);
  t.mock.timers.tick(1);
  assert.deepEqual(pool.snapshot().bitstamp, { state: "open", seen: 1090, book: book(1000) });
  await Promise.resolve();
  assert.equal(books.length, 1);
  t.mock.timers.tick(10000);
  frame(2);
  t.mock.timers.tick(1);
  assert.equal(pool.snapshot().bitstamp.state, "stale");
  frame(3);
  t.mock.timers.tick(1);
  assert.equal(pool.snapshot().bitstamp.state, "open");
  await Promise.resolve();
  assert.equal(books.length, 2);
  assert.equal(books[1], books[0]);
  frame(4);
  t.mock.timers.tick(200);
  await Promise.resolve();
  assert.equal(books.length, 2);
  t.mock.timers.tick(45000);
  assert.equal(pool.snapshot().bitstamp.state, "retrying");
});

test("a changed recovery publishes only the new ladder and observes the receipt once", async (t) => {
  const { pool, frame, chart } = await watchSetup(t);
  pool.sync("BTC", ["coinbase"]);
  frame(2, "snapshot");
  t.mock.timers.tick(10000);
  assert.equal(pool.snapshot().coinbase.book, null);
  const events = [];
  pool.watch((_, value) => events.push(value));
  frame(3);
  t.mock.timers.tick(1);
  await Promise.resolve();
  assert.deepEqual(chart.map((value) => value.asks[0][1]), [2, 3]);
  assert.deepEqual(events, [pool.latest().coinbase]);
  assert.equal(events[0].seen, 11000);
});

test("teardown or disconnect before the recovery microtask cannot restore an old ladder", async (t) => {
  t.mock.timers.enable({ apis: ["Date"], now: 11000 });
  const { pool, feeds, books } = await setup();
  for (const asset of ["BTC", "ETH"]) {
    pool.sync(asset, ["kraken"]);
    const feed = feeds.at(-1);
    feed.onStatus("open");
    feed.onBook(book(1000));
    feed.onSample(11000);
    if (asset === "BTC") feed.onStatus("offline");
    else pool.stop();
    await Promise.resolve();
  }
  assert.equal(books.length, 2);
});

async function watchSetup(t) {
  const { DepthPool } = await import("../../web/depth-pool.mjs");
  t.mock.timers.enable({ apis: ["Date", "setTimeout"], now: 1000 });
  const sockets = [];
  const original = globalThis.WebSocket;
  globalThis.WebSocket = class {
    constructor() {
      sockets.push(this);
    }
    close() {}
  };
  const chart = [];
  const pool = new DepthPool({ onBook: (_, value) => chart.push(value) });
  t.after(() => {
    pool.stop();
    globalThis.WebSocket = original;
  });
  let sequence = 0;
  function frame(qty, type = "update") {
    const updates = [{ side: "offer", price_level: "11", new_quantity: String(qty) }];
    if (type === "snapshot") {
      for (let price = 10; price > 7; price -= 0.1)
        updates.push({ side: "bid", price_level: price.toFixed(1), new_quantity: "1" });
    }
    sockets.at(-1).onmessage({
      data: JSON.stringify({
        channel: "l2_data",
        sequence_num: sequence++,
        events: [{ product_id: "BTC-USD", type, updates }],
      }),
    });
  }
  return { pool, frame, chart, sockets };
}

test("watch publishes every validated receipt before chart sampling, including unchanged levels", async (t) => {
  const { pool, frame, chart, sockets } = await watchSetup(t);
  const events = [];
  pool.watch((venue, value) => events.push([venue, value, chart.length]));
  pool.sync("BTC", ["coinbase"]);
  frame(2, "snapshot");
  assert.deepEqual(events[0], ["coinbase", { state: "connecting", book: null, seen: null }, 0]);
  assert.equal(events[1][1].book.bids.length, 25);
  assert.equal(events[1][2], 0);
  assert.equal(chart.length, 1);
  t.mock.timers.tick(25);
  frame(3);
  frame(4);
  t.mock.timers.tick(25);
  frame(4);
  assert.deepEqual(events.slice(1).map(([, { book, seen }]) => [book.asks[0][1], book.received, seen]), [
    [2, 1000, 1000], [3, 1025, 1025], [4, 1025, 1025], [4, 1050, 1050],
  ]);
  assert.equal(pool.latest().coinbase.book, events.at(-1)[1].book);
  assert.equal(pool.latest(11050).coinbase.state, "stale");
  assert.equal(pool.snapshot().coinbase.book.asks[0][1], 2);
  assert.equal(sockets.length, 1);
  t.mock.timers.tick(150);
  assert.equal(chart.length, 2);
  assert.equal(events.length, 5);
  frame(-1);
  assert.deepEqual(events.at(-1)[1], { state: "retrying", seen: 1050, book: null });
  assert.deepEqual(pool.latest().coinbase, events.at(-1)[1]);
});

test("a mid-window watch pulls pending depth, even after the last listener unsubscribed", async (t) => {
  const { pool, frame, sockets } = await watchSetup(t);
  pool.sync("BTC", ["coinbase"]);
  frame(2, "snapshot");
  t.mock.timers.tick(1);
  frame(5);
  assert.deepEqual(pool.latest(), pool.snapshot());
  const events = [];
  const stop = pool.watch((_, value) => events.push(value));
  assert.equal(pool.latest().coinbase.book.asks[0][1], 5);
  assert.equal(pool.latest().coinbase.seen, 1001);
  assert.equal(events.length, 0);
  stop();
  stop();
  frame(8);
  assert.equal(events.length, 0);
  pool.watch((_, value) => events.push(value));
  assert.equal(pool.latest().coinbase.book.asks[0][1], 8);
  const late = sockets[0].onmessage;
  pool.stop();
  assert.deepEqual(events, [{ state: "offline", seen: 1001, book: null }]);
  pool.sync("BTC", ["coinbase"]);
  late({ data: "{}" });
  frame(1, "snapshot");
  assert.equal(events.length, 1);
  assert.deepEqual(pool.latest(), pool.snapshot());
});

test("lazy readers, listener isolation and removal across market changes", async (t) => {
  const { pool, feeds } = await setup();
  pool.sync("BTC", ["kraken"]);
  const first = feeds[0];
  first.onStatus("open");
  let reads = 0;
  const read = () => book(++reads);
  first.onUpdate(read);
  assert.equal(reads, 0);
  const log = t.mock.method(console, "error", () => {});
  const off = pool.watch((_, value) => {
    value.book.asks[0][0] = 123;
  });
  const events = [];
  pool.watch((_, value) => events.push(value));
  assert.equal(reads, 1);
  first.onUpdate(read);
  assert.equal(log.mock.callCount(), 1);
  assert.equal(reads, 2);
  assert.deepEqual(events[0], { state: "open", seen: 2, book: book(2) });
  off();
  pool.sync("ETH", ["kraken"]);
  first.onUpdate(read);
  first.onStatus("offline");
  assert.equal(reads, 2);
  assert.deepEqual(events.slice(1), [
    { state: "offline", seen: 2, book: null },
    { state: "connecting", seen: null, book: null },
  ]);
  assert.equal(pool.latest().kraken.book, null);
});

test("a market switch during notification cannot publish the old book after teardown", async () => {
  const { pool, feeds } = await setup();
  const states = [];
  pool.sync("BTC", ["kraken"]);
  pool.watch((_, { state }) => {
    if (state === "open") pool.sync("ETH", ["kraken"]);
  });
  pool.watch((_, { state }) => states.push(state));
  feeds[0].onStatus("open");
  feeds[0].onUpdate(() => book(100));
  assert.deepEqual(states, ["offline", "connecting"]);
  assert.equal(pool.latest().kraken.book, null);
});
