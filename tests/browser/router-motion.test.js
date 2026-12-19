"use strict";
const test = require("node:test");
const assert = require("node:assert/strict");

let BookHistory;
test.before(async () => {
  ({ BookHistory } = await import("../../web/router-motion.mjs"));
});

function open(seen) {
  return { state: "open", seen, book: { received: seen, bids: [[99, 1]], asks: [[101, 2]] } };
}

function setup(t) {
  let time = 100_000, tick, notify;
  t.mock.method(Date, "now", () => time);
  t.mock.method(globalThis, "setInterval", (fn, delay) => {
    assert.equal(delay, 125);
    assert.ok(!tick);
    tick = fn;
    return fn;
  });
  t.mock.method(globalThis, "clearInterval", (id) => {
    if (tick === id) tick = null;
  });
  const page = new EventTarget();
  globalThis.document = page;
  const entries = { coinbase: open(time), kraken: open(time) };
  const history = new BookHistory({
    watch(fn) {
      assert.ok(!notify);
      notify = fn;
      return () => { notify = null; };
    },
    latest(now) {
      assert.ok(notify);
      assert.equal(now, time);
      return entries;
    },
  });
  t.after(() => {
    history.stop();
    delete globalThis.document;
  });
  history.start("BTC");
  return {
    history, entries, page,
    rows: () => history.snapshot(time, "BTC"),
    advance(ms = 125) { time += ms; tick(); },
    emit(id, entry) { entries[id] = entry; notify(id, entry); },
    clean() { assert.ok(!tick && !notify); },
  };
}

test("samples are immutable, bounded by asOf, and reset when the asset changes", (t) => {
  const f = setup(t);
  f.advance();
  f.history.start("BTC");
  assert.equal(f.rows().length, 2);
  const [first] = f.rows();
  assert.equal(f.history.snapshot(first.time, "BTC").length, 1);
  assert.equal(first.books.bitstamp, null);
  f.entries.coinbase.book.bids[0][0] = 50;
  assert.equal(first.books.coinbase.bids[0][0], 99);
  assert.throws(() => { first.books.coinbase.bids[0][0] = 1; }, TypeError);
  assert.ok(Object.isFrozen(first) && Object.isFrozen(first.books));
  f.history.start("ETH");
  assert.deepEqual(f.rows(), []);
  assert.equal(f.history.snapshot(Date.now(), "ETH").length, 1);
  f.history.stop();
  f.clean();
  assert.deepEqual(f.history.snapshot(Date.now(), "ETH"), []);
});

test("fast reconnect invalidates only the affected venue without changing past decisions", (t) => {
  const f = setup(t);
  const captured = f.rows();
  f.emit("kraken", { state: "offline", book: null, seen: Date.now() });
  f.emit("kraken", open(Date.now()));
  assert.equal(f.rows().length, 1);
  assert.equal(f.rows()[0].books.kraken, null);
  assert.ok(captured[0].books.kraken);
  f.advance();
  assert.ok(f.rows()[1].books.kraken);
  assert.ok(f.rows().every(({ books }) => books.coinbase));
});

test("stale, future and non-open books cannot carry through a gap", (t) => {
  const f = setup(t);
  f.entries.kraken = open(Date.now() - 10_000);
  f.entries.coinbase = open(Date.now() + 200);
  f.entries.bitstamp = { ...open(Date.now()), state: "connecting" };
  f.advance();
  assert.ok(f.rows().every(({ books }) => Object.values(books).every((b) => b === null)));
});

test("clock reversal, long pauses and tab visibility reset the series", (t) => {
  const f = setup(t);
  f.advance();
  f.advance(-10);
  assert.equal(f.rows().length, 1);
  f.advance();
  f.advance(501);
  assert.equal(f.rows().length, 1);
  f.page.hidden = true;
  f.page.dispatchEvent(new Event("visibilitychange"));
  f.advance();
  assert.deepEqual(f.rows(), []);
  f.page.hidden = false;
  f.page.dispatchEvent(new Event("visibilitychange"));
  f.advance();
  assert.equal(f.rows().length, 1);
});

test("time and sample count limits apply independently", (t) => {
  const f = setup(t);
  for (let i = 0; i < 250; i++) f.advance();
  assert.equal(f.rows().length, 201);
  assert.equal(f.rows()[0].time, Date.now() - 25_000);
  for (let i = 0; i < 250; i++) f.advance(120);
  assert.equal(f.rows().length, 205);
});
