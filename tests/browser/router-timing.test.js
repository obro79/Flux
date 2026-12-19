"use strict";
const test = require("node:test");
const assert = require("node:assert/strict");

let observeArrival, observeHorizons;
test.before(async () => {
  ({ observeArrival, observeHorizons } = await import("../../web/router-timing.mjs"));
});

const start = 1_700_000_000_000;
const delays = { coinbase: 0, kraken: 50, bitstamp: 100, bitfinex: 5000 };
const open = (seen, price = 10) => ({
  state: "open",
  seen,
  book: { received: seen, bids: [[price, 1]], asks: [[price + 1, 1]] },
});

function setup(t) {
  let wall = start,
    mono = 0,
    listener,
    reads = 0;
  const timers = new Map();
  const page = new EventTarget();
  globalThis.document = page;
  t.after(() => delete globalThis.document);
  t.mock.method(Date, "now", () => wall);
  t.mock.method(performance, "now", () => mono);
  t.mock.method(globalThis, "setTimeout", (callback, ms) => {
    timers.set(callback, wall + ms);
    return callback;
  });
  t.mock.method(globalThis, "clearTimeout", (callback) => timers.delete(callback));
  const initial = Object.fromEntries(Object.keys(delays).map((id) => [id, open(start - 20)]));
  const pool = {
    watch(callback) {
      assert.ok(!listener, "one subscription per decision");
      listener = callback;
      return () => {
        listener = null;
      };
    },
    latest(now) {
      assert.ok(listener);
      assert.equal(now, start);
      assert.equal(++reads, 1);
      return initial;
    },
  };
  function advance(ms, monotonic = ms) {
    wall = start + ms;
    mono = monotonic;
  }
  return {
    pool,
    initial,
    page,
    timers,
    advance,
    emit(id, entry) {
      listener(id, entry);
    },
    finish(ms = 5000, monotonic = ms) {
      advance(ms, monotonic);
      for (const [callback, due] of [...timers]) {
        if (wall < due) continue;
        timers.delete(callback);
        callback();
      }
    },
    clean() {
      assert.equal(timers.size, 0);
      assert.ok(!listener);
    },
  };
}

test("deadlines are inclusive, zero delay locks the seed and later books cannot leak in", async (t) => {
  const clock = setup(t);
  const input = { ...delays };
  const trial = observeArrival(clock.pool, input);
  input.kraken = 5000;
  clock.emit("coinbase", open(start, 20));
  clock.advance(20);
  clock.emit("kraken", open(start + 20, 30));
  clock.advance(50);
  clock.emit("kraken", open(start + 50, 40));
  clock.advance(51);
  clock.emit("kraken", open(start + 51, 50));
  clock.advance(101);
  clock.emit("bitstamp", { state: "offline" });
  clock.advance(5000);
  clock.emit("bitfinex", open(start + 5000, 60));
  clock.finish(5010);
  const result = await trial;
  assert.equal(result.asOf, start);
  assert.equal(result.elapsedMs, 5010);
  assert.deepEqual(result.delays, delays);
  assert.deepEqual(result.snapshot, clock.initial);
  assert.deepEqual(result.arrivals, {
    coinbase: clock.initial.coinbase,
    kraken: open(start + 50, 40),
    bitstamp: clock.initial.bitstamp,
    bitfinex: open(start + 5000, 60),
  });
  clock.clean();
});

test("held samples age at their own deadlines and a stale gap cannot be repaired", async (t) => {
  const clock = setup(t);
  for (const id of Object.keys(delays)) clock.initial[id] = open(start - 9950);
  const trial = observeArrival(clock.pool, delays);
  clock.advance(49);
  clock.emit("bitstamp", open(start + 49));
  clock.advance(50);
  clock.emit("bitfinex", open(start + 50));
  clock.finish();
  const { arrivals } = await trial;
  assert.equal(arrivals.coinbase.state, "open");
  assert.equal(arrivals.kraken.state, "stale");
  assert.equal(arrivals.bitstamp.seen, start + 49);
  assert.equal(arrivals.bitfinex.book, null);
  clock.clean();
});

test("disconnect, missing seed, future timestamps and backwards samples stay excluded", async (t) => {
  const clock = setup(t);
  clock.initial.coinbase = open(start + 1);
  delete clock.initial.kraken;
  const trial = observeArrival(clock.pool, delays);
  clock.advance(1);
  clock.emit("kraken", open(start + 1));
  clock.emit("bitstamp", { state: "offline" });
  clock.emit("bitstamp", open(start + 1));
  clock.emit("bitfinex", open(start - 30));
  clock.emit("bitfinex", open(start + 1));
  clock.finish();
  const { arrivals } = await trial;
  for (const entry of Object.values(arrivals)) assert.equal(entry.book, null);
  clock.clean();
});

test("future update cannot leak into a trial even if its timestamp precedes the deadline", async (t) => {
  const clock = setup(t);
  const trial = observeArrival(clock.pool, delays);
  clock.emit("kraken", open(start + 20));
  clock.finish();
  assert.equal((await trial).arrivals.kraken.book, null);
  clock.clean();
});

test("invalid delay maps reject before subscription", async (t) => {
  const clock = setup(t);
  const bad = [-1, 5001, 1.1, "1", NaN, null].map((kraken) => ({ ...delays, kraken }));
  for (const input of [null, {}, [], { ...delays, extra: 1 }, ...bad]) {
    await assert.rejects(observeArrival(clock.pool, input), RangeError);
    clock.clean();
  }
});

for (const before of [true, false]) {
  test("abort " + (before ? "before" : "during") + " the trial releases timers and watchers", async (t) => {
    const clock = setup(t);
    const controller = new AbortController();
    if (before) controller.abort();
    const trial = observeArrival(clock.pool, delays, { signal: controller.signal });
    controller.abort();
    await assert.rejects(trial, { name: "AbortError" });
    clock.clean();
  });
}

for (const [name, interrupt] of [
  ["visibility change", (clock) => clock.page.dispatchEvent(new Event("visibilitychange"))],
  ["tab freeze", (clock) => clock.page.dispatchEvent(new Event("freeze"))],
  ["late timer", (clock) => clock.finish(5200)],
  ["wall clock jump", (clock) => clock.finish(5000, 3000)],
  [
    "clock rollback",
    (clock) => {
      clock.advance(-10);
      clock.emit("kraken", open(start - 10));
    },
  ],
]) {
  test(name + " invalidates the entire observation", async (t) => {
    const clock = setup(t);
    const trial = observeArrival(clock.pool, delays);
    interrupt(clock);
    await assert.rejects(trial, /interrupted/);
    clock.clean();
  });
}

test("a packet still being validated at the deadline cannot change the arrival fill", async (t) => {
  const clock = setup(t);
  const trial = observeArrival(clock.pool, delays);
  clock.advance(51);
  clock.emit("kraken", open(start + 50, 99));
  clock.finish();
  assert.deepEqual((await trial).arrivals.kraken, clock.initial.kraken);
  clock.clean();
});

test("one seed, decision and timer cover all horizons with no look-ahead", async (t) => {
  const clock = setup(t);
  const decisions = [];
  const horizons = [0, 25, 50, 100];
  const trial = observeHorizons(clock.pool, horizons, {
    onDecision: (snapshot, asOf) => decisions.push({ snapshot, asOf }),
  });
  assert.deepEqual(decisions, [{ snapshot: clock.initial, asOf: start }]);
  assert.deepEqual([...clock.timers.values()], [start + 100]);
  horizons.fill(5000);
  clock.emit("coinbase", open(start, 20));
  clock.advance(25);
  clock.emit("kraken", open(start + 25, 30));
  clock.emit("kraken", open(start + 25, 31));
  clock.advance(26);
  clock.emit("kraken", open(start + 25, 40));
  clock.advance(50);
  clock.emit("bitstamp", open(start + 50, 50));
  clock.advance(99);
  clock.emit("kraken", { state: "offline" });
  clock.advance(100);
  clock.emit("kraken", open(start + 100, 60));
  clock.emit("bitfinex", open(start + 100, 70));
  clock.advance(101);
  clock.emit("bitstamp", { state: "offline" });
  clock.finish(105);
  const { samples, snapshot, elapsedMs, asOf } = await trial;
  assert.equal(decisions.length, 1);
  assert.equal(decisions[0].snapshot, snapshot);
  assert.equal(asOf, start);
  assert.equal(elapsedMs, 105);
  assert.deepEqual(samples.map((s) => Object.values(s.delays)), [0, 25, 50, 100].map((ms) => Array(4).fill(ms)));
  const [seed, early, middle, late] = samples.map((s) => s.arrivals);
  assert.deepEqual(seed, clock.initial);
  assert.deepEqual(early.coinbase, open(start, 20));
  assert.deepEqual(early.kraken, open(start + 25, 31));
  assert.deepEqual(middle.kraken, open(start + 25, 40));
  assert.equal(late.kraken.state, "offline");
  assert.deepEqual(early.bitstamp, clock.initial.bitstamp);
  assert.deepEqual(middle.bitstamp, open(start + 50, 50));
  assert.deepEqual(late.bitstamp, middle.bitstamp);
  assert.deepEqual(late.bitfinex, open(start + 100, 70));
  clock.clean();
});

test("freshness is evaluated separately at each cutoff and a stale gap persists", async (t) => {
  const clock = setup(t);
  for (const id of Object.keys(delays)) clock.initial[id] = open(start - 9950);
  const trial = observeHorizons(clock.pool, [49, 50, 100]);
  clock.advance(49);
  clock.emit("coinbase", open(start + 49));
  clock.advance(50);
  clock.emit("kraken", open(start + 50));
  clock.advance(51);
  clock.emit("kraken", open(start + 51));
  // Received before the old book expired, but not validated until after the gap.
  clock.emit("bitfinex", open(start + 49));
  clock.finish(100);
  const { samples } = await trial;
  assert.deepEqual(samples.map((s) => s.arrivals.kraken.state), ["open", "stale", "stale"]);
  assert.deepEqual(samples.map((s) => s.arrivals.bitstamp.state), ["open", "stale", "stale"]);
  assert.deepEqual(samples.map((s) => s.arrivals.bitfinex.state), ["open", "stale", "stale"]);
  assert.ok(samples.every((s) => s.arrivals.coinbase.book));
  clock.clean();
});

test("only strictly increasing whole millisecond arrays of length 1 to 12 are accepted", async (t) => {
  const clock = setup(t);
  const thirteen = Array.from({ length: 13 }, (_, i) => i);
  for (const bad of [null, {}, [], [1, 1], [5, 0], [-1], [5001], [0.1], ["1"], [NaN], Array(1), thirteen]) {
    await assert.rejects(observeHorizons(clock.pool, bad), RangeError);
    clock.clean();
  }
  const trial = observeHorizons(clock.pool, thirteen.slice(1));
  clock.finish(12);
  assert.equal((await trial).samples.length, 12);
  clock.clean();
});

test("a failed decision releases the shared watch before starting any timer", async (t) => {
  const clock = setup(t);
  await assert.rejects(
    observeHorizons(clock.pool, [0, 1000], { onDecision() { throw new Error("no route"); } }),
    /no route/,
  );
  clock.clean();
});

test("aborting a multi-horizon trial never returns partial evidence", async (t) => {
  const clock = setup(t);
  const controller = new AbortController();
  const trial = observeHorizons(clock.pool, [0, 5000], { signal: controller.signal });
  clock.advance(4000);
  controller.abort();
  await assert.rejects(trial, { name: "AbortError" });
  clock.clean();
});

test("an expensive decision cannot silently reuse the quote at the first positive cutoff", async (t) => {
  const clock = setup(t);
  await assert.rejects(
    observeHorizons(clock.pool, [0, 250, 1000], { onDecision: () => clock.advance(260) }),
    /Observation interrupted/,
  );
  clock.clean();
});

test("a mixed-delay trial cancels if its earliest venue misses the decision", async (t) => {
  const clock = setup(t);
  await assert.rejects(
    observeArrival(clock.pool, delays, { onDecision: () => clock.advance(50) }),
    /Observation interrupted/,
  );
  clock.clean();
});
