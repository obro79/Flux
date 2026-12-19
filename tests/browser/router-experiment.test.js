"use strict";
const test = require("node:test");
const assert = require("node:assert/strict");

let quoteFrame, measureTrial, measureHorizons, horizons, trialCSV;
test.before(async () => {
  ({ trialCSV } = await import("../../web/router-trials.mjs"));
  ({ quoteFrame, measureTrial, measureHorizons, horizons } = await import("../../web/router-experiment.mjs"));
});

const now = 1_700_000_000_000;
const zero = { coinbase: 0, kraken: 0, bitstamp: 0, bitfinex: 0 };
const settings = {
  asset: "ETH",
  side: "buy",
  quantity: 2,
  enabled: ["coinbase", "kraken"],
  fees: { ...zero, coinbase: 2.55 },
  delays: zero,
};

function open(asks, seen = now - 10) {
  return {
    state: "open",
    seen,
    book: { received: seen - 10, bids: [[80, 3]], asks },
  };
}

function books() {
  return {
    coinbase: open([
      [100, 1],
      [110, 2],
    ]),
    kraken: open([[102, 2]]),
    bitstamp: open([[90, 10]]),
    bitfinex: { state: "offline", seen: null, book: null },
  };
}

test("a decision excludes cheaper disabled liquidity and applies fractional fees", () => {
  const source = books();
  const frame = quoteFrame(settings, source, now);
  assert.equal(frame.asOf, now);
  assert.equal(frame.snapshot.bitstamp.state, "excluded");
  assert.equal(frame.snapshot.bitstamp.book, null);
  assert.equal(source.bitstamp.book.asks[0][0], 90);
  assert.deepEqual(frame.result.allocations, { coinbase: 1, kraken: 1 });
  assert.equal(frame.result.baseline, "kraken");
  assert.equal(frame.result.route.fee, 0.0255);
  assert.equal(frame.result.savings, 1.9745);
});

test("quotes require two enabled live books, positive size and valid fees", () => {
  const source = books();
  source.kraken = { state: "stale", book: null, seen: now - 20000 };
  assert.throws(() => quoteFrame(settings, source, now), /two live books/i);
  for (const override of [{ quantity: 0 }, { fees: { kraken: 1.001 } }])
    assert.throws(() => quoteFrame({ ...settings, ...override }, books(), now), /size and fees/i);
});

function feed(t, source, elapsed = () => 0) {
  let listener;
  t.mock.method(Date, "now", () => now + elapsed());
  t.mock.method(performance, "now", elapsed);
  return {
    watch(fn) {
      listener = fn;
      return () => {
        listener = null;
      };
    },
    latest(at) {
      assert.equal(at, now);
      assert.ok(listener);
      return source;
    },
    push(id, entry) {
      listener(id, entry);
    },
    assertClosed() {
      assert.equal(listener, null);
    },
  };
}

test("zero delay keeps the exact quoted split and baseline despite a same-tick book change", async (t) => {
  const pool = feed(t, books());
  const pending = measureTrial(pool, settings);
  pool.push("coinbase", open([[109, 5]]));
  const { frame, arrivals, delays, elapsedMs, outcome } = await pending;
  pool.assertClosed();
  assert.deepEqual(delays, zero);
  assert.equal(elapsedMs, 0);
  assert.deepEqual(arrivals, frame.snapshot);
  assert.equal(arrivals.bitstamp.state, "excluded");
  assert.equal(outcome.status, "complete");
  assert.equal(outcome.baseline, "kraken");
  assert.equal(outcome.legs.coinbase.filled, 1);
  assert.equal(outcome.legs.kraken.filled, 1);
  assert.equal(outcome.savings, 1.9745);
  assert.equal(outcome.quotedSavings, outcome.savings);
  assert.equal(outcome.slippage, 0);
  assert.equal(outcome.baselineSlippage, 0);
  assert.equal(outcome.retainedPct, 100);
});

test("a failed quote or cancellation releases the feed listener", async (t) => {
  const pool = feed(t, books());
  await assert.rejects(measureTrial(pool, { ...settings, quantity: -1 }), /size and fees/i);
  pool.assertClosed();
  const controller = new AbortController();
  const pending = measureTrial(pool, settings, controller.signal);
  controller.abort();
  await assert.rejects(pending, { name: "AbortError" });
  pool.assertClosed();
});

test("seven arrival horizons preserve one original split, benchmark, fees and venue selection", async (t) => {
  assert.deepEqual(horizons, [0, 50, 100, 250, 500, 1000, 2000]);
  assert.ok(Object.isFrozen(horizons));
  let elapsed = 0;
  const pool = feed(t, books(), () => elapsed);
  const watch = t.mock.method(pool, "watch");
  const latest = t.mock.method(pool, "latest");
  t.mock.timers.enable({ apis: ["setTimeout"] });
  function advance(ms) {
    const previous = elapsed;
    elapsed = ms;
    t.mock.timers.tick(ms - previous);
  }
  const options = structuredClone(settings);
  const pending = measureHorizons(pool, options);
  options.fees.coinbase = 500;
  options.enabled.push("bitstamp");
  advance(40);
  pool.push("coinbase", open([[110, 5]], now + elapsed));
  advance(75);
  pool.push("coinbase", open([[90, 5]], now + elapsed));
  advance(140);
  pool.push("kraken", { state: "offline", book: null, seen: now + elapsed });
  advance(400);
  pool.push("kraken", open([[95, 10]], now + elapsed));
  advance(2000);
  const trials = await pending;
  pool.assertClosed();
  assert.equal(watch.mock.callCount(), 1);
  assert.equal(latest.mock.callCount(), 1);
  assert.equal(trials.length, horizons.length);
  const frame = trials[0].frame;
  assert.equal(frame.fees.coinbase, 2.55);
  assert.deepEqual(frame.result.allocations, { coinbase: 1, kraken: 1 });
  for (const [i, trial] of trials.entries()) {
    assert.equal(trial.frame, frame);
    assert.equal(trial.elapsedMs, 2000);
    assert.deepEqual(Object.values(trial.delays), Array(4).fill(horizons[i]));
    assert.equal(trial.arrivals.bitstamp.state, "excluded");
    assert.equal(trial.outcome.baseline, "kraken");
    assert.equal(trial.outcome.quotedSavings, 1.9745);
    assert.equal(trial.outcome.legs.coinbase.filled, 1);
    if (i < 3) {
      assert.equal(trial.outcome.status, "complete");
      assert.equal(trial.outcome.legs.kraken.filled, 1);
      assert.equal(trial.outcome.savings, [1.9745, -8.02805, 11.97705][i]);
    } else {
      assert.equal(trial.outcome.status, "unavailable");
      assert.equal(trial.outcome.legs.kraken, null);
      assert.equal(trial.outcome.savings, null);
    }
  }
  const [header, ...rows] = trialCSV(trials).trimEnd().split("\r\n");
  const fields = header.split(",");
  const column = (name) => rows.map((row) => row.split(",")[fields.indexOf(name)]);
  assert.deepEqual(column("coinbase_delay_ms").map(Number), horizons);
  assert.deepEqual(column("decision_at_utc"), Array(7).fill(new Date(now).toISOString()));
  assert.deepEqual(column("savings_usd"), ["1.9745", "-8.02805", "11.97705", "", "", "", ""]);
});

test("aborting horizon sampling drops the watch without publishing partial trials", async (t) => {
  const pool = feed(t, books());
  const controller = new AbortController();
  const pending = measureHorizons(pool, settings, controller.signal);
  controller.abort();
  await assert.rejects(pending, { name: "AbortError" });
  pool.assertClosed();
});
