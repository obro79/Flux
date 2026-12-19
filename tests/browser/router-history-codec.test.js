"use strict";
const test = require("node:test");
const assert = require("node:assert/strict");

let encodeHistories, decodeHistories;
test.before(async () => {
  ({ encodeHistories, decodeHistories } = await import("../../web/router-history-codec.mjs"));
});

const frame = {
  asOf: 100000, asset: "BTC", quantity: 3, side: "buy",
  snapshot: {
    coinbase: { state: "open" }, kraken: { state: "open" },
    bitstamp: { state: "stale" }, bitfinex: { state: "excluded" },
  },
};

function sample(time, price = 100) {
  const book = { received: time - 100, asks: [[price, 3], [price + 1, 1e-20]], bids: [[99, 2], [98, 3]] };
  return { time, books: { coinbase: book, kraken: null, bitstamp: null, bitfinex: book } };
}

test("overlapping windows share samples and ladders but preserve distinct receipts and nulls", () => {
  const first = sample(99500), last = sample(100000);
  const missing = sample(100000);
  missing.books.coinbase = null;
  const trials = [[first, last], [structuredClone(last)], [missing], []].map((history) => ({ history, frame }));
  const wire = JSON.parse(JSON.stringify(encodeHistories(trials)));
  assert.deepEqual(wire, [
    [[[100, 3], [101, 1e-20]]],
    [[99500, [99400, 0], null, null, null], [100000, [99900, 0], null, null, null],
      [100000, null, null, null, null]],
    [[0, 1], [1], [2], []],
  ]);
  const histories = decodeHistories(wire, trials.map((trial) => trial.frame));
  assert.deepEqual(histories[0][0].books.coinbase, { received: 99400, asks: first.books.coinbase.asks });
  assert.deepEqual(encodeHistories(histories.map((history) => ({ history, frame }))), wire);
});

test("full-window risk replays on both sides with changed fees and all 25 levels", async () => {
  const { splitRisk } = await import("../../web/router-risk.mjs");
  const { routeImpact } = await import("../../web/router.mjs");
  const history = Array.from({ length: 201 }, (_, i) => {
    const row = sample(75000 + i * 125);
    row.books.coinbase.asks = Array.from({ length: 25 }, (_, n) => [105 + n + i, n ? 1e-20 : 3]);
    row.books.coinbase.bids = [[99 - i / 10, 3]];
    row.books.kraken = { received: row.time, bids: [[98, 5]], asks: [[102, 5]] };
    return row;
  });
  const frames = [frame, { ...frame, side: "sell" }];
  const wire = encodeHistories(frames.map((frame) => ({ frame, history })));
  const decoded = decodeHistories(JSON.parse(JSON.stringify(wire)), frames);
  assert.equal(decoded[0][0].books.coinbase.asks.length, 25);
  assert.deepEqual(decoded[1][0].books.coinbase.bids, [[99, 3]]);
  for (const [i, current] of frames.entries()) {
    for (const fees of [{}, { coinbase: 20, kraken: 15 }]) {
      const books = {
        coinbase: { asks: [[100, 1]], bids: [[99, 1]] },
        kraken: { asks: [[102, 5]], bids: [[97, 5]] },
      };
      const result = routeImpact(books, 3, current.side, fees);
      const risk = (rows) => splitRisk({ ...current, result, fees }, { coinbase: 125, kraken: 250 }, rows);
      assert.equal(risk(history).samples, 199);
      assert.deepEqual(risk(decoded[i]), risk(history));
    }
  }
});

test("rejects malformed, unused, noncanonical, excluded and out-of-window evidence", () => {
  const valid = encodeHistories([{ frame, history: [sample(99500), sample(100000)] }]);
  for (const mutate of [
    (wire) => wire.push([]),
    ([l]) => l.push([[1, 1]]),
    ([l]) => l[0].push([102, 0]),
    ([l]) => l[0][0].push(3),
    ([l]) => { l[0][0][0] = Infinity; },
    ([l]) => l[0].reverse(),
    ([l]) => { l[0] = Array.from({ length: 26 }, (_, i) => [1 + i, 1]); },
    ([l, s]) => { l.push(l[0]); s[1][1][1] = 1; },
    ([, s]) => s.push(s[0]),
    ([, s]) => s[0].push(null),
    ([, s]) => { s[0][4] = s[0][1]; },
    ([, s]) => { s[0][1][0] = 99501; },
    ([, s]) => { s[0][1][0] = -1; },
    ([, s]) => { s[0][1][1] = 1; },
    ([, s]) => { s[0][0] = 74999; },
    ([, s]) => { s[1][0] = 100001; },
    ([, s]) => { s[1][0] = 99500; s[1][1][0] = 99500; },
    ([, , w]) => { w[0][0] = -1; },
    ([, , w]) => { w[0][0] = 0.5; },
    ([, , w]) => { w[0][0] = 2; },
    ([, , w]) => w[0].reverse(),
    ([, , w]) => w.push([]),
  ]) {
    const wire = structuredClone(valid);
    mutate(wire);
    assert.throws(() => decodeHistories(wire, [frame]), /Invalid history/, String(mutate));
  }
  assert.throws(() => decodeHistories(valid, [{ ...frame, side: "sell" }]), /depth/);
});

test("bounds both trial count and per-trial samples including empty windows", () => {
  const history = Array.from({ length: 205 }, (_, i) => sample(81500 + i * 90));
  const trials = Array(30).fill({ frame, history });
  const wire = encodeHistories(trials);
  assert.equal(wire[1].length, 205);
  assert.equal(decodeHistories(wire, Array(30).fill(frame)).length, 30);
  assert.throws(() => encodeHistories([...trials, trials[0]]), /trial count/);
  assert.throws(() => encodeHistories([{ frame, history: [...history, sample(100000)] }]), /window/);
  wire[2][0].push(0);
  assert.throws(() => decodeHistories(wire, Array(30).fill(frame)), /window/);
});

test("live history accepts 500 ms gaps but resets after a longer pause, even before the decision", () => {
  const history = [sample(99000), sample(99500)];
  const wire = encodeHistories([{ frame, history }]);
  assert.deepEqual(decodeHistories(wire, [frame])[0].map((row) => row.time), [99000, 99500]);

  const earlier = structuredClone(wire);
  earlier[1][0][0]--;
  assert.throws(() => decodeHistories(earlier, [frame]), /sample gap/);
  assert.throws(() => encodeHistories([{ frame, history: [sample(98999), sample(99500)] }]), /sample gap/);

  const later = { ...frame, asOf: frame.asOf + 1 };
  assert.throws(() => decodeHistories(wire, [later]), /decision gap/);
  assert.throws(() => encodeHistories([{ frame: later, history }]), /decision gap/);
  const reset = encodeHistories([{ frame: later, history: [] }]);
  assert.deepEqual(decodeHistories(reset, [later]), [[]]);
});

test("a delay sweep must replay the same window at every horizon", () => {
  const frames = Array(7).fill(frame);
  const wire = encodeHistories(frames.map((frame) => ({ frame, history: [sample(99500), sample(100000)] })));
  assert.equal(decodeHistories(wire, frames, { shared: true }).length, 7);
  wire[2][3].shift();
  assert.equal(decodeHistories(wire, frames)[3].length, 1);
  assert.throws(() => decodeHistories(wire, frames, { shared: true }), /Invalid history/);
  wire[2][3] = [0, 0];
  assert.throws(() => decodeHistories(wire, frames, { shared: true }), /shared window/);
});
