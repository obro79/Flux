"use strict";
const test = require("node:test");
const assert = require("node:assert/strict");
const { spawnSync } = require("node:child_process");
const { join } = require("node:path");
const { mkdtempSync, writeFileSync, unlinkSync, rmdirSync } = require("node:fs");
const { tmpdir } = require("node:os");

let executionReceipt, verifyReceipt, MAX_RECEIPT_BYTES, quoteFrame, horizons, evaluateExecution, trialCSV;
test.before(async () => {
  ({ executionReceipt, verifyReceipt, MAX_RECEIPT_BYTES } = await import("../../web/router-receipt.mjs"));
  ({ quoteFrame, horizons } = await import("../../web/router-experiment.mjs"));
  ({ evaluateExecution } = await import("../../web/router-execution.mjs"));
  ({ trialCSV } = await import("../../web/router-trials.mjs"));
});

const asOf = 1700000000000;
const map = (value) => ({ coinbase: value, kraken: value, bitstamp: value, bitfinex: value });
const open = (asks, seen) => ({ state: "open", seen, book: { received: seen, bids: [[99, 2]], asks } });
function example() {
  const source = {
    coinbase: open(
      [
        [100, 1],
        [110, 1],
      ],
      asOf - 10,
    ),
    kraken: open([[102, 2]], asOf - 20),
    bitstamp: { state: "connecting", seen: null, book: null },
    bitfinex: open([[100, 5]], asOf),
  };
  const frame = quoteFrame(
    {
      asset: "ETH",
      quantity: 2,
      side: "buy",
      fees: { ...map(0), coinbase: 2.55 },
      enabled: ["coinbase", "kraken", "bitstamp"],
    },
    source,
    asOf,
  );
  const arrivals = { ...frame.snapshot, coinbase: open([[105, 2]], asOf + 250) };
  const delays = { ...map(0), coinbase: 250, kraken: 500 };
  return { frame, delays, arrivals, elapsedMs: 505, outcome: evaluateExecution(frame, arrivals) };
}

test("replays repeated decisions, signed losses and missing fills with byte-identical CSV", () => {
  const trial = example();
  const missing = example();
  delete missing.elapsedMs;
  missing.arrivals.coinbase = { state: "offline", seen: asOf, book: null };
  missing.outcome = evaluateExecution(missing.frame, missing.arrivals);
  trial.frame.private = "/home/example";
  const text = executionReceipt([trial, missing]);
  assert.doesNotMatch(text, /private|home|outcome|levels/);
  const replayed = verifyReceipt(JSON.stringify(JSON.parse(text), null, 2));
  assert.equal(trialCSV(replayed), trialCSV([trial, missing]));
  assert.equal(replayed[0].outcome.savings, -3.026775);
  assert.equal(replayed[0].frame.snapshot.bitfinex.state, "excluded");
  assert.equal(replayed[1].outcome.status, "unavailable");
  assert.equal(replayed[1].elapsedMs, undefined);
});

test("only the original observation may carry a pre-decision timestamp into a mixed-delay arrival", () => {
  const trial = example();
  delete trial.elapsedMs;
  trial.arrivals.coinbase = open([[105, 2]], asOf);
  trial.arrivals.kraken = structuredClone(trial.frame.snapshot.kraken);
  const text = executionReceipt([trial]);
  const [verified] = verifyReceipt(text);
  assert.equal(verified.arrivals.coinbase.seen, asOf);
  assert.equal(verified.arrivals.kraken.seen, asOf - 20);
  assert.equal(trialCSV([verified]), trialCSV([trial]));

  for (const seen of [asOf - 10, asOf - 1]) {
    trial.arrivals.coinbase = open([[105, 2]], seen);
    assert.throws(() => executionReceipt([trial]), /locked observation/);
    const doc = JSON.parse(text);
    doc.trials[0].arrivals.coinbase = trial.arrivals.coinbase;
    assert.throws(() => verifyReceipt(JSON.stringify(doc)), /locked observation/);
  }
});

test("the seven horizons share a decision and a timer, with no post-cutoff quotes", () => {
  const { frame } = example();
  const trials = horizons.map((ms) => {
    const arrivals = { ...frame.snapshot };
    if (ms >= 250) arrivals.coinbase = open([[105, 2]], asOf + 250);
    return { frame, arrivals, delays: map(ms), elapsedMs: 2025, outcome: evaluateExecution(frame, arrivals) };
  });
  const replayed = verifyReceipt(executionReceipt(trials));
  assert.equal(trialCSV(replayed), trialCSV(trials));
  assert.ok(replayed[0].outcome.savings > 0);
  assert.ok(replayed.at(-1).outcome.savings < 0);
  assert.throws(() => executionReceipt(trials.slice(1)), /elapsed/);
  trials[3].elapsedMs++;
  assert.throws(() => executionReceipt(trials), /horizon decision/);
  trials[3].elapsedMs--;
  trials[3].arrivals.coinbase = open([[105, 2]], asOf + 251);
  assert.throws(() => executionReceipt(trials), /observation time/);
});

test("neither supplied output nor accidental changes to unused depth pass verification", () => {
  const trial = example();
  const doc = JSON.parse(executionReceipt([trial]));
  doc.expectedCSV = doc.expectedCSV.replace("-3.026775", "900");
  assert.throws(() => verifyReceipt(JSON.stringify(doc)), /CSV/);
  trial.outcome.savings = 900;
  assert.throws(() => executionReceipt([trial]), /CSV/);
  const edited = JSON.parse(executionReceipt([example()]));
  edited.trials[0].snapshot.coinbase.book.bids[0][1]++;
  edited.trials[0].arrivals.coinbase.book.bids[0][1]++;
  assert.throws(() => verifyReceipt(JSON.stringify(edited)), /checksum/);
});

test("rejects unsafe or impossible records before evaluating saved numbers", () => {
  const text = executionReceipt([example()]);
  for (const alter of [
    (r) => (r.side = "=1"),
    (r) => (r.asset = "BTC-USD"),
    (r) => (r.quantity = [1, 2]),
    (r) => (r.quantity = 1e-9),
    (r) => (r.quantity = 1e10),
    (r) => (r.fees.kraken = 0.001),
    (r) => (r.delays.coinbase = 5001),
    (r) => (r.elapsedMs = 601),
    (r) => (r.arrivals.bitstamp.state = "live"),
    (r) => delete r.arrivals.coinbase,
    (r) => (r.snapshot.extra = {}),
    (r) => (r.snapshot.coinbase.seen = null),
    (r) => (r.snapshot.coinbase = open([[100, 1]], asOf - 10000)),
    (r) => r.arrivals.coinbase.seen++,
    (r) => r.arrivals.coinbase.book.received++,
    (r) => r.arrivals.kraken.book.asks[0][1]++,
    (r) => (r.arrivals.bitfinex = open([[100, 1]], asOf)),
    (r) => (r.arrivals.coinbase.book.asks = Array.from({ length: 26 }, (_, i) => [101 + i, 1])),
    (r) =>
      (r.arrivals.coinbase.book.asks = [
        [100, 1],
        [99, 2],
      ]),
    (r) => (r.arrivals.coinbase.book.asks[0][1] = null),
    (r) => (r.arrivals.coinbase.book.bids = [[106, 1]]),
    (r) => r.arrivals.coinbase.book.bids[0].push("private"),
  ]) {
    const doc = JSON.parse(text);
    alter(doc.trials[0]);
    assert.throws(
      () => verifyReceipt(JSON.stringify(doc)),
      (err) => !/checksum/.test(err.message),
      String(alter),
    );
  }
  for (const input of ["{", "null", " ".repeat(MAX_RECEIPT_BYTES + 1), '{"__proto__":{}}'])
    assert.throws(() => verifyReceipt(input));
  assert.throws(() => executionReceipt([]));
  assert.throws(() => executionReceipt(Array(31).fill(example())));
  assert.equal(verifyReceipt(executionReceipt(Array(30).fill(example()))).length, 30);
});

test("local checker emits only recalculated CSV on request, and none on verification failure", (t) => {
  const folder = mkdtempSync(join(tmpdir(), "flux-receipt-"));
  const file = join(folder, "example.json");
  const trial = example();
  writeFileSync(file, executionReceipt([trial]));
  t.after(() => {
    unlinkSync(file);
    rmdirSync(folder);
  });
  const run = (...args) =>
    spawnSync(process.execPath, [join(__dirname, "../../scripts/verify_execution.mjs"), file, ...args], {
      encoding: "utf8",
    });
  const summary = run();
  assert.equal(summary.status, 0);
  assert.match(summary.stdout, /1 complete, 0 no baseline/);
  assert.match(summary.stdout, /unauthenticated/);
  assert.equal(run("--csv").stdout, trialCSV([trial]));
  writeFileSync(file, '{"untrusted":"=bad"}');
  const failed = run("--csv");
  assert.equal(failed.status, 1);
  assert.equal(failed.stdout, "");
  assert.doesNotMatch(failed.stderr, /untrusted|=bad/);
});
