"use strict";
const test = require("node:test");
const assert = require("node:assert/strict");

let selectedFrame, quoteFrame, routerCSV;
test.before(async () => {
  ({ selectedFrame } = await import("../../web/router-guided.mjs"));
  ({ quoteFrame } = await import("../../web/router-experiment.mjs"));
  ({ routerCSV } = await import("../../web/router-csv.mjs"));
});

const open = (bids, asks) => ({ state: "open", book: { bids, asks, received: 900 }, seen: 950 });
function quote(side, quantity = 0.3) {
  const source = {
    coinbase: open(
      [
        [100, 0.1],
        [85, 1],
      ],
      [
        [101, 0.1],
        [115, 1],
      ],
    ),
    kraken: open(
      [
        [98, 0.1],
        [97, 0.2],
      ],
      [
        [103, 0.1],
        [104, 0.2],
      ],
    ),
  };
  const settings = {
    asset: "ETH",
    side,
    quantity,
    fees: { coinbase: 0, kraken: 2.55, bitstamp: 0, bitfinex: 0 },
    enabled: ["coinbase", "kraken"],
  };
  return quoteFrame(settings, source, 1000);
}

test("keeping a split returns the exact quoted frame", () => {
  const frame = quote("buy");
  assert.equal(selectedFrame(frame, { choice: "keep" }), frame);
  assert.throws(() => selectedFrame(frame, { choice: "unknown" }), /choice/);
});

for (const side of ["buy", "sell"]) {
  test(side + " selects the full fractional baseline and retains market-wide impact in the CSV", () => {
    const frame = quote(side);
    const original = structuredClone(frame);
    const single = frame.result.singles.kraken;
    assert.deepEqual(frame.result.allocations, { coinbase: 0.1, kraken: 0.2 });
    assert.ok(frame.result.savings > 0);

    const selected = selectedFrame(frame, { choice: "single" });
    const { result } = selected;
    assert.notEqual(selected, frame);
    assert.equal(selected.snapshot, frame.snapshot);
    assert.equal(result.singles, frame.result.singles);
    assert.equal(result.baseline, "kraken");
    assert.deepEqual(result.allocations, { kraken: 0.3 });
    assert.equal(result.savings, 0);
    assert.equal(result.savingsBps, 0);
    const best = side === "buy" ? 101 : 100;
    const impactBps = 80000 / (3 * best);
    assert.deepEqual(result.route, { ...single, best, impactBps });
    assert.notEqual(result.route.impactBps, single.impactBps);

    const [header, ...lines] = routerCSV(selected).trimEnd().split("\r\n");
    const keys = header.split(",");
    const rows = lines.map((line) => {
      const values = line.split(",");
      return Object.fromEntries(keys.map((key, i) => [key, values[i]]));
    });
    assert.equal(rows[0].impact_bps, String(impactBps));
    assert.equal(rows[0].net_usd, String(single.net));
    assert.ok(rows.every((row) => row.savings_usd === "0" && row.savings_bps === "0"));
    assert.equal(rows.find((row) => row.exchange === "coinbase").allocated_base, "0");
    const fills = rows.filter((row) => row.row_type === "fill");
    assert.deepEqual(
      fills.map((row) => [row.exchange, row.level, row.taken_base, row.cumulative_base]),
      [
        ["kraken", "1", "0.1", "0.1"],
        ["kraken", "2", "0.2", "0.3"],
      ],
    );
    assert.deepEqual(
      fills.map((row) => Number(row.level_fee_usd)),
      single.levels.map((row) => row.fee),
    );
    assert.deepEqual(frame, original);
  });
}

test("rejects a missing or incomplete baseline even when the split can fill", () => {
  const frame = quote("sell", 1.2);
  assert.equal(frame.result.route.complete, true);
  assert.equal(frame.result.baseline, null);
  assert.throws(() => selectedFrame(frame, { choice: "single" }), /baseline/);
  frame.result.baseline = "kraken";
  assert.throws(() => selectedFrame(frame, { choice: "single" }), /baseline/);
});

test("a missing baseline book cannot silently produce a different route", () => {
  const frame = quote("buy");
  frame.snapshot.kraken = { state: "offline", book: null, seen: null };
  assert.throws(() => selectedFrame(frame, { choice: "single" }), /baseline/);
});
