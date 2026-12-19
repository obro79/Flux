"use strict";

const test = require("node:test");
const assert = require("node:assert/strict");
const { readFileSync } = require("node:fs");
const { join } = require("node:path");
const { read, candles, compare } = require("../../services/replay/compare.js");
const tape = require("../../services/replay/tape.js");

const header = "exchange,product_id,timestamp,open,high,low,close,volume";
const line = "coinbase,BTC-USD,2026-01-01T11:00:00-01:00,99,102,99,102,3";
const first = {
  exchange: "coinbase",
  product_id: "BTC-USD",
  timestamp: "2026-01-01T12:00:00.000Z",
  open: 99,
  high: 102,
  low: 99,
  close: 102,
  volume: 3,
};

test("normalizes minute keys and preserves optional values only where supplied", () => {
  const text = header + ",trades,vwap\n" + line + ",2,101\n" + line.replace("BTC", "ETH") + ",,";
  assert.deepEqual(read(text), [
    { ...first, trades: 2, vwap: 101 },
    { ...first, product_id: "ETH-USD" },
  ]);
  assert.deepEqual(read("note," + header + '\n"quoted, field",' + line), [first]);
  assert.throws(() => read(header), /no reference candles/);
});

test("reports the physical row for duplicate UTC keys and invalid candle data", () => {
  const alias = line.replace("11:00:00-01:00", "12:00:00Z");
  assert.throws(() => read([header, line, alias].join("\n")), /row 3: duplicate/);
  assert.throws(() => read(header.replace("volume", "size")), /missing.*volume/);
  for (const invalid of [
    line + ",extra",
    line.slice(0, -2),
    line.replace("coinbase", ""),
    line.replace("BTC", "B TC"),
    alias.replace("00Z", "00"),
    alias.replace("00Z", "01Z"),
    alias.replace("00Z", "00.0000001Z"),
    line.replace("99", "NaN"),
    line.replace("99", "1e999"),
    line.slice(0, -1) + "0",
  ])
    assert.throws(() => read(header + "\n" + invalid), /row 2/, invalid);
  for (const invalid of ["0,100", "2e1,100", "1.2,100", "9007199254740992,100", "1,Infinity", "1,-2"]) {
    assert.throws(() => read(header + ",trades,vwap\n" + line + "," + invalid), /row 2/);
  }
});

test("extracts the final snapshot of interleaved minutes across markets", () => {
  const text = readFileSync(join(__dirname, "../../examples/trades.csv"), "utf8");
  const markets = tape.read(text);
  markets.push({ ...markets[0], exchange: "kraken" });
  const result = candles(markets);
  assert.equal(result.length, 4);
  assert.deepEqual(result[0], { ...first, trades: 2, vwap: 101 });
  assert.deepEqual(result[1], { ...result[0], exchange: "kraken" });
  assert.equal(result[2].timestamp, "2026-01-01T12:01:00.000Z");
  assert.equal(result[2].volume, 1);
  assert.equal(result[3].exchange, "kraken");
});

test("joins the union of keys in timestamp then market order without mutating inputs", () => {
  const later = { ...first, timestamp: "2026-01-01T12:01:00.000Z" };
  const other = { ...first, exchange: "kraken" };
  const changed = { ...first, volume: 4, high: 103 };
  const actual = Object.freeze([later, changed]);
  const reference = Object.freeze([other, first]);
  const rows = compare(actual, reference);
  assert.deepEqual(
    rows.map((r) => r.status),
    ["changed", "missing", "extra"],
  );
  assert.deepEqual(
    rows.map((r) => r.fields),
    [["high", "volume"], [], []],
  );
  assert.equal(rows[0].actual, changed);
  assert.equal(rows[0].reference, first);
  assert.equal(rows[1].actual, null);
  assert.equal(rows[2].reference, null);
  assert.deepEqual(compare([], []), []);
});

test("applies float precision floors, reference-based bps and exact trade counts", () => {
  const actual = { ...first, trades: 2, vwap: 101, open: first.open + 1e-9, volume: 1e-11 };
  const expected = { ...first, volume: 1.01e-11 };
  assert.equal(compare([actual], [expected])[0].status, "match");
  const reference = { ...first, open: 100, trades: 1, vwap: 100 };
  const moved = { ...first, open: 101.001, trades: 2, vwap: 101 };
  assert.deepEqual(compare([moved], [reference], 100)[0].fields, ["open", "trades"]);
  assert.deepEqual(compare([first], [reference], 100)[0].fields, ["trades", "vwap"]);
  for (const invalid of [NaN, -1, Infinity]) assert.throws(() => compare([], [], invalid), /Tolerance/);
});

test("includes both edges of a one-basis-point interval despite decimal rounding", () => {
  const reference = { ...first, open: 100, close: 100 };
  const boundary = { ...first, open: 99.99, close: 100.01 };
  assert.equal(compare([boundary], [reference], 1)[0].status, "match");
  assert.deepEqual(compare([boundary], [reference], 0.999)[0].fields, ["open", "close"]);
});

test("exact mode removes both floating-point floors without changing default comparisons", () => {
  const actual = [{ ...first, volume: 1e-13, open: first.open + 1e-9 }];
  const reference = [{ ...first, volume: 1e-12 }];
  assert.equal(compare(actual, reference)[0].status, "match");
  const [row] = compare(actual, reference, 0, { exact: true });
  assert.equal(row.status, "changed");
  assert.deepEqual(row.fields, ["open", "volume"]);
  assert.throws(() => compare(actual, reference, 0.01, { exact: true }), /zero basis points/);
});

test("exact mode compares parsed numbers and checks only supplied optional fields", () => {
  const actual = [{ ...first, trades: 2, vwap: 101 }];
  const reference = read(header + "\n" + line + ".000");
  assert.equal(compare(actual, reference, 0, { exact: true })[0].status, "match");
  const counted = read(header + ",trades,vwap\n" + line + ",3,101.000000001");
  assert.deepEqual(compare(actual, counted)[0].fields, ["trades"]);
  assert.deepEqual(compare(actual, counted, 0, { exact: true })[0].fields, ["trades", "vwap"]);
});
