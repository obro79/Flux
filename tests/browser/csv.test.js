"use strict";

const test = require("node:test");
const assert = require("node:assert/strict");
const { parse, timestamp, positive, encode } = require("../../services/replay/csv.js");

test("reads quoted CSV with mixed newlines, BOM and physical line numbers", () => {
  const input = '\uFEFF"market", note \r\n BTC ," first,\r\n""second""\nthird "\rETH,\n\n"a",b';
  assert.deepEqual(parse(input, ["note", "market"]), {
    header: ["market", "note"],
    rows: [
      { row: 4, fields: ["BTC", 'first,\r\n"second"\nthird'] },
      { row: 5, fields: ["ETH", ""] },
      { row: 6, fields: [] },
      { row: 7, fields: ["a", "b"] },
    ],
  });
});

test("keeps short and long rows, final empty fields and header-only inputs", () => {
  assert.deepEqual(parse("a,b\nx\nx,y,").rows, [
    { row: 2, fields: ["x"] },
    { row: 3, fields: ["x", "y", ""] },
  ]);
  assert.deepEqual(parse("a,b\r\n").rows, []);
  assert.deepEqual(parse('a\n""').rows, [{ row: 2, fields: [""] }]);
});

test("rejects bad headers and malformed quotes", () => {
  assert.throws(() => parse(""), /header/);
  assert.throws(() => parse("a,b", ["b", "c", "d"]), /missing CSV columns: c, d/);
  for (const input of ["a,a ", "a,", 'a,""']) assert.throws(() => parse(input), /unique and nonempty/);
  for (const input of ['a\n"x"y', 'a\nx"y', 'a\n"x']) assert.throws(() => parse(input), /line 2/);
});

test("bounds data rows, record width, file and field size", () => {
  const full = "a\n" + "x\n".repeat(50_000);
  assert.equal(parse(full).rows.length, 50_000);
  assert.throws(() => parse(full + "x"), /50,000/);
  assert.throws(() => parse("a\n" + ",".repeat(256)), /columns/);
  assert.throws(() => parse("a\n" + "x".repeat(131_073)), /field too long/);
  assert.throws(() => parse("x".repeat(16 * 1024 * 1024 + 1)), /size limit/);
});

test("converts offsets across year boundaries and retains microseconds", () => {
  assert.equal(timestamp("2024-01-01T00:15:00.123456789+01:30", "time"), "2023-12-31T22:45:00.123456Z");
  assert.equal(timestamp("2024-02-29 23:30:00.1-0100", "time"), "2024-03-01T00:30:00.100000Z");
  assert.equal(timestamp("2026-01-01 12:00:00+00:00", "time"), "2026-01-01T12:00:00.000000Z");
  assert.equal(timestamp("0001-01-01T01:01:00Z", "time"), "0001-01-01T01:01:00.000000Z");
});

test("rejects impossible calendar dates, times, offsets and UTC overflow", () => {
  for (const value of [
    "2023-02-29T12:00:00Z",
    "2024-04-31T12:00:00Z",
    "2024-12-01T24:00:00Z",
    "2024-12-01T00:00:60Z",
    "2024-12-01T00:00:00",
    "2024-12-01T00:00:00+24:00",
    "2024-12-01T00:00:00-00:60",
    "0000-01-01T00:00:00Z",
    "0001-01-01T00:00:00+01:00",
    "9999-12-31T23:00:00-02:00",
  ])
    assert.throws(() => timestamp(value, "received_at"), /received_at/, value);
});

test("accepts only finite, strictly positive decimal values", () => {
  for (const value of ["1", "1.", "+.5", "1E-4", ".3e+5"])
    assert.equal(positive(value, "size"), Number(value));
  for (const value of [
    "",
    " ",
    "0",
    "-2",
    "0x10",
    "0b10",
    "1_2",
    "1e-999",
    "1e999",
    "NaN",
    "Infinity",
    "1,2",
  ]) {
    assert.throws(() => positive(value, "price"), /price/);
  }
});

test("encodes CRLF records, protects formulas and preserves signed numbers", () => {
  const rows = [
    ["name", "number", "notes"],
    ['a"b', -2, "c,d"],
    ["x\ny", 0, null],
  ];
  assert.equal(encode(rows), 'name,number,notes\r\n"a""b",-2,"c,d"\r\n"x\ny",0,\r\n');
  for (const input of ["=1+2", "  +1", "-2", "@example", "\t=1", "＝1"]) {
    assert.equal(encode([[input]]), "'" + input + "\r\n");
  }
  assert.equal(encode([]), "");
});
