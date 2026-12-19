"use strict";
const test = require("node:test");
const assert = require("node:assert/strict");

let impactCSV;
test.before(async () => {
  ({ impactCSV } = await import("../../web/impact-csv.mjs"));
});

function snapshot() {
  return {
    venue: "kraken",
    asset: "ETH",
    received: 1234,
    quantity: 2,
    result: {
      buy: {
        best: 100,
        filled: 2,
        remaining: 0,
        notional: 202,
        vwap: 101,
        impactBps: 100,
        complete: true,
        levels: [
          { price: 100, available: 1, taken: 1, cumulative: 1, subtotal: 100 },
          { price: 102, available: 3, taken: 1, cumulative: 2, subtotal: 102 },
        ],
      },
      sell: {
        best: 99,
        filled: 0.5,
        remaining: 1.5,
        notional: 49.5,
        vwap: 99,
        impactBps: 0,
        complete: false,
        levels: [{ price: 99, available: 0.5, taken: 0.5, cumulative: 0.5, subtotal: 49.5 }],
      },
    },
  };
}

test("simulated fills repeat the side totals and preserve the consumed level order", () => {
  const input = snapshot();
  const expected = [
    "kind,exchange,product_id,received_at_utc,side,book_side,requested_base,status,filled_base,remaining_base,notional_usd,best_usd,vwap_usd,impact_bps,level,price_usd,available_base,taken_base,cumulative_base,subtotal_usd",
    "simulated,kraken,ETH-USD,1970-01-01T00:00:01.234Z,buy,asks,2,complete,2,0,202,100,101,100,1,100,1,1,1,100",
    "simulated,kraken,ETH-USD,1970-01-01T00:00:01.234Z,buy,asks,2,complete,2,0,202,100,101,100,2,102,3,1,2,102",
    "simulated,kraken,ETH-USD,1970-01-01T00:00:01.234Z,sell,bids,2,partial,0.5,1.5,49.5,99,99,0,1,99,0.5,0.5,0.5,49.5",
    "",
  ].join("\r\n");
  assert.equal(impactCSV(input), expected);
  assert.equal(impactCSV(input), expected);
  assert.deepEqual(input, snapshot());
});

test("raw values retain round-trip precision without exponent or locale formatting", () => {
  const input = snapshot();
  input.result.buy.impactBps = 1.23456789e-8;
  input.result.buy.levels[0].available = 1.25e21;
  input.result.buy.levels[1].available = 1234.567891234567;
  const rows = impactCSV(input)
    .split("\r\n")
    .map((row) => row.split(","));
  assert.equal(rows[1][13], "0.0000000123456789");
  assert.equal(rows[1][16], "1250000000000000000000");
  assert.equal(rows[2][16], "1234.567891234567");
});

test("rejects untrusted identifiers, formula strings and invalid numbers", () => {
  const input = snapshot();
  for (const venue of ["=1", "constructor", "Kraken", "kraken,=1"])
    assert.throws(() => impactCSV({ ...input, venue }));
  for (const asset of ["@BTC", "btc", "BTC\n=1"]) assert.throws(() => impactCSV({ ...input, asset }));
  for (const received of [-1, 0.5, Date.UTC(10000, 0, 1), "+1"])
    assert.throws(() => impactCSV({ ...input, received }));
  for (const quantity of [0, -1, Infinity, NaN, "1", "\t=1"]) {
    assert.throws(() => impactCSV({ ...input, quantity }));
    input.result.sell.levels[0].taken = quantity;
    assert.throws(() => impactCSV(input));
    input.result.sell.levels[0].taken = 0.5;
  }
  input.result.buy.vwap = "-1+1";
  assert.throws(() => impactCSV(input));
});

test("requires bounded visible depth and consistent completion status", () => {
  const input = snapshot();
  const { sell } = input.result;
  sell.complete = true;
  assert.throws(() => impactCSV(input), /status/);
  sell.complete = false;
  sell.levels = Array(26).fill(sell.levels[0]);
  assert.throws(() => impactCSV(input), /levels/);
  sell.levels = [];
  assert.throws(() => impactCSV(input), /levels/);
});

test("exports all 25 visible levels per side from a market impact calculation", async () => {
  const { marketImpact } = await import("../../web/impact.mjs");
  const book = {
    asks: Array.from({ length: 25 }, (_, i) => [101 + i, 0.1]),
    bids: Array.from({ length: 25 }, (_, i) => [99 - i, 0.1]),
  };
  const quantity = 2.5;
  const result = marketImpact(book, quantity);
  const rows = impactCSV({ ...snapshot(), quantity, result })
    .trimEnd()
    .split("\r\n");
  assert.equal(rows.length, 51);
  assert.match(rows[25], /,buy,asks,2.5,complete,.*?,25,125,0.1,0.1,2.5,12.5$/);
  assert.match(rows[50], /,sell,bids,2.5,complete,.*?,25,75,0.1,0.1,2.5,7.5$/);
});

test("the simulator reproduces four published snapshots from price and availability alone", async () => {
  const { readFile } = require("node:fs/promises");
  const { join } = require("node:path");
  const { marketImpact } = await import("../../web/impact.mjs");
  const markets = ["coinbase-btc", "kraken-doge", "bitstamp-eth", "bitfinex-sol"];
  for (const market of markets) {
    const path = join(__dirname, "../../docs/results/impact-" + market + ".csv");
    const csv = (await readFile(path, "utf8")).replaceAll("\r\n", "\n");
    const [header, ...lines] = csv.trimEnd().split("\n");
    const keys = header.split(",");
    const book = { asks: [], bids: [] };
    for (const line of lines) {
      const values = line.split(",");
      const get = (name) => values[keys.indexOf(name)];
      book[get("book_side")].push([Number(get("price_usd")), Number(get("available_base"))]);
    }
    const [venue, base] = market.split("-");
    const first = lines[0].split(",");
    const received = Date.parse(first[keys.indexOf("received_at_utc")]);
    const quantity = Number(first[keys.indexOf("requested_base")]);
    const result = marketImpact(book, quantity);
    const exportText = impactCSV({ venue, asset: base.toUpperCase(), received, quantity, result });
    assert.equal(exportText.replaceAll("\r\n", "\n"), csv, market);
  }
});
