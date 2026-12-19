"use strict";
const test = require("node:test");
const { readFileSync } = require("node:fs");
const { join } = require("node:path");
const assert = require("node:assert/strict");

let routerCSV, routeImpact;
test.before(async () => {
  ({ routerCSV } = await import("../../web/router-csv.mjs"));
  ({ routeImpact } = await import("../../web/router.mjs"));
});

function fixture(side = "buy", quantity = 2) {
  const fees = { coinbase: 100, bitstamp: 17 };
  const books = {
    coinbase: {
      asks: [
        [100, 1],
        [110, 3],
      ],
      bids: [[98, 1]],
      received: 1000,
    },
    kraken: { asks: [[102, 2]], bids: [[97, 1]], received: 1234 },
  };
  const snapshot = {
    bitfinex: { state: "connecting", book: null, seen: 0 },
    bitstamp: { state: "stale", book: null, seen: 500 },
    kraken: { state: "open", book: books.kraken, seen: 1234 },
    coinbase: { state: "open", book: books.coinbase, seen: 1500 },
  };
  const result = routeImpact(books, quantity, side, fees);
  return { asset: "ETH", asOf: 2000, fees, quantity, side, snapshot, result };
}

const header =
  "kind,row_type,as_of_utc,product_id,side,requested_base,baseline_exchange,savings_usd,savings_bps," +
  "exchange,state,changed_at_utc,seen_at_utc,fee_bps,allocated_base," +
  "status,filled_base,remaining_base,best_usd,notional_usd,vwap_usd,impact_bps,fee_usd,net_usd,net_vwap_usd," +
  "step,level,price_usd,available_base,taken_base,cumulative_base,subtotal_usd,level_fee_usd,level_net_usd";

function parse(csv) {
  assert.ok(csv.endsWith("\r\n"));
  const [first, ...lines] = csv.slice(0, -2).split("\r\n");
  assert.equal(first, header);
  const names = first.split(",");
  return lines.map((line) => {
    const values = line.split(",");
    assert.equal(values.length, names.length);
    return Object.fromEntries(names.map((key, i) => [key, values[i]]));
  });
}

test("exports route totals, all four venues and the ordered simulated fills", () => {
  const input = fixture();
  const csv = routerCSV(input);
  assert.equal(routerCSV(input), csv);
  assert.deepEqual(input, fixture());
  const rows = parse(csv);
  assert.deepEqual(
    rows.map((row) => row.row_type),
    ["route", "venue", "venue", "venue", "venue", "fill", "fill"],
  );
  for (const row of rows) {
    assert.equal(row.kind, "simulated");
    assert.equal(row.as_of_utc, "1970-01-01T00:00:02.000Z");
    assert.equal(row.product_id, "ETH-USD");
    assert.equal(row.side, "buy");
    assert.equal(row.requested_base, "2");
    assert.equal(row.baseline_exchange, "kraken");
    assert.equal(row.savings_usd, "1");
    assert.equal(row.savings_bps, "49.01960784313726");
  }
  const [route, coinbase, kraken, stale, missing, first, second] = rows;
  assert.deepEqual(
    rows.slice(1, 5).map((row) => [row.exchange, row.state, row.allocated_base, row.fee_bps, row.net_usd]),
    [
      ["coinbase", "open", "1", "100", "212.1"],
      ["kraken", "open", "1", "0", "204"],
      ["bitstamp", "stale", "0", "17", ""],
      ["bitfinex", "connecting", "0", "0", ""],
    ],
  );
  assert.equal(coinbase.changed_at_utc, "1970-01-01T00:00:01.000Z");
  assert.equal(coinbase.seen_at_utc, "1970-01-01T00:00:01.500Z");
  assert.equal(stale.seen_at_utc, "1970-01-01T00:00:00.500Z");
  assert.equal(stale.changed_at_utc, "");
  assert.equal(missing.seen_at_utc, "");
  assert.equal(kraken.impact_bps, "0");
  assert.equal(route.net_usd, "203");
  assert.equal(route.net_vwap_usd, "101.5");
  assert.equal(route.fee_usd, "1");
  assert.deepEqual(
    [first, second].map((row) => [
      row.exchange,
      row.step,
      row.level,
      row.price_usd,
      row.available_base,
      row.taken_base,
      row.cumulative_base,
      row.subtotal_usd,
      row.level_fee_usd,
      row.level_net_usd,
    ]),
    [
      ["coinbase", "1", "1", "100", "1", "1", "1", "100", "1", "101"],
      ["kraken", "2", "1", "102", "2", "1", "2", "102", "0", "102"],
    ],
  );
});

test("partial sells retain unfilled size and leave unavailable comparisons blank", () => {
  const [route] = parse(routerCSV(fixture("sell", 3)));
  assert.equal(route.status, "partial");
  assert.equal(route.filled_base, "2");
  assert.equal(route.remaining_base, "1");
  assert.equal(route.net_usd, "194.02");
  assert.equal(route.baseline_exchange, "");
  assert.equal(route.savings_usd, "");
  assert.equal(route.savings_bps, "");
});

test("retains tiny quantities and distinguishes zero savings from a missing comparator", () => {
  const input = fixture("buy", 1e-8);
  const [route] = parse(routerCSV(input));
  assert.equal(route.requested_base, "0.00000001");
  assert.equal(route.savings_usd, "0");
  input.snapshot.kraken = { state: "offline", book: null, seen: null };
  input.result = routeImpact(
    { coinbase: input.snapshot.coinbase.book },
    input.quantity,
    input.side,
    input.fees,
  );
  const [single] = parse(routerCSV(input));
  assert.equal(single.baseline_exchange, "coinbase");
  assert.equal(single.savings_usd, "");
});

test("rejects unsafe cells, out-of-range inputs and excessive depth", () => {
  for (const alter of [
    (x) => (x.asset = "=1"),
    (x) => (x.side = "\t+buy"),
    (x) => (x.quantity = "1"),
    (x) => (x.asOf = Date.UTC(10000, 0, 1)),
    (x) => (x.snapshot.kraken.seen = -1),
    (x) => (x.snapshot.bitstamp.state = "@offline"),
    (x) => (x.fees.bitstamp = 1001),
    (x) => (x.fees.kraken = 0.001),
    (x) => (x.fees.coinbase = "100"),
    (x) => (x.result.baseline = "__proto__"),
    (x) => (x.result.savings = Infinity),
    (x) => (x.result.allocations.kraken = "=1"),
    (x) => (x.result.singles.coinbase.net = NaN),
    (x) => (x.result.route.levels[0].venue = "kraken,=1"),
    (x) => (x.result.route.levels[0].fee = "-1+1"),
    (x) => (x.result.route.levels[0].level = 26),
    (x) => (x.result.route.levels.length = 101),
  ]) {
    const input = fixture();
    alter(input);
    assert.throws(() => routerCSV(input), Error, String(alter));
  }
});

test("reproduces every row of the public BTC snapshot across both sides and three sizes", () => {
  const capture = require("../../docs/results/router-books.json");
  const books = Object.fromEntries(
    Object.entries(capture.snapshot).map(([venue, entry]) => [venue, entry.book]),
  );
  for (const [sample, side, quantity] of [
    ["small", "buy", 1],
    ["buy", "buy", 21.15623353],
    ["sell", "sell", 20.09842185],
  ]) {
    const result = routeImpact(books, quantity, side, capture.fees);
    const expected = readFileSync(join(__dirname, "../../docs/results", "router-" + sample + ".csv"), "utf8");
    const actual = routerCSV({ ...capture, side, quantity, result });
    assert.equal(actual.replaceAll("\r\n", "\n"), expected.replaceAll("\r\n", "\n"), sample);
  }
});

test("fractional fee rates and USD charges round-trip on both venue and fill rows", () => {
  const input = fixture();
  input.fees.coinbase = 0.29;
  const { coinbase, kraken } = input.snapshot;
  input.result = routeImpact({ coinbase: coinbase.book, kraken: kraken.book }, 2, "buy", input.fees);
  const rows = parse(routerCSV(input));
  assert.equal(rows[1].fee_bps, "0.29");
  assert.equal(rows[5].fee_bps, "0.29");
  assert.equal(rows[5].level_fee_usd, "0.0029");
  assert.equal(rows[0].net_usd, "202.0029");
  assert.equal(rows[0].savings_usd, "1.9971");
});

test("an excluded venue exports its state without live depth or simulated fills", () => {
  const input = fixture();
  input.snapshot.bitstamp = { state: "excluded", book: null, seen: null };
  const row = parse(routerCSV(input))[3];
  assert.equal(row.state, "excluded");
  assert.equal(row.allocated_base, "0");
  assert.equal(row.net_usd, "");
  input.snapshot.coinbase.state = "excluded";
  assert.throws(() => routerCSV(input), /Invalid venue state/);
});
