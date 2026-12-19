"use strict";
const test = require("node:test");
const assert = require("node:assert/strict");

let telemetryCSV;
test.before(async () => {
  ({ telemetryCSV } = await import("../../web/pipeline-export.mjs"));
});

const header =
  "sampled_at_utc,coinbase_published_batches,kraken_published_batches,bitstamp_published_batches," +
  "bitfinex_published_batches,candles_trades,candles_lag,quotes_trades,quotes_lag,indicators_trades,indicators_lag\n";

test("columns are fixed across reordered feeds, partial history and complete samples", () => {
  const history = {
    sampledAt: 0,
    feeds: [{ venue: "kraken", published: 0 }],
    workers: [{ role: "quotes", lag: 3 }],
  };
  const current = {
    sampledAt: 2345,
    feeds: [
      { venue: "bitfinex", published: 4 },
      { venue: "coinbase", published: 1 },
      { venue: "bitstamp", published: 3 },
      { venue: "kraken", published: 2 },
    ],
    workers: [
      { role: "quotes", trades: 7, lag: 8 },
      { role: "indicators", trades: 9, lag: 0 },
      { role: "candles", trades: 5, lag: 6 },
    ],
  };
  assert.equal(telemetryCSV([]), header);
  assert.equal(
    telemetryCSV([history, current]),
    header + "1970-01-01T00:00:00.000Z,,0,,,,,,3,,\n1970-01-01T00:00:02.345Z,1,2,3,4,5,6,7,8,9,0\n",
  );
});

test("unreachable services leave blank cells while healthy zeros remain", () => {
  const sample = {
    sampledAt: 1,
    ingestionUp: false,
    feeds: [{ venue: "coinbase", published: 0 }],
    workers: [
      { role: "candles", up: false, trades: 0, lag: 0 },
      { role: "quotes", up: true, trades: 0, lag: null },
    ],
  };
  assert.equal(telemetryCSV([sample]), header + "1970-01-01T00:00:00.001Z,,,,,,,0,,,\n");
});

test("never embed free text, formulas, invalid dates or invalid counters", () => {
  for (const value of ["=1+1", "+1", "@formula,\n", "0", null, NaN, Infinity, -1, 0.5, Number.MAX_VALUE]) {
    const sample = {
      sampledAt: value,
      feeds: [
        { venue: "coinbase", published: value },
        { venue: "=BAD", published: 5 },
      ],
      workers: [{ role: "quotes", trades: value, lag: value }],
    };
    assert.equal(telemetryCSV([sample]), header + ",,,,,,,,,,\n");
  }
});
