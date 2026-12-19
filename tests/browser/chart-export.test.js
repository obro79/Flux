"use strict";
const test = require("node:test");
const assert = require("node:assert/strict");

let chartCSV;
test.before(async () => {
  ({ chartCSV } = await import("../../web/chart-export.mjs"));
});

const market = { venue: "kraken", asset: "DOGE", minutes: 5 };
const first = { time: 0, open: 0.00000001, high: 2, low: 0.00000001, close: 1, volume: 0 };
const last = { ...first, time: 900000, close: 1.000000001, partial: true, volume: 3.25 };
const base =
  "exchange,product_id,timestamp,interval_minutes,chart_style,replay,partial,open,high,low,close,volume";

test("exports raw OHLCV in UTC with gaps, round-trip decimals and no disabled overlays", () => {
  const bars = Object.freeze([last, first]);
  const csv = chartCSV({ ...market, bars, kind: "area", points: [{ ema: 5 }], spreads: [{ coinbase: 1 }] });
  assert.equal(
    csv,
    [
      base,
      "kraken,DOGE-USD,1970-01-01T00:00:00.000Z,5,area,false,false,0.00000001,2,0.00000001,1,0",
      "kraken,DOGE-USD,1970-01-01T00:15:00.000Z,5,area,false,true,0.00000001,2,0.00000001,1.000000001,3.25",
      "",
    ].join("\r\n"),
  );
  assert.equal(chartCSV({ ...market, bars: [], enabled: new Set(["volume"]) }), base + "\r\n");
});

test("preserves warmed-up studies and replay metadata, with distinct Heikin Ashi columns", () => {
  const options = {
    ...market,
    kind: "heikin",
    replay: true,
    bars: [last, first],
    displayBars: [
      { open: 4, high: 5, low: 2, close: 3 },
      { open: 6, high: 7, low: 4, close: 5 },
    ],
    periods: { ema: 9, bands: 8, deviation: 1.5, macdFast: 5, macdSlow: 8, macdSignal: 3 },
    points: [
      {
        ema: 1,
        sma: 2,
        middle: 3,
        upper: 4,
        lower: 2,
        vwap: 2.5,
        rsi: 80,
        macd: -1e-8,
        signal: 0,
        histogram: -1e-8,
        atr: 0.25,
      },
      { ema: 0.9, sma: NaN, rsi: Infinity, atr: null },
    ],
    enabled: new Set(["macd", "sma", "vwap", "volume", "rsi", "ema", "bands", "atr"]),
  };
  const csv = chartCSV(options);
  const [header, early, late] = csv.split("\r\n");
  assert.equal(
    header,
    base +
      ",heikin_open,heikin_high,heikin_low,heikin_close,ema_9,sma_20," +
      "bands_middle_8_1.5,bands_upper_8_1.5,bands_lower_8_1.5,vwap,rsi_14,macd_5_8_3," +
      "macd_signal_5_8_3,macd_histogram_5_8_3,atr_14",
  );
  assert.equal(early.split(",").length, header.split(",").length);
  assert(early.endsWith(",1,0,6,7,4,5,0.9,,,,,,,,,,"));
  assert(late.includes(",heikin,true,true,"));
  assert(late.endsWith(",1.000000001,3.25,4,5,2,3,1,2,3,4,2,2.5,80,-0.00000001,0,-0.00000001,0.25"));
  assert.equal(chartCSV({ ...options, enabled: new Set([...options.enabled].reverse()) }), csv);
});

test("peer spreads stay aligned with real candles and leave missing measurements blank", () => {
  const csv = chartCSV({
    ...market,
    bars: [last, first],
    enabled: new Set(["spread"]),
    spreads: [null, { kraken: 999, coinbase: -0.02, bitstamp: null, bitfinex: 0 }],
  });
  const [header, early, late] = csv.split("\r\n");
  assert.equal(header, base + ",spread_coinbase_bps,spread_bitstamp_bps,spread_bitfinex_bps");
  assert(early.endsWith(",-0.02,,0"));
  assert(late.endsWith(",,,"));
});

test("rejects invalid metadata before it can become a spreadsheet cell", () => {
  for (const invalid of [
    { venue: "=1+2" },
    { asset: "DOGE,USD" },
    { kind: "price\nextra" },
    { minutes: -1 },
    { bars: [{ ...first, time: NaN }] },
    { enabled: new Set(["ema"]), periods: { ema: "5,other" } },
  ])
    assert.throws(() => chartCSV({ ...market, bars: [first], ...invalid }), /Invalid/);
});

test("VWAP exports the exact anchor even outside the visible slice and leaves missing cells blank", () => {
  const options = {
    ...market,
    bars: [first, last],
    enabled: new Set(["vwap"]),
    points: [{}, { vwap: 1.25 }],
  };
  const [header, early, late] = chartCSV({ ...options, vwapStart: last.time }).split("\r\n");
  assert.equal(header, base + ",vwap_from_900000");
  assert.ok(early.endsWith(","));
  assert.ok(late.endsWith(",1.25"));
  const slice = { ...options, bars: [last], points: [options.points[1]], vwapStart: 0 };
  assert.equal(chartCSV(slice).split("\r\n")[0], base + ",vwap_from_0");
  assert.equal(chartCSV({ ...slice, enabled: new Set() }).split("\r\n")[0], base);
  for (const vwapStart of [-1, NaN, 0.5, "0,other"]) {
    assert.throws(() => chartCSV({ ...options, vwapStart }), /Invalid candle timestamp/);
  }
});
