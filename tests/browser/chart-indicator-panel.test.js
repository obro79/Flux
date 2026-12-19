"use strict";
const { before, test } = require("node:test");
const assert = require("node:assert/strict");

let read, defaults;
before(async () => {
  const { indicatorSettings } = await import("../../web/chart-indicator-panel.mjs");
  ({ DEFAULT_PERIODS: defaults } = await import("../../web/chart-studies.mjs"));
  read = (query) => indicatorSettings(new URLSearchParams(query));
});

test("missing studies use volume, empty studies stay empty and only one lower pane is restored", () => {
  assert.deepEqual([...read("").enabled], ["volume"]);
  assert.deepEqual([...read("studies=").enabled], []);
  const settings = read("studies=spread,volume,rsi,ema,ema,unknown");
  assert.deepEqual([...settings.enabled], ["ema", "volume", "spread"]);
  const query = new URLSearchParams("asset=BTC&ema=8&studies=atr");
  settings.enabled.clear();
  settings.writeParams(query);
  assert.equal(query.toString(), "asset=BTC&studies=");
});

test("period edits round-trip, including nondefault MACD triples at the warm-up boundary", () => {
  const query = new URLSearchParams("studies=ema,sma,bands,vwap,volume,macd");
  const settings = read(query);
  Object.assign(settings.periods, {
    ema: 2,
    sma: 200,
    bands: 21,
    deviation: 2.5,
    rsi: 18,
    macdFast: 44,
    macdSlow: 200,
    macdSignal: 41,
    atr: 10,
  });
  settings.writeParams(query);
  assert.deepEqual(read(query).periods, settings.periods);
  assert.deepEqual(read(query).enabled, settings.enabled);
  Object.assign(settings.periods, defaults);
  settings.writeParams(query);
  assert.deepEqual([...query.keys()], ["studies"]);
});

test("malformed inputs and conflicting MACD windows cannot change unrelated settings", () => {
  for (const bad of [
    "ema=1",
    "ema=201",
    "sma=3.5",
    "sma=8&sma=9",
    "atr=1e2",
    "bands=-1",
    "deviation=10.1",
    "deviation=0.01",
    "deviation=Infinity",
    "deviation=0",
    "macdFast=25&macdSlow=25",
    "macdSlow=200&macdSignal=42",
    "macdSignal=0",
  ]) {
    const settings = read("rsi=8&" + bad);
    assert.deepEqual(settings.periods, { ...defaults, rsi: 8 }, bad);
  }
  assert.equal(read("deviation=.1").periods.deviation, 0.1);
  assert.equal(read("macdSignal=1").periods.macdSignal, 1);
});

test("VWAP anchors round-trip at each candle interval and clearing keeps VWAP on", () => {
  for (const minutes of [1, 5, 15, 60]) {
    const start = Date.UTC(2026, 11, 18, 13) + minutes * 60_000;
    const settings = read("studies=ema&minutes=" + minutes);
    assert.equal(settings.vwapStart, null);
    assert.equal(settings.setVwapStart(start), true);
    assert.equal(settings.setVwapStart(start), false);
    assert.deepEqual([...settings.enabled], ["ema", "vwap"]);
    const query = new URLSearchParams();
    settings.writeParams(query);
    assert.equal(query.get("vwapStart"), String(start));
    assert.equal(read(query).vwapStart, start);
    settings.setVwapStart(null);
    settings.writeParams(query);
    assert.equal(settings.vwapStart, null);
    assert(!query.has("vwapStart"));
    assert(read(query).enabled.has("vwap"));
  }
});

test("VWAP ignores disabled, duplicate, misaligned and unsafe URL anchors", () => {
  for (const query of [
    "studies=volume&vwapStart=300000",
    "studies=vwap&vwapStart=300000&vwapStart=300000",
    "studies=vwap&minutes=60&vwapStart=900000",
    "studies=vwap&minutes=15&vwapStart=300000",
    "studies=vwap&minutes=7&vwapStart=420000",
    ...["", "60000", "300001", "-300000", "3e5", "300000.0", "9007200000000000"].map(
      (value) => "studies=vwap&vwapStart=" + value,
    ),
  ]) {
    const settings = read(query);
    assert.equal(settings.vwapStart, null, query);
    const out = new URLSearchParams(query);
    settings.writeParams(out);
    assert(!out.has("vwapStart"));
  }
  const empty = read("studies=");
  for (const value of [undefined, Infinity, NaN, -300000, 1.5, "300000", 60000]) {
    assert.equal(empty.setVwapStart(value), false);
    assert.equal(empty.enabled.size, 0);
  }
  empty.setVwapStart(null);
  assert.equal(empty.enabled.size, 0);
});

test("runtime anchoring uses the current candle interval after a chart change", async () => {
  const { indicatorSettings } = await import("../../web/chart-indicator-panel.mjs");
  let minutes = 60;
  const settings = indicatorSettings(new URLSearchParams("minutes=60"), () => minutes);
  assert.equal(settings.setVwapStart(60000), false);
  minutes = 1;
  settings.setVwapStart(60000);
  assert.equal(settings.vwapStart, 60000);
  const out = new URLSearchParams("minutes=1");
  settings.writeParams(out);
  assert.equal(read(out).vwapStart, 60000);
  settings.enabled.delete("vwap");
  settings.writeParams(out);
  assert(!out.has("vwapStart"));
});
