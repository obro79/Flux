"use strict";
const test = require("node:test");
const assert = require("node:assert/strict");
const FluxTape = require("../../services/replay/tape.js");
const { inspect, preview } = require("../../services/replay/deadline.js");

const header = "exchange,product_id,trade_id,time,price,size,side,received_at\n";

test("one microsecond either side of the inclusive deadline changes the required whole seconds", () => {
  const markets = FluxTape.read(
    header +
      "x,A,a,2026-01-01T00:00:00Z,1,1,BUY,2026-01-01T00:01:04.999999Z\n" +
      "x,A,b,2026-01-01T00:00:01Z,2,1,BUY,2026-01-01T00:01:05Z\n" +
      "x,A,c,2026-01-01T00:00:02Z,3,1,BUY,2026-01-01T00:01:05.000001Z\n",
  );
  for (const [i, event] of markets[0].events.entries()) {
    const info = inspect(markets, event, 5);
    assert.equal(info.deadline, "2026-01-01T00:01:05.000Z");
    assert.equal(info.watermark, event.arrival);
    assert.equal(info.watermarkRow, event.row);
    assert.equal(info.firstRow, event.row);
    assert.equal(info.offsetMicros, i - 1);
    assert.equal(info.requiredGrace, i === 0 ? 5 : 6);
    assert.equal(preview(markets, event, 5).status, i === 0 ? "accepted" : "late");
  }
});

test("global watermark uses the earliest physical row on ties and ignores invalid and future rows", () => {
  const markets = FluxTape.read(
    header +
      "x,A,id,2026-01-01T00:00:20Z,0,1,BUY,2026-01-03T00:00:00Z\n" +
      "y,B,id,2026-01-01T00:00:10Z,5,1,BUY,2026-01-01T00:01:05.000003Z\n" +
      "x,A,other,2026-01-01T00:01:00Z,9,1,BUY,2026-01-01T00:01:05.000003Z\n" +
      "x,A,id,2026-01-01T00:00:20Z,2,1,BUY,2026-01-01T00:01:05.000Z\n" +
      "y,B,next,2026-01-02T00:00:00Z,3,1,BUY,\n",
  );
  const [invalid, , selected] = markets[0].events;
  assert.equal(inspect(markets, invalid, 5), null);
  const info = inspect(markets, selected, 5);
  assert.equal(info.watermarkRow, 3);
  assert.equal(info.watermark, "2026-01-01T00:01:05.000003Z");
  assert.equal(info.exchange, "y");
  assert.equal(info.product, "B");
  assert.equal(info.offsetMicros, 3);
  assert.equal(info.requiredGrace, 6);
  assert.equal(info.firstRow, 5);
  assert.equal(preview(markets, selected, 5).candle, null);
  assert.equal(preview(markets, selected, 6).candle.close, 2);
});

test("a late repeat becomes a duplicate without including later trades or changing the original tape", () => {
  const markets = FluxTape.read(
    header +
      "x,A,id,2025-12-31T23:59:59Z,1,1,BUY,\n" +
      "x,A,id,2026-01-01T00:00:10Z,10,2,SELL,\n" +
      "x,A,b,2026-01-01T00:00:12Z,16,1,BUY,\n" +
      "x,A,id,2026-01-01T00:00:10Z,10,2,SELL,2026-01-01T00:01:05Z\n" +
      "x,A,c,2026-01-01T00:00:15Z,99,9,BUY,2026-01-01T00:01:05Z\n",
  );
  const before = structuredClone(markets);
  const [, first, second, repeat] = markets[0].events;
  assert.equal(inspect(markets, first, 5).requiredGrace, 0);
  assert.equal(inspect(markets, repeat, 5).firstRow, 3);
  for (const [seconds, status] of [
    [5, "late"],
    [6, "duplicate"],
  ]) {
    const result = preview(markets, repeat, seconds);
    assert.equal(result.status, status);
    assert.deepEqual(result.candle, second.candle);
    assert.equal(result.candle.volume, 3);
  }
  assert.deepEqual(markets, before);
});

test("preview stops at the selected row even if replaying later rows would overflow", () => {
  const markets = FluxTape.read(
    header +
      "x,A,a,2026-01-01T00:00:01Z,10,1,BUY,\n" +
      "x,A,b,2026-01-01T00:00:02Z,1e308,1,BUY,2026-01-01T00:01:05Z\n" +
      "x,A,c,2026-01-01T00:00:03Z,1e308,1,BUY,2026-01-01T00:01:05Z\n",
  );
  assert.throws(() => FluxTape.replay(markets, 6), /overflow/);
  const first = markets[0].events[0];
  assert.deepEqual(preview(markets, first, 6).candle, first.candle);
});

test("required grace reports the true minimum even above the replay limit", () => {
  const markets = FluxTape.read(header + "x,A,a,2026-01-01T00:00:01Z,1,1,BUY,2026-01-02T00:01:00Z\n");
  const event = markets[0].events[0];
  const info = inspect(markets, event, 86400);
  assert.equal(info.deadline, "2026-01-02T00:01:00.000Z");
  assert.equal(info.offsetMicros, 0);
  assert.equal(info.requiredGrace, 86401);
  assert.equal(preview(markets, event, 86400).status, "late");
});

test("extending grace previews only the target candle, even when an unrelated candle would overflow", () => {
  const markets = FluxTape.read(
    header +
      "y,B,b,2026-01-01T00:00:20Z,1e308,1,BUY,2026-01-01T00:01:05Z\n" +
      "y,B,c,2026-01-01T00:00:21Z,1e308,1,BUY,2026-01-01T00:01:05Z\n" +
      "x,A,a,2026-01-01T00:00:01Z,10,1,BUY,2026-01-01T00:01:05Z\n",
  );
  assert.throws(() => FluxTape.replay(markets, 6), /overflow/);
  const selected = markets[1].events[0];
  const previewed = preview(markets, selected, 6);
  assert.equal(previewed.status, "accepted");
  assert.equal(previewed.candle.close, 10);
  assert.equal(previewed.candle.trades, 1);
});
