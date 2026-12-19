"use strict";
const test = require("node:test");
const assert = require("node:assert/strict");
const tape = require("../../services/replay/tape.js");
const { inspect, preview } = require("../../services/replay/deadline.js");

function fixture() {
  let seed = 71;
  const pick = (n) => {
    seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0;
    return Math.floor((seed / 2 ** 32) * n);
  };
  const lines = ["exchange,product_id,trade_id,time,price,size,side,received_at"];
  for (let minute = 0; minute < 5; minute++) {
    const iso = (ms) => new Date(Date.UTC(2026, 0, 1, 0, minute) + ms).toISOString();
    const add = (market, id, ms, price, arrival) =>
      lines.push([market, id, iso(ms), price, 1, "BUY", iso(arrival)].join(","));
    // Reuse the same ID across markets and minutes. A different venue seals this minute.
    add("x,A", 1, 0, 100, 8000);
    add("x,A", 2, 5000, 102, 9000);
    add("x,A", 1, 0, 100, 10000);
    add("x,A", 1, 0, 999, 11000);
    add("y,A", 1, 0, 0, 900000);
    for (let i = 0; i < 52; i++) {
      const ms = pick(60000);
      add(["x,A", "x,B", "y,A"][pick(3)], pick(12), ms, 90 + pick(25), ms + pick(5000));
    }
    add("y,A", 1, 60000, 111, 65000);
    add("x,A", 1, 0, 100, 64000);
    add("x,B", 99, 59999, 115, 65001);
  }
  return tape.read(lines.join("\n"));
}

test("deadline evidence and previews agree with full global prefix replays", () => {
  const markets = fixture();
  const before = structuredClone(markets);
  const positions = [0, 2, 3, 4, 29, 57, 58, 59, 60, 112, 178, 201, 298, 299];
  for (const seconds of [0, 5, 6, 60]) {
    const full = tape.replay(markets, seconds);
    const original = structuredClone(full);
    for (const pos of positions) {
      const row = pos + 2;
      const prefix = markets.map((m) => ({ ...m, events: m.events.filter((e) => e.row <= row) }));
      const replay = tape.replay(prefix, seconds);
      const index = replay.findIndex((m) => m.events.at(-1)?.row === row);
      const selected = replay[index].events.at(-1);
      const event = full[index].events.find((e) => e.row === row);
      const evidence = inspect(full, event, seconds);
      const result = preview(
        markets,
        markets[index].events.find((e) => e.row === row),
        seconds,
      );
      assert.equal(event.status, selected.status);
      if (selected.status === "invalid") {
        assert.equal(evidence, null);
        assert.equal(result, null);
        continue;
      }
      const minute = selected.time.slice(0, 16);
      const same = replay[index].events.filter((e) => e.time.startsWith(minute));
      const candle = same.filter((e) => e.candle).at(-1)?.candle ?? null;
      assert.deepEqual(result, { status: selected.status, candle }, `row ${row}, grace ${seconds}`);
      assert.deepEqual(evidence.candle, candle);
      assert.equal(evidence.firstRow, same.find((e) => e.id === selected.id).row);
      const source = replay
        .flatMap((m) => m.events)
        .filter((e) => e.arrival)
        .sort((a, b) => Date.parse(b.arrival) - Date.parse(a.arrival) || a.row - b.row)[0];
      assert.equal(evidence.watermarkRow, source.row);
      assert.equal(evidence.watermark, source.arrival);
    }
    assert.deepEqual(full, original);
  }
  assert.deepEqual(markets, before);
});
