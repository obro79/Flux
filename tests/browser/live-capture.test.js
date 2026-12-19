"use strict";
const test = require("node:test");
const assert = require("node:assert/strict");
const tape = require("../../services/replay/tape.js");
const { parse } = require("../../services/replay/csv.js");
const capture = import("../../web/capture.mjs");
const time = Date.parse("2026-01-01T00:00:02.123Z");
const trade = Object.freeze({
  venue: "coinbase",
  asset: "BTC",
  id: "001",
  time,
  received: time + 1,
  price: 1234.567891234567,
  size: 1.234567890123e-8,
  side: "BUY",
});

function storage(t, setItem) {
  const original = Object.getOwnPropertyDescriptor(globalThis, "sessionStorage");
  Object.defineProperty(globalThis, "sessionStorage", { configurable: true, value: { setItem } });
  t.after(() => {
    if (original) Object.defineProperty(globalThis, "sessionStorage", original);
    else delete globalThis.sessionStorage;
  });
}

test("reverses arrival order without sorting by exchange time or mutating live trades", async () => {
  const { tradesCSV } = await capture;
  const trades = Object.freeze([{ ...trade, id: "002", time: time - 500, side: "SELL" }, trade]);
  const csv = tradesCSV(trades);
  assert.equal(csv.split("\r\n")[0], "exchange,product_id,trade_id,time,price,size,side,received_at");
  const [market] = tape.read(csv);
  assert.equal(market.product, "BTC-USD");
  assert.equal(market.exchange, "coinbase");
  const [first, last] = market.events;
  assert.equal(first.id, "001");
  assert.equal(first.price, trade.price);
  assert.equal(first.size, trade.size);
  assert.equal(first.time, "2026-01-01T00:00:02.123Z");
  assert.equal(first.arrival, "2026-01-01T00:00:02.124Z");
  assert.equal(last.side, "SELL");
  assert.equal(last.candle.trades, 2);
});

test("stores a tab-local payload and discloses adjusted receipt times", async (t) => {
  const { saveReplay, tradesCSV } = await capture;
  const trades = [{ ...trade, id: "002", time: time + 100 }, trade];
  let payload;
  storage(t, (key, value) => {
    assert.equal(key, "flux.replay.v1");
    payload = JSON.parse(value);
  });
  assert.equal(saveReplay(trades, "BTC tape"), 2);
  assert.deepEqual(payload, { csv: tradesCSV(trades), label: "BTC tape", adjusted: 1 });
  const event = tape.read(payload.csv)[0].events[1];
  assert.equal(event.status, "accepted");
  assert.equal(event.arrival, "2026-01-01T00:00:02.223Z");
  assert.equal(event.arrival, event.time);
});

test("caps the newest 4096 trades before adjusting clocks", async (t) => {
  const { saveReplay } = await capture;
  const trades = Array.from({ length: 4097 }, (_, i) => ({ ...trade, id: String(i) }));
  trades.at(-1).received = 0;
  let payload;
  storage(t, (_, value) => {
    payload = JSON.parse(value);
  });
  assert.equal(saveReplay(trades, "All"), 4096);
  assert.equal(payload.adjusted, 0);
  const { rows } = parse(payload.csv);
  assert.equal(rows.length, 4096);
  assert.equal(rows[0].fields[2], "4095");
  assert.equal(rows.at(-1).fields[2], "0");
});

test("escapes formulas, quotes and delimiters in feed-supplied IDs", async () => {
  const { tradesCSV } = await capture;
  for (const id of ["=SUM(1,2)", "+12", "-1", "@x", "＝1", "\t=1", ' "quote",x']) {
    const { rows } = parse(tradesCSV([{ ...trade, id }]));
    assert.equal(rows.length, 1);
    assert.equal(rows[0].fields.length, 8);
    assert.equal(rows[0].fields[2], id.startsWith(' "') ? id.trim() : "'" + id);
  }
});

test("empty and quota errors leave a recovery path", async (t) => {
  const { saveReplay, tradesCSV } = await capture;
  storage(t, () => {
    throw new Error("QuotaExceededError");
  });
  assert.throws(() => saveReplay([], "None"), /No trades/);
  assert.throws(() => tradesCSV([]), /No trades/);
  assert.throws(() => saveReplay([trade], "BTC"), /Download the CSV/);
  assert.equal(parse(tradesCSV([trade])).rows.length, 1);
});
