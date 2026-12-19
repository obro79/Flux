"use strict";
const FluxTape = (() => {
  const csv = typeof module !== "undefined" ? require("./csv.js") : FluxCSV;
  const required = ["exchange", "product_id", "trade_id", "time", "price", "size", "side"];
  const compact = (s) => s.replace(/(\.\d{3})000Z$/, "$1Z");
  const precise = (s) => (s.length === 24 ? s.slice(0, -1) + "000Z" : s);
  const fail = (message) => {
    throw new Error(message);
  };

  function number(raw) {
    if (!raw || /[^0-9.eE+\-]/.test(raw)) return null;
    const n = Number(raw);
    return Number.isFinite(n) ? n : null;
  }

  function parseEvent(data, row, expected, actual) {
    const base = { row, id: data.trade_id || "", side: data.side || "", candle: null };
    try {
      if (actual !== expected) fail(`expected ${expected} columns, got ${actual}`);
      for (const name of required) if (!data[name]) fail(`${name} is required`);
      if (!["BUY", "SELL"].includes(data.side)) fail("side must be BUY or SELL");
      const time = csv.timestamp(data.time, "time");
      const arrival = data.received_at ? csv.timestamp(data.received_at, "received_at") : time;
      if (arrival < time) fail("received_at precedes time");
      const price = csv.positive(data.price, "price"),
        size = csv.positive(data.size, "size");
      if (!Number.isFinite(price * size) || price * size === 0)
        fail("price times size is outside floating-point range");
      for (const name of ["exchange", "product_id", "trade_id"]) {
        if (/[\p{White_Space}\x00\x1c-\x1f]/u.test(data[name]))
          fail(`${name} must not contain whitespace or NUL`);
        if (name !== "trade_id" && data[name].includes(":")) fail(`${name} must not contain a colon`);
      }
      return { ...base, time: compact(time), arrival: compact(arrival), price, size };
    } catch (error) {
      return {
        ...base,
        time: "",
        arrival: "",
        price: number(data.price),
        size: number(data.size),
        status: "invalid",
        detail: error.message,
      };
    }
  }

  // Python compares Unicode code points, whereas JS strings compare UTF-16 units.
  function earlier(a, b) {
    if (a.time !== b.time) return precise(a.time) < precise(b.time);
    const right = b.id[Symbol.iterator]();
    for (const char of a.id) {
      const other = right.next().value;
      if (!other) return false;
      if (char !== other) return char.codePointAt(0) < other.codePointAt(0);
    }
    return true;
  }

  function accept(event, bucket, timestamp) {
    if (bucket.ids.has(event.id)) {
      event.status = "duplicate";
      event.detail = "trade_id already seen in this market minute";
      return;
    }
    bucket.ids.add(event.id);
    if (earlier(event, bucket.first)) bucket.first = event;
    if (earlier(bucket.last, event)) bucket.last = event;
    bucket.high = Math.max(bucket.high, event.price);
    bucket.low = Math.min(bucket.low, event.price);
    bucket.volume += event.size;
    bucket.notional += event.price * event.size;
    const vwap = bucket.notional / bucket.volume;
    if (!Number.isFinite(vwap) || !Number.isFinite(bucket.volume))
      fail("candle overflow at " + timestamp.replace("T", " ").replace(".000Z", "+00:00"));
    event.status = "accepted";
    event.detail = "";
    event.candle = {
      timestamp,
      open: bucket.first.price,
      high: bucket.high,
      low: bucket.low,
      close: bucket.last.price,
      volume: bucket.volume,
      trades: bucket.ids.size,
      vwap,
    };
  }

  function run(markets, graceSeconds) {
    if (!Number.isInteger(graceSeconds) || graceSeconds < 0 || graceSeconds > 86400)
      fail("grace_seconds must be between 0 and 86400");
    const tape = [];
    for (const market of markets) {
      const buckets = new Map();
      for (const event of market.events) {
        if (tape.length === 50000) fail("trace supports at most 50,000 events");
        tape.push({ event, buckets });
      }
    }
    tape.sort((a, b) => a.event.row - b.event.row);
    let watermark = "",
      cutoff;
    for (const { event, buckets } of tape) {
      if (event.status === "invalid") continue;
      event.candle = null;
      const arrival = precise(event.arrival);
      if (arrival > watermark) {
        watermark = arrival;
        // Deadlines fall on whole seconds. Keep all six digits for ordering and diagnostics.
        cutoff = Date.parse(arrival.slice(0, 19) + "Z") - (60 + graceSeconds) * 1000;
      }
      const timestamp = event.time.slice(0, 16) + ":00.000Z";
      if (Date.parse(timestamp) <= cutoff) {
        event.status = "late";
        event.detail = "minute closed at or before watermark " + watermark.replace(/(\.000000)?Z$/, "+00:00");
        continue;
      }
      if (!buckets.has(timestamp)) {
        buckets.set(timestamp, {
          ids: new Set(),
          first: event,
          last: event,
          high: event.price,
          low: event.price,
          volume: 0,
          notional: 0,
        });
      }
      accept(event, buckets.get(timestamp), timestamp);
    }
    return markets;
  }

  function read(text, graceSeconds = 5) {
    const { header, rows } = csv.parse(text, required);
    if (rows.length > 50000) fail("trace supports at most 50,000 events");
    const markets = new Map();
    for (const { row, fields } of rows) {
      const data = Object.create(null);
      for (let i = 0; i < Math.min(header.length, fields.length); ++i) data[header[i]] = fields[i];
      const exchange = data.exchange || "unknown",
        product = data.product_id || "unknown";
      const key = JSON.stringify([exchange, product]);
      if (!markets.has(key)) markets.set(key, { exchange, product, events: [] });
      markets.get(key).events.push(parseEvent(data, row, header.length, fields.length));
    }
    return run([...markets.values()], graceSeconds);
  }

  function replay(markets, graceSeconds = 5) {
    const copy = markets.map((m) => ({ ...m, events: m.events.map((e) => ({ ...e })) }));
    return run(copy, graceSeconds);
  }

  return { read, replay, precise };
})();
if (typeof module !== "undefined") module.exports = FluxTape;
