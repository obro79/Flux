"use strict";

const FluxCompare = (() => {
  const csv = typeof module !== "undefined" ? require("./csv.js") : FluxCSV;
  const ohlcv = ["open", "high", "low", "close", "volume"];
  const measures = [...ohlcv, "trades", "vwap"];
  const required = ["exchange", "product_id", "timestamp", ...ohlcv];

  function key(candle) {
    return JSON.stringify([candle.exchange, candle.product_id, candle.timestamp]);
  }

  function order(a, b) {
    for (const name of ["timestamp", "exchange", "product_id"]) {
      if (a[name] !== b[name]) return a[name] < b[name] ? -1 : 1;
    }
    return 0;
  }

  function parseCandle(data) {
    const { exchange, product_id } = data;
    for (const name of ["exchange", "product_id"]) {
      if (!data[name] || /[:\p{White_Space}\x00\x1c-\x1f]/u.test(data[name])) {
        throw new Error("invalid " + name);
      }
    }
    const utc = csv.timestamp(data.timestamp, "timestamp");
    if (!utc.endsWith(":00.000000Z") || /\.\d*[1-9]/.test(data.timestamp)) {
      throw new Error("timestamp must be the start of a minute");
    }
    const candle = { exchange, product_id, timestamp: utc.slice(0, 19) + ".000Z" };
    for (const name of ohlcv) candle[name] = csv.positive(data[name], name);
    if (data.trades) {
      candle.trades = Number(data.trades);
      if (!/^\d+$/.test(data.trades) || !Number.isSafeInteger(candle.trades) || candle.trades < 1) {
        throw new Error("trades must be a positive safe integer");
      }
    }
    if (data.vwap) candle.vwap = csv.positive(data.vwap, "vwap");
    return candle;
  }

  function read(text) {
    const { header, rows } = csv.parse(text, required);
    if (!rows.length) throw new Error("Candle CSV row 1: no reference candles");
    const seen = new Set();
    return rows.map(({ row, fields }) => {
      try {
        if (fields.length !== header.length) throw new Error("expected " + header.length + " columns");
        const data = Object.fromEntries(header.map((name, i) => [name, fields[i]]));
        const candle = parseCandle(data);
        const id = key(candle);
        if (seen.has(id)) throw new Error("duplicate candle for this market and minute");
        seen.add(id);
        return candle;
      } catch (error) {
        throw new Error("Candle CSV row " + row + ": " + error.message);
      }
    });
  }

  function candles(markets) {
    // Each accepted trade snapshots the whole minute. Keep the last snapshot, even for interleaved minutes.
    const latest = new Map();
    for (const { exchange, product, events } of markets) {
      for (const { candle } of events) {
        if (!candle) continue;
        const result = { exchange, product_id: product, ...candle };
        latest.set(key(result), result);
      }
    }
    return [...latest.values()].sort(order);
  }

  function differs(name, value, expected, toleranceBps, exact) {
    if (expected == null) return false;
    if (exact || name === "trades") return value !== expected;
    if (!Number.isFinite(value)) return true;
    const baseline = Math.max(1e-12, 1e-10 * Math.max(Math.abs(value), Math.abs(expected)));
    const tolerance = Math.abs(expected) * (toleranceBps / 10_000);
    const delta = Math.abs(value - expected);
    if (delta <= Math.max(baseline, tolerance)) return false;
    // Subtraction at a decimal boundary can round up (100.01 - 100 > 0.01).
    return value < expected - tolerance || value > expected + tolerance;
  }

  function compare(actual, reference, toleranceBps = 0, { exact = false } = {}) {
    if (!Number.isFinite(toleranceBps) || toleranceBps < 0) {
      throw new Error("Tolerance must be a nonnegative finite number of basis points");
    }
    if (exact && toleranceBps !== 0) throw new Error("Exact comparison requires zero basis points");
    const left = new Map(actual.map((item) => [key(item), item]));
    const right = new Map(reference.map((item) => [key(item), item]));
    const rows = [];
    for (const id of new Set([...left.keys(), ...right.keys()])) {
      const a = left.get(id) ?? null;
      const r = right.get(id) ?? null;
      const { exchange, product_id, timestamp } = a ?? r;
      const fields =
        a && r ? measures.filter((name) => differs(name, a[name], r[name], toleranceBps, exact)) : [];
      const status = !a ? "missing" : !r ? "extra" : fields.length ? "changed" : "match";
      rows.push({ exchange, product_id, timestamp, status, actual: a, reference: r, fields });
    }
    return rows.sort(order);
  }

  return { read, candles, compare };
})();

if (typeof module !== "undefined") module.exports = FluxCompare;
