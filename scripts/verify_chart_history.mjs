// Opt-in live check through an already running local Flux server.
// node scripts/verify_chart_history.mjs http://127.0.0.1:4397 > venues.json
import { setTimeout as wait } from "node:timers/promises";
import { symbols, venues } from "../web/catalog.mjs";

const [origin] = process.argv.slice(2);
const port = /^http:\/\/127\.0\.0\.1:([1-9]\d{0,4})$/.exec(origin)?.[1];
if (process.argv.length !== 3 || !port || Number(port) > 65535) {
  console.error("Usage: node scripts/verify_chart_history.mjs http://127.0.0.1:PORT");
  process.exit(2);
}

const day = 86_400_000;
class InvalidHistory extends Error {}

function exactKeys(value, keys) {
  return value && Object.keys(value).length === keys.length && keys.every((key) => Object.hasOwn(value, key));
}

function summarize(data, asset, venue) {
  if (
    !exactKeys(data, ["asset", "venue", "minutes", "asOf", "bars"]) ||
    data.asset !== asset ||
    data.venue !== venue ||
    data.minutes !== 1440
  )
    throw new InvalidHistory("Unexpected market or response shape");
  const { bars, asOf } = data;
  if (!Number.isSafeInteger(asOf) || asOf <= 0 || asOf > Date.now()) throw new InvalidHistory("Invalid asOf");
  if (!Array.isArray(bars) || !bars.length || bars.length > 240)
    throw new InvalidHistory("Invalid daily count");

  let gaps = 0;
  for (const [i, bar] of bars.entries()) {
    if (!exactKeys(bar, ["time", "open", "high", "low", "close", "volume"]))
      throw new InvalidHistory(`Unexpected candle shape at index ${i}`);
    const { time, open, high, low, close, volume } = bar;
    const previous = i ? bars[i - 1].time : 0;
    if (!Number.isSafeInteger(time) || time <= previous || time > asOf || time % day !== 0)
      throw new InvalidHistory(`Invalid UTC date or order at index ${i}`);
    if (
      ![open, high, low, close, volume].every(Number.isFinite) ||
      volume < 0 ||
      low <= 0 ||
      low > Math.min(open, close) ||
      high < Math.max(open, close)
    )
      throw new InvalidHistory(`Invalid OHLCV at index ${i}`);
    if (i && time - previous > day) gaps++;
  }
  return { count: bars.length, from: bars[0].time, through: bars.at(-1).time, asOf, gaps };
}

async function inspect(asset, venue) {
  const query = new URLSearchParams({ asset, venue, minutes: 1440 });
  try {
    const response = await fetch(`${origin}/api/history?${query}`, {
      redirect: "error",
      credentials: "omit",
      signal: AbortSignal.timeout(8000),
    });
    if (response.status !== 200)
      return { asset, venue, status: response.status, error: "History unavailable" };
    const data = await response.json();
    return { asset, venue, status: 200, ...summarize(data, asset, venue) };
  } catch (error) {
    // Keep error bodies and JSON parser excerpts out of the metadata report.
    return { asset, venue, error: error instanceof InvalidHistory ? error.message : error.name };
  }
}

const rows = [];
for (const asset of symbols) {
  if (rows.length) await wait(1325);
  const batch = await Promise.all(Object.keys(venues).map((venue) => inspect(asset, venue)));
  rows.push(...batch);
}
const valid = rows.filter((row) => row.status === 200);
const candles = valid.reduce((n, row) => n + row.count, 0);
const gaps = valid.reduce((n, row) => n + row.gaps, 0);
console.log(JSON.stringify({ observedAt: new Date().toISOString(), rows }, null, 2));
console.error(`${valid.length}/${rows.length} valid histories, ${candles} daily candles, ${gaps} gaps`);
if (valid.length !== rows.length) process.exitCode = 1;
