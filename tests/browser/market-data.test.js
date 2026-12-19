"use strict";
const test = require("node:test");
const assert = require("node:assert/strict");

let MarketData;
test.before(async () => {
  ({ MarketData } = await import("../../web/market-data.mjs"));
});

const now = 1767225600000;
const candle = (time) => ({ time, open: 100, high: 103, low: 98, close: 99, volume: 2 });
const flush = () => new Promise((resolve) => setImmediate(resolve));

function fixture(t) {
  const requests = [];
  const updates = t.mock.fn();
  const client = new MarketData(updates);
  t.mock.method(Date, "now", () => now);
  // The transport can deliver a late response despite cancellation.
  t.mock.method(
    globalThis,
    "fetch",
    (path, { signal }) =>
      new Promise((resolve) => {
        const { venue, asset, minutes } = Object.fromEntries(
          new URL(path, "https://example.invalid").searchParams,
        );
        requests.push({
          asset,
          venue,
          minutes: Number(minutes),
          signal,
          send(payload) {
            resolve(payload instanceof Response ? payload : Response.json(payload));
          },
          history(asOf = now) {
            const step = this.minutes * 60000;
            this.send({ venue, asset, minutes: this.minutes, asOf, bars: [candle(asOf - (asOf % step))] });
          },
        });
      }),
  );
  return { client, requests, updates };
}

function expectUpdates(updates, ...flags) {
  assert.deepEqual(
    updates.mock.calls.map((call) => call.arguments),
    flags.map((chartChanged) => [{ chartChanged }]),
  );
}

test("a quick chart switch cancels only obsolete requests, including a return to the same key", async (t) => {
  const { client, requests, updates } = fixture(t);
  const market = ["coinbase", "BTC", 5];
  const first = client.refresh(...market);
  assert.equal(client.refresh(...market), first);
  const other = client.refresh("kraken", "LINK", 60);
  const latest = client.refresh(...market);
  assert.deepEqual(
    requests.map((request) => request.signal.aborted),
    [true, true, false],
  );
  requests[0].history(now - 60000);
  requests[1].send({ bars: [] });
  await Promise.all([first, other]);
  assert.equal(updates.mock.callCount(), 0, "aborted replies must not trigger a redraw");
  assert.equal(client.refresh(...market), latest);
  assert.deepEqual(client.history(...market), { snapshot: undefined, failed: false });
  assert.equal(client.history("kraken", "LINK", 60).failed, false);
  requests[2].history();
  await latest;
  expectUpdates(updates, true);
  assert.equal(client.history(...market).snapshot.asOf, now);
});

test("quotes and unrelated sparkline completions do not invalidate the selected chart", async (t) => {
  const { client, requests, updates } = fixture(t);
  const chart = client.refresh("kraken", "BTC", 5);
  client.refreshSparklines("kraken", ["BTC", "ETH"]);
  const quotes = client.refreshQuotes();
  requests[3].send({ asOf: now, quotes: [{ venue: "kraken", asset: "BTC", price: 101 }] });
  await quotes;
  requests[1].history(); // Same venue and asset, different interval.
  requests[2].send({ bars: [] });
  await flush();
  assert.equal(client.refreshingHistory, true);
  expectUpdates(updates, false, false, false);
  requests[0].history();
  await chart;
  expectUpdates(updates, false, false, false, true);
});

test("two sparkline slots skip obsolete pages and never block chart or quote refresh", async (t) => {
  const { client, requests } = fixture(t);
  client.refreshSparklines("coinbase", ["BTC", "BTC", "ETH", "SOL", "ADA"]);
  client.refreshSparklines("coinbase", ["XRP", "LINK", "AVAX", "LTC"]);
  client.refreshSparklines("kraken", ["SUI", "XLM", "DOT"]);
  assert.deepEqual(
    requests.map((r) => r.asset),
    ["BTC", "ETH"],
  );
  const chart = client.refresh("kraken", "SUI", 5);
  const quotes = client.refreshQuotes();
  assert.equal(requests.length, 4);
  requests[2].history();
  requests[3].send({ asOf: now, quotes: [{ venue: "kraken", asset: "SUI", price: 1 }] });
  await Promise.all([chart, quotes]);
  assert.equal(client.quote("kraken", "SUI").price, 1);
  assert.equal(requests.length, 4);

  requests[0].history();
  requests[1].history();
  await flush();
  assert.deepEqual(
    requests.slice(4).map((r) => r.asset),
    ["SUI", "XLM"],
  );
  requests[4].history();
  requests[5].history();
  await flush();
  assert.equal(requests[6].asset, "DOT");
  assert(requests.slice(4).every((r) => r.venue === "kraken" && r.minutes === 15));
  requests[6].history();
  await flush();
  assert.equal(requests.length, 7);
});

test("a shared 15-minute request respects the chart TTL and keeps good history on stale refresh", async (t) => {
  const { client, requests, updates } = fixture(t);
  const market = ["bitstamp", "ADA", 15];
  client.refreshSparklines("bitstamp", ["ADA"]);
  const chart = client.refresh(...market);
  assert.equal(requests.length, 1);
  requests[0].history(now - 60000);
  await chart;
  expectUpdates(updates, true); // The selected chart joined an existing background request.
  client.refreshSparklines("bitstamp", ["ADA"]);
  assert.equal(requests.length, 1);
  const stale = client.refresh(...market);
  requests[1].history(now - 120000);
  await stale;
  assert.equal(client.history(...market).failed, true);
  assert.equal(client.history(...market).snapshot.asOf, now - 60000);
  const fresh = client.refresh(...market);
  requests[2].history();
  await fresh;
  expectUpdates(updates, true, true, true); // Shared history, stale refresh and recovery.
  assert.equal(client.history(...market).failed, false);
  assert.equal(client.history(...market).snapshot.asOf, now);
});

test("malformed history cannot replace the last good snapshot, even with valid rows mixed in", async (t) => {
  const { client, requests } = fixture(t);
  const market = ["coinbase", "BTC", 5];
  const step = 300000;
  const previous = candle(now - step);
  const current = candle(now);
  const send = async (bars, asOf = now) => {
    const pending = client.refresh(...market, 0);
    const payload = { venue: "coinbase", asset: "BTC", minutes: 5, asOf, bars };
    // JSON.stringify turns Infinity into null. A JSON exponent can overflow on parse.
    requests.at(-1).send(new Response(JSON.stringify(payload).replace('"overflow"', "1e400")));
    await pending;
  };
  await send([previous], now - 60000);
  const prior = client.history(...market).snapshot;
  assert.deepEqual(prior.bars, [previous]);
  for (const [reason, bars, asOf] of [
    ["missing OHLCV", [{ time: now, close: 99 }]],
    ["nonfinite high", [{ ...current, high: "overflow" }]],
    ["open above high", [{ ...current, high: 99 }]],
    ["close below low", [{ ...current, low: 100 }]],
    ["nonpositive low", [{ ...current, low: 0 }]],
    ["negative volume", [{ ...current, volume: -1 }]],
    ["mixed rows", [previous, { ...current, volume: null }]],
    ["bucket after snapshot", [current], now - 1],
    ["misaligned bucket", [candle(now - 1)]],
    ["out of order", [current, previous]],
    ["duplicate bucket", [previous, previous]],
    ["too many rows", Array.from({ length: 241 }, (_, i) => candle(now - (240 - i) * step))],
  ]) {
    await send(bars, asOf);
    assert.deepEqual(client.history(...market), { snapshot: prior, failed: true }, reason);
  }
  const sparse = [candle(now - 3 * step), { ...current, volume: 0 }];
  await send(sparse);
  const result = client.history(...market);
  assert.equal(result.failed, false);
  assert.deepEqual(result.snapshot.bars, sparse);
});

test("invalid or regressing quotes cannot replace the last snapshot or defeat expiry", async (t) => {
  const { client, requests } = fixture(t);
  const quote = { venue: "bitfinex", asset: "AVAX", price: 25 };
  const first = client.refreshQuotes();
  assert.equal(client.refreshQuotes(), first);
  requests[0].send({ quotes: [quote], asOf: now });
  await first;
  for (const invalid of [
    { quotes: [{ ...quote, price: 10 }], asOf: now - 1 },
    { quotes: [{ ...quote, price: 10 }] },
    { quotes: "not an array", asOf: now },
    { quotes: [null], asOf: now },
  ]) {
    const pending = client.refreshQuotes();
    requests.at(-1).send(invalid);
    await pending;
    assert.deepEqual(client.quote("bitfinex", "AVAX"), quote);
  }
  Date.now.mock.mockImplementation(() => now + 90001);
  assert.equal(client.quote("bitfinex", "AVAX"), null);
});

test("a wrong-market response cannot seed the chart or clear a failed refresh", async (t) => {
  const { client, requests } = fixture(t);
  const market = ["kraken", "DOGE", 1];
  for (const bad of [{ asset: "BTC" }, { venue: "bitfinex" }, { minutes: 15 }, { bars: [null] }]) {
    const pending = client.refresh(...market);
    requests.at(-1).send({
      venue: "kraken",
      asset: "DOGE",
      minutes: 1,
      asOf: now,
      bars: [candle(now)],
      ...bad,
    });
    await pending;
    assert.deepEqual(client.history(...market), { snapshot: undefined, failed: true });
  }
});

test("partial refreshes keep omitted markets only through their own 90-second boundary", async (t) => {
  const { client, requests } = fixture(t);
  const btc = { venue: "coinbase", asset: "BTC", price: 100 };
  const other = { venue: "kraken", asset: "BTC", price: 102 };
  const refresh = async (age, quotes) => {
    const pending = client.refreshQuotes();
    requests.at(-1).send({ asOf: now - age, quotes });
    await pending;
  };
  await refresh(90000, [btc, other]);
  const latest = { ...other, price: 103 };
  await refresh(30000, [latest]);
  // The prior pair is older than this response, but the whole batch regresses.
  await refresh(60000, [{ ...btc, price: 99 }]);
  assert.deepEqual(client.quote("coinbase", "BTC"), btc);
  assert.deepEqual(client.quote("kraken", "BTC"), latest);
  assert.equal(client.quoteTime, now - 30000);
  assert.equal(client.quoteAsOf("coinbase", "BTC"), now - 90000);
  assert.equal(client.quoteAsOf("kraken", "BTC"), now - 30000);
  assert.equal(client.quoteAsOf("kraken", "ETH"), 0);

  Date.now.mock.mockImplementation(() => now + 1);
  assert.equal(client.quote("coinbase", "BTC"), null);
  assert.equal(client.quoteAsOf("coinbase", "BTC"), now - 90000);
  assert.deepEqual(client.quote("kraken", "BTC"), latest);
  Date.now.mock.mockImplementation(() => now + 60001);
  assert.equal(client.quote("kraken", "BTC"), null);
  assert.equal(client.quoteAsOf("kraken", "BTC"), now - 30000);
});

test("bad quote rows neither discard valid siblings nor refresh a prior good pair", async (t) => {
  const { client, requests } = fixture(t);
  const good = { venue: "bitstamp", asset: "ETH", price: 80 };
  const old = { venue: "bitstamp", asset: "SOL", price: 20 };
  const first = client.refreshQuotes();
  requests[0].send({ asOf: now - 50000, quotes: [old] });
  await first;
  const second = client.refreshQuotes();
  requests[1].send({ asOf: now, quotes: [null, good, { ...old, price: 0 }] });
  await second;
  assert.deepEqual(client.quote("bitstamp", "ETH"), good);
  assert.deepEqual(client.quote("bitstamp", "SOL"), old);
  assert.equal(client.quoteAsOf("bitstamp", "SOL"), now - 50000);
  assert.equal(client.quoteAsOf("bitstamp", "ETH"), now);
  assert.equal(client.quoteTime, now);
});

test("each market compares retained trades against its own quote, even across reconnects", async (t) => {
  const { client, requests } = fixture(t);
  const first = client.refreshQuotes();
  requests[0].send({ asOf: now - 60000, quotes: [{ venue: "coinbase", asset: "ETH", price: 90 }] });
  await first;
  const second = client.refreshQuotes();
  requests[1].send({ asOf: now, quotes: [{ venue: "kraken", asset: "ETH", price: 95 }] });
  await second;

  const read = (trade, active = true, at = now) => client.observe("coinbase", "ETH", trade, active, at);
  const held = { price: 92, time: now - 35000, received: now - 34900 };
  assert.equal(read(held).price, 92);
  assert.equal(read(held).cached, true);
  assert.equal(read(held).fresh, false);
  assert.equal(read(held, true, now + 55000).price, undefined);
  assert.equal(read({ ...held, time: now - 65000 }).price, 90);
  const recent = { price: 93, time: now - 2000, received: now - 1950 };
  assert.equal(read(recent, false).cached, true);
  assert.equal(read(recent, false).fresh, false);
  assert.equal(read(recent).fresh, true);
  assert.equal(read(recent).cached, false);
  assert.equal(read(recent, true, now + 28000).fresh, false);
  assert.equal(read({ ...recent, received: now - 30000 }).fresh, false);
  assert.equal(client.observe("kraken", "ETH", held, true).price, 95);
  assert.equal(client.observe("kraken", "ETH", held, true).cached, false);
});

test("a failed batch marks prices cached without advancing the clock or blocking recovery", async (t) => {
  const { client, requests } = fixture(t);
  const quote = { venue: "bitfinex", asset: "SOL", price: 30 };
  async function send(asOf, quotes) {
    const pending = client.refreshQuotes();
    requests.at(-1).send({ asOf, quotes });
    await pending;
  }
  const read = () => client.observe("bitfinex", "SOL", null, false);
  await send(now - 20000, [quote]);
  assert.equal(read().cached, false);
  for (const [at, row] of [
    [now, { ...quote, venue: "constructor" }],
    [now, { ...quote, asset: "__proto__" }],
    [now, { ...quote, bid: "30" }],
    [now, { ...quote, volume: -1 }],
    [now + 10000000, { ...quote, price: 70 }],
  ]) {
    await send(at, [row]);
    assert.equal(client.quoteTime, now - 20000);
    assert.equal(read().price, 30);
    assert.equal(read().cached, true);
    assert.equal(client.quote("bitfinex", "SOL", now + 70001), null);
  }
  await send(now, [{ ...quote, price: 35, volume: 0 }]);
  assert.equal(read().price, 35);
  assert.equal(read().cached, false);
});

const ticker = { venue: "kraken", asset: "ETH", last: 105, change: 5, time: now - 1000, received: now };
const print = { price: 125, time: now, received: now };

function change({ delta, basis, basisTime }) {
  return [delta, basis, basisTime];
}

test("a Kraken ticker supplies a rolling baseline without inventing a price or trade", async (t) => {
  const { client, requests } = fixture(t);
  client.recordTicker(ticker);
  const empty = client.observe("kraken", "ETH", null, true, now);
  assert.equal(empty.price, undefined);
  assert.equal(empty.trade, null);
  assert.equal(empty.delta, null);
  assert.equal(client.quoteTime, 0);
  const pending = client.refreshQuotes();
  requests[0].send({
    asOf: now - 5000,
    quotes: [
      { venue: "kraken", asset: "ETH", price: 75, open: null },
      { venue: "coinbase", asset: "ETH", price: 60, open: 80 },
    ],
  });
  await pending;
  const read = (venue, trade) => change(client.observe(venue, "ETH", trade, true, now));
  assert.deepEqual(read("kraken", null), [-25, "ticker", ticker.time]);
  assert.deepEqual(read("kraken", print), [25, "ticker", ticker.time]);
  assert.deepEqual(read("coinbase", null), [-25, "quote", now - 5000]);
  assert.equal(client.quoteTime, now - 5000);
  assert.equal(requests.length, 1);
});

test("invalid, unsupported, future and regressing tickers cannot replace a good baseline", (t) => {
  const { client, requests } = fixture(t);
  client.recordTicker(ticker);
  for (const patch of [
    { venue: "coinbase" },
    { asset: "BAD" },
    { last: "105" },
    { last: Infinity },
    { change: NaN },
    { change: 105 },
    { time: now - 1001 },
    { time: now + 90001 },
    { received: now + 90001 },
    { received: NaN },
  ]) {
    client.recordTicker({ ...ticker, time: now, change: 25, ...patch });
    assert.deepEqual(change(client.observe("kraken", "ETH", print, true, now)), [25, "ticker", ticker.time]);
  }
  for (const [venue, asset] of [
    ["coinbase", "ETH"],
    ["kraken", "BAD"],
    ["kraken", "BTC"],
  ]) {
    assert.deepEqual(change(client.observe(venue, asset, print, true, now)), [null, null, null]);
  }
  assert.equal(requests.length, 0);
});

test("ticker freshness depends independently on event and receipt times", (t) => {
  const { client } = fixture(t);
  for (const [asset, clock] of [
    ["BTC", "time"],
    ["ETH", "received"],
  ]) {
    const row = { ...ticker, asset, time: now, [clock]: now - 90000 };
    client.recordTicker(row);
    const read = (at) => change(client.observe("kraken", asset, print, true, at));
    assert.deepEqual(read(now), [25, "ticker", row.time]);
    assert.deepEqual(read(now + 1), [null, null, null]);
  }
});

test("only the exact 24h bucket in a fresh 15m snapshot can backfill the rolling open", async (t) => {
  const { client, requests } = fixture(t);
  const bucket = now - 86400000;
  const at = now + 120000;
  const read = (asset, time = at) =>
    change(client.observe("kraken", asset, { ...print, time, received: time }, true, time));
  for (const [asset, minutes, time, open] of [
    ["ETH", 15, bucket, 100],
    ["BTC", 15, bucket + 900000, 100],
    ["SOL", 15, bucket - 900000, 100],
    ["LTC", 15, bucket, 0],
    ["ADA", 5, bucket, 100],
  ]) {
    const pending = client.refresh("kraken", asset, minutes);
    requests.at(-1).send({
      venue: "kraken",
      asset,
      minutes,
      asOf: at - 300000,
      bars: [{ time, open, high: 101, low: 90, close: 95, volume: 2 }],
    });
    await pending;
  }
  assert.deepEqual(read("ETH"), [25, "candle", bucket]);
  assert.deepEqual(read("ETH", at + 1), [null, null, null]);
  for (const asset of ["BTC", "SOL", "LTC", "ADA"]) assert.deepEqual(read(asset), [null, null, null]);
  client.recordTicker({ ...ticker, change: -20 });
  assert.deepEqual(read("ETH", now), [0, "ticker", ticker.time]);
  assert.equal(requests.length, 5);
});

test("duplicate tickers do not renew a baseline or invalidate chart history", (t) => {
  const { client, updates } = fixture(t);
  assert.equal(client.recordTicker(ticker), true);
  assert.equal(client.recordTicker({ ...ticker, received: now + 1000, change: 25 }), false);
  assert.equal(client.recordTicker({ ...ticker, asset: "SOL", time: now - 90001 }), false);
  assert.equal(client.recordTicker({ ...ticker, asset: "BTC", received: now - 90001 }), false);
  assert.deepEqual(change(client.observe("kraken", "ETH", print, true, now)), [25, "ticker", ticker.time]);
  assert.equal(updates.mock.calls.length, 0);
});

test("a future history snapshot cannot block the next rolling estimate", async (t) => {
  const { client, requests } = fixture(t);
  const args = ["kraken", "ETH", 15];
  const pending = client.refresh(...args);
  requests.at(-1).history(now + 90001);
  await pending;
  assert.deepEqual(client.history(...args), { snapshot: undefined, failed: true });
  const recovery = client.refresh(...args);
  const time = now - 86400000;
  requests.at(-1).send({
    venue: args[0],
    asset: args[1],
    minutes: args[2],
    asOf: now,
    bars: [candle(time)],
  });
  await recovery;
  assert.deepEqual(change(client.observe("kraken", "ETH", print, true, now)), [25, "candle", time]);
  assert.equal(requests.length, 2);
});

test("hidden pages stop dequeuing charts and resume only the latest watchlist", async (t) => {
  const { client, requests } = fixture(t);
  const visibility = { hidden: false };
  Object.defineProperty(globalThis, "document", { value: visibility, configurable: true });
  t.after(() => Reflect.deleteProperty(globalThis, "document"));
  client.refreshSparklines("kraken", ["BTC", "ETH", "SOL"]);
  visibility.hidden = true;
  for (const request of requests) request.history();
  await flush();
  client.refreshSparklines("kraken", ["SOL", "XRP"]);
  assert.equal(requests.length, 2);
  visibility.hidden = false;
  client.refreshSparklines("kraken", ["ETH", "DOT"]);
  await flush();
  assert.deepEqual(
    requests.map((request) => request.asset),
    ["BTC", "ETH", "DOT"],
  );
  requests.at(-1).history();
  await flush();
});

test("a newer collection time alone does not erase a live print from an unchanged candle", async (t) => {
  const { LiveStore } = await import("../../web/live-store.mjs");
  const { client, requests } = fixture(t);
  const store = new LiveStore();
  const market = ["coinbase", "BTC", 1];
  const base = candle(now);
  const refresh = async (age, bars) => {
    Date.now.mock.mockImplementation(() => now + age);
    const done = client.refresh(...market, 0);
    // The overlap cutoff and partial marker are derived locally. Ignore wire hints.
    requests.at(-1).send({
      venue: "coinbase",
      asset: "BTC",
      minutes: 1,
      asOf: now + age,
      coveredThrough: now + age,
      bars: bars.map((b) => ({ ...b, partial: true })),
    });
    await done;
    const { snapshot, failed } = client.history(...market);
    assert(!failed);
    assert.equal(snapshot.asOf, now + age);
    return store.bars(...market, snapshot);
  };
  await refresh(1000, [base]);
  const trade = {
    venue: "coinbase",
    asset: "BTC",
    side: "BUY",
    id: "a",
    price: 108,
    size: 3,
    time: now + 5000,
    received: now + 5100,
  };
  assert.equal(store.add(trade), "new");
  const observed = { ...base, high: 108, close: 108, volume: 5 };
  for (const age of [31000, 61000, 91000]) {
    const bars = await refresh(age, [base]);
    assert.equal(bars[0].volume, 5, "refresh must not erase the live suffix");
    assert.deepEqual(bars, [observed]);
  }
  const next = candle(now + 60000);
  assert.deepEqual(await refresh(92000, [observed, next]), [observed, next]);
  assert.equal(store.add(trade), "duplicate");
});

test("an older final bucket cannot roll back a chart under a newer response timestamp", async (t) => {
  const { client, requests } = fixture(t);
  const market = ["kraken", "SOL", 5];
  async function send(age, bucket) {
    const pending = client.refresh(...market, 0);
    requests
      .at(-1)
      .send({ venue: "kraken", asset: "SOL", minutes: 5, asOf: now - age, bars: [candle(bucket)] });
    await pending;
    return client.history(...market);
  }
  const good = await send(40000, now - 300000);
  assert.deepEqual(await send(30000, now - 600000), { snapshot: good.snapshot, failed: true });
  const newer = await send(0, now);
  assert.equal(newer.failed, false);
  assert.equal(newer.snapshot.bars[0].time, now);
});

test("old collection times expire independently of sparse exchange activity", async (t) => {
  const { client, requests } = fixture(t);
  const market = ["bitfinex", "DOT", 1];
  const send = async (asOf) => {
    const done = client.refresh(...market, 0);
    requests
      .at(-1)
      .send({ venue: "bitfinex", asset: "DOT", minutes: 1, asOf, bars: [candle(now - 3600000)] });
    await done;
    return client.history(...market);
  };
  const first = await send(now - 300000);
  assert.equal(first.failed, false, "the latest trade may legitimately be an hour old");
  Date.now.mock.mockImplementation(() => now + 1);
  assert.deepEqual(await send(now - 300000), { snapshot: first.snapshot, failed: true });
  assert.equal((await send(now)).failed, false);
});

test("comparison loads in parallel, shares the chart and preserves validated candles on failure", async (t) => {
  const { client, requests, updates } = fixture(t);
  const venues = ["coinbase", "kraken", "bitstamp", "kraken"];
  await client.compare([], "BTC", 5);
  assert.equal(requests.length, 0);
  const chart = client.refresh("coinbase", "BTC", 5);
  const series = client.compare(venues, "BTC", 5);
  assert.deepEqual(
    requests.map((r) => r.venue),
    venues.slice(0, 3),
  );
  requests[0].history();
  await chart;
  assert.equal(client.refreshingHistory, false);
  assert.equal(client.historyPending("kraken", "BTC", 5), true);
  requests[1].history();
  requests[2].history();
  await series;
  assert.equal(client.historyPending("kraken", "BTC", 5), false);
  await client.compare(venues, "BTC", 5);
  assert.equal(requests.length, 3);
  const prior = client.history("kraken", "BTC", 5).snapshot;
  const retry = client.compare(["kraken"], "BTC", 5, 0);
  requests[3].send({ bars: [] });
  await retry;
  assert.deepEqual(client.history("kraken", "BTC", 5), { snapshot: prior, failed: true });
  expectUpdates(updates, true, true, true, true);
});

test("rapid venue and interval changes release obsolete comparisons and ignore late replies", async (t) => {
  const { client, requests, updates } = fixture(t);
  const venues = ["coinbase", "kraken"];
  client.refresh("coinbase", "BTC", 5);
  const first = client.compare(venues, "BTC", 5);
  client.refresh("kraken", "BTC", 5);
  const swapped = client.compare(venues, "BTC", 5);
  assert.equal(requests.length, 2);
  client.refresh("kraken", "ETH", 60);
  const other = client.compare(venues, "ETH", 60);
  client.refresh("coinbase", "BTC", 5);
  const latest = client.compare(venues, "BTC", 5);
  assert.deepEqual(
    requests.map((r) => r.signal.aborted),
    [true, true, true, true, false, false],
  );
  for (const request of requests.slice(0, 4)) request.history();
  await Promise.all([first, swapped, other]);
  expectUpdates(updates);
  assert.equal(client.historyPending("kraken", "BTC", 5), true);
  assert.equal(client.history("kraken", "BTC", 5).snapshot, undefined);
  await client.compare([]);
  assert.equal(requests[5].signal.aborted, true);
  assert.equal(client.historyPending("kraken", "BTC", 5), false);
  assert.equal(requests[4].signal.aborted, false);
  requests[4].history();
  requests[5].send({ bars: [] });
  await latest;
  expectUpdates(updates, true);
  assert.equal(client.history("kraken", "BTC", 5).failed, false);
});

test("turning off comparison preserves active watchlist requests in either join order", async (t) => {
  const { client, requests, updates } = fixture(t);
  client.refreshSparklines("coinbase", ["BTC"]);
  const series = client.compare(["coinbase", "kraken"], "BTC", 15);
  client.refreshSparklines("kraken", ["BTC"]);
  client.refresh("coinbase", "BTC", 15);
  await client.compare([]);
  const next = client.refresh("kraken", "ETH", 5);
  assert.equal(requests.length, 3);
  assert.ok(requests.every((r) => !r.signal.aborted));
  requests[0].history();
  requests[1].history();
  await series;
  expectUpdates(updates, false, false);
  requests[2].history();
  await next;
  expectUpdates(updates, false, false, true);
});

test("a network failure settles comparison and clears pending without affecting primary loading", async (t) => {
  const { client, updates } = fixture(t);
  fetch.mock.mockImplementation(async () => {
    throw new Error("offline");
  });
  const market = ["bitstamp", "ADA", 5];
  const pending = client.compare(["bitstamp"], "ADA", 5);
  assert.equal(client.historyPending(...market), true);
  assert.equal(client.refreshingHistory, false);
  await pending;
  assert.equal(client.historyPending(...market), false);
  assert.deepEqual(client.history(...market), { snapshot: undefined, failed: true });
  expectUpdates(updates, true);
});
