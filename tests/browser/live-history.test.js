"use strict";

const test = require("node:test");
const assert = require("node:assert/strict");
const history = import("../../web/api/history.mjs");
const query = { asset: "BTC", venue: "coinbase", minutes: "1" };
const time = Date.UTC(2026, 0, 1);
const bar = { time, open: 10, high: 15, low: 5, close: 12, volume: 2 };

async function request(params = query, method = "GET") {
  const res = {
    headers: {},
    setHeader(name, value) {
      this.headers[name] = value;
    },
    status(code) {
      this.code = code;
      return this;
    },
    json(body) {
      this.body = body;
    },
  };
  await (await history).default({ query: params, method }, res);
  return res;
}

const cases = [
  [
    "kraken",
    "DOGE",
    5,
    "https://api.kraken.com/0/public/OHLC?pair=XDGUSD&interval=5",
    { error: [], result: { XXBTZUSD: [], XDGUSD: [[time / 1000, "10", "15", "5", "12", "7", "2", 30]] } },
  ],
  [
    "bitfinex",
    "LINK",
    5,
    "https://api-pub.bitfinex.com/v2/candles/trade:5m:tLINK:USD/hist?limit=240",
    [[time, 10, 12, 15, 5, 2]],
  ],
  [
    "coinbase",
    "ETH",
    5,
    "https://api.exchange.coinbase.com/products/ETH-USD/candles?granularity=300&",
    [[time / 1000, 5, 15, 10, 12, 2]],
  ],
  [
    "kraken",
    "BTC",
    1,
    "https://api.kraken.com/0/public/OHLC?pair=XBTUSD&interval=1",
    { error: [], result: { last: 42, XXBTZUSD: [[time / 1000, "10", "15", "5", "12", "7", "2", 30]] } },
  ],
  [
    "bitstamp",
    "SOL",
    15,
    "https://www.bitstamp.net/api/v2/ohlc/solusd/?step=900&limit=240",
    {
      data: {
        ohlc: [
          { timestamp: String(time / 1000), open: "10", high: "15", low: "5", close: "12", volume: "2" },
        ],
      },
    },
  ],
  [
    "bitfinex",
    "SOL",
    60,
    "https://api-pub.bitfinex.com/v2/candles/trade:1h:tSOLUSD/hist?limit=240",
    [[time, 10, 12, 15, 5, 2]],
  ],
];

for (const [venue, asset, minutes, endpoint, payload] of cases) {
  test(`${venue} ${asset} USD candles use UTC milliseconds and base volume`, async (t) => {
    t.mock.method(Date, "now", () => time + 12000);
    t.mock.method(globalThis, "fetch", async (url, options) => {
      assert.ok(url.startsWith(endpoint));
      if (venue === "coinbase") {
        const params = new URL(url).searchParams;
        assert.equal(Date.parse(params.get("end")), time);
        assert.equal(Date.parse(params.get("start")), time - 240 * minutes * 60000);
      }
      assert.equal(options.redirect, "error");
      assert.equal(options.credentials, "omit");
      assert.ok(options.signal instanceof AbortSignal);
      return Response.json(payload);
    });
    const { fetchHistory } = await history;
    const controller = new AbortController();
    const data = await fetchHistory(venue, asset, minutes, { signal: controller.signal });
    assert.deepEqual(data, { venue, asset, minutes, asOf: time + 12000, bars: [bar] });
  });
}

const daily = [
  [
    "coinbase",
    "https://api.exchange.coinbase.com/products/BTC-USD/candles?granularity=86400&",
    (ms) => [[ms / 1000, 5, 15, 10, 12, 2]],
  ],
  [
    "kraken",
    "https://api.kraken.com/0/public/OHLC?pair=XBTUSD&interval=1440",
    (ms) => ({ error: [], result: { XXBTZUSD: [[ms / 1000, "10", "15", "5", "12", "7", "2", 30]] } }),
  ],
  [
    "bitstamp",
    "https://www.bitstamp.net/api/v2/ohlc/btcusd/?step=86400&limit=240",
    (ms) => ({
      data: {
        ohlc: [{ timestamp: String(ms / 1000), open: "10", high: "15", low: "5", close: "12", volume: "2" }],
      },
    }),
  ],
  [
    "bitfinex",
    "https://api-pub.bitfinex.com/v2/candles/trade:1D:tBTCUSD/hist?limit=240",
    (ms) => [[ms, 10, 12, 15, 5, 2]],
  ],
];

for (const [venue, endpoint, payload] of daily) {
  test(`${venue} requests native daily candles and rejects non-midnight UTC buckets`, async (t) => {
    t.mock.method(Date, "now", () => time + 12000);
    let stamp = time;
    const fetch = t.mock.method(globalThis, "fetch", async () => Response.json(payload(stamp)));
    const params = { ...query, venue, minutes: "1440" };
    const res = await request(params);
    assert.equal(res.code, 200);
    assert.deepEqual(res.body, { venue, asset: "BTC", minutes: 1440, asOf: time + 12000, bars: [bar] });
    const [url] = fetch.mock.calls[0].arguments;
    if (venue === "coinbase") {
      assert.ok(url.startsWith(endpoint));
      const range = new URL(url).searchParams;
      assert.equal(Date.parse(range.get("end")), time);
      assert.equal(Date.parse(range.get("start")), time - 240 * 86400000);
    } else assert.equal(url, endpoint);

    stamp += 3600000;
    const invalid = await request(params);
    assert.equal(invalid.code, 502);
    assert.equal(invalid.headers["Cache-Control"], "no-store");
  });
}

test("success caches only the newest 240 bars in ascending order, preserving gaps", async (t) => {
  const rows = Array.from({ length: 241 }, (_, i) => [time / 1000 - 120 * i, 5, 15, 10, 12, 2]);
  t.mock.method(globalThis, "fetch", async () => Response.json(rows));
  const res = await request();
  assert.equal(res.code, 200);
  assert.match(res.headers["Cache-Control"], /s-maxage=15/);
  assert.equal(res.body.bars.length, 240);
  assert.equal(res.body.bars[0].time, time - 239 * 120000);
  assert.deepEqual(res.body.bars.at(-1), bar);
});

test("rejects invalid query parameters and methods before fetching", async (t) => {
  const spy = t.mock.method(globalThis, "fetch", async () => {});
  for (const invalid of [
    { venue: "constructor" },
    { venue: "https://example.org" },
    { venue: ["coinbase"] },
    { asset: "btc" },
    { asset: "DOGE:USD" },
    { asset: "LINK/../../BTC" },
    { asset: ["ETH"] },
    { asset: "BTC/USD" },
    { minutes: "01" },
    { minutes: "2" },
    { minutes: "1D" },
    { minutes: "1440.0" },
    { minutes: "86400" },
    { minutes: ["1"] },
  ]) {
    assert.equal((await request({ ...query, ...invalid })).code, 400);
  }
  const response = await request(query, "POST");
  assert.equal(response.code, 405);
  assert.equal(response.headers.Allow, "GET");
  assert.equal(spy.mock.callCount(), 0);
});

test("unavailable or malformed history never yields fabricated or cached data", async (t) => {
  const row = cases.find(([venue]) => venue === "coinbase")[4][0];
  let respond;
  t.mock.method(globalThis, "fetch", async () => respond());
  for (const payload of [
    [],
    [row, row],
    [[1, 5, 15, 10, 12, 2]],
    [[...row.slice(0, 5), null]],
    [[time / 1000, 5, 15, 10, 20, 2]],
    [[time / 1000, 5, 15, 10, 12, -1]],
  ]) {
    respond = () => Response.json(payload);
    assert.equal((await request()).code, 502);
  }
  respond = () => Response.json({ error: ["EGeneral:Invalid arguments"] });
  assert.equal((await request({ ...query, venue: "kraken" })).code, 502);
  for (const [upstream, expected] of [
    [429, 503],
    [500, 502],
    [403, 502],
  ]) {
    respond = () => new Response("private upstream error", { status: upstream });
    const res = await request();
    assert.equal(res.code, expected);
    assert.equal(res.headers["Cache-Control"], "no-store");
    assert.doesNotMatch(res.body.error, /private/);
  }
  respond = () => {
    throw new DOMException("Expired", "TimeoutError");
  };
  assert.equal((await request()).code, 504);
});

test("Kraken accepts the requested alias and rejects candles from a different market", async (t) => {
  const row = [time / 1000, "10", "15", "5", "12", "7", "2", 30];
  let result = { XRPUSD: [row] };
  t.mock.method(globalThis, "fetch", async () => Response.json({ error: [], result }));
  const params = { ...query, venue: "kraken", asset: "XRP" };
  assert.deepEqual((await request(params)).body.bars, [bar]);
  result = { XXBTZUSD: [row] };
  assert.equal((await request(params)).code, 502);
});
