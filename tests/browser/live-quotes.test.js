"use strict";

const test = require("node:test");
const assert = require("node:assert/strict");
const quotesModule = import("../../web/api/quotes.mjs");

const assets = "BTC ETH SOL XRP DOGE ADA LINK AVAX LTC SUI XLM DOT".split(" ");
const krakenKeys =
  "XXBTZUSD XETHZUSD SOLUSD XXRPZUSD XDGUSD ADAUSD LINKUSD AVAXUSD XLTCZUSD SUIUSD XXLMZUSD DOTUSD".split(
    " ",
  );
const bitfinexPairs =
  "tBTCUSD tETHUSD tSOLUSD tXRPUSD tDOGE:USD tADAUSD tLINK:USD tAVAX:USD tLTCUSD tSUIUSD tXLMUSD tDOTUSD".split(
    " ",
  );

// Preserve the worker scheduling boundaries without waiting on wall time.
test.beforeEach((t) => {
  t.mock.method(globalThis, "setTimeout", (callback) => queueMicrotask(callback));
});

function response() {
  return {
    headers: {},
    setHeader(key, value) {
      this.headers[key] = value;
    },
    status(code) {
      this.code = code;
      return this;
    },
    json(body) {
      this.body = body;
    },
  };
}

const ok = (body) => ({ ok: true, json: async () => body });

test("GET uses fixed USD markets and a shared deadline, preserving each venue's 24h semantics", async (t) => {
  const { default: handler } = await quotesModule;
  const signals = new Set();
  t.mock.method(Date, "now", () => 1700000000000);
  const requests = t.mock.method(globalThis, "fetch", async (url, options) => {
    signals.add(options.signal);
    const { hostname, pathname } = new URL(url);
    switch (hostname) {
      case "api.exchange.coinbase.com":
        return ok(
          pathname === "/products/stats"
            ? Object.fromEntries(
                assets.map((asset) => [
                  asset + "-USD",
                  {
                    stats_24hour: { last: "98", open: "80", high: "106", low: "78", volume: "12" },
                    stats_30day: { volume: "900" },
                  },
                ]),
              )
            : { price: "100", bid: "99", ask: "101", size: "0.2" },
        );
      case "api.kraken.com": {
        const row = {
          c: ["100"],
          v: ["4", "12"],
          h: ["101", "106"],
          l: ["95", "78"],
          o: "87",
          b: ["99"],
          a: ["101"],
        };
        return ok({ error: [], result: Object.fromEntries(krakenKeys.map((key) => [key, row])) });
      }
      case "www.bitstamp.net":
        return ok(
          assets.map((asset) => ({
            market: asset + "/USD",
            market_type: "SPOT",
            last: "100",
            high: "106",
            low: "78",
            open: "87",
            open_24: "80",
            volume: "12",
            bid: "99",
            ask: "101",
          })),
        );
      case "api-pub.bitfinex.com":
        return ok(bitfinexPairs.map((pair) => [pair, 99, 7, 101, 9, 20, 0.25, 100, 12, 106, 78]));
    }
  });
  const res = response();
  const start = Date.now();
  await handler({ method: "GET", query: { url: "https://invalid.example/", asset: "OTHER" } }, res);
  assert.equal(res.code, 200);
  assert.match(res.headers["Cache-Control"], /s-maxage=20/);
  assert.ok(res.body.asOf >= start && res.body.asOf <= Date.now());
  assert.equal(requests.mock.callCount(), 16);
  assert.deepEqual(
    setTimeout.mock.calls.map((call) => call.arguments[1]),
    Array(9).fill(450),
  );
  const urls = requests.mock.calls.map((call) => new URL(call.arguments[0]));
  assert.equal(urls.filter((url) => url.pathname === "/products/stats").length, 1);
  assert.deepEqual(
    urls
      .filter((url) => url.pathname.endsWith("-USD/ticker"))
      .map((url) => url.pathname)
      .sort(),
    assets.map((asset) => "/products/" + asset + "-USD/ticker").sort(),
  );
  assert.equal(
    urls.find((url) => url.hostname.includes("bitfinex")).searchParams.get("symbols"),
    bitfinexPairs.join(","),
  );
  assert.equal(
    urls.find((url) => url.hostname.includes("kraken")).searchParams.get("pair"),
    "XBTUSD,ETHUSD,SOLUSD,XRPUSD,XDGUSD,ADAUSD,LINKUSD,AVAXUSD,LTCUSD,SUIUSD,XLMUSD,DOTUSD",
  );
  assert.equal(signals.size, 1);
  assert.ok([...signals][0] instanceof AbortSignal);
  for (const {
    arguments: [url, options],
  } of requests.mock.calls) {
    assert.doesNotMatch(url, /OTHER|invalid/);
    assert.equal(options.redirect, "error");
    assert.equal(options.credentials, "omit");
  }
  assert.equal(res.body.quotes.length, 48);
  for (const venue of ["coinbase", "kraken", "bitstamp", "bitfinex"]) {
    for (const asset of assets) {
      assert.deepEqual(
        res.body.quotes.find((q) => q.venue === venue && q.asset === asset),
        {
          venue,
          asset,
          price: 100,
          open: venue === "kraken" ? null : 80,
          high: 106,
          low: 78,
          volume: 12,
          bid: 99,
          ask: 101,
        },
      );
    }
  }
});

test("partial failures omit bad prices and preserve missing values and valid zero volume", async (t) => {
  const { fetchQuotes } = await quotesModule;
  t.mock.method(globalThis, "fetch", async (url) => {
    if (url.endsWith("/products/stats")) {
      return ok({ "BTC-USD": { stats_24hour: { last: "10", open: "bad", volume: "0" } } });
    }
    if (url.includes("bitfinex")) return ok([null, ["tETHUSD", 1, 0, 2, 0, -1, 0, 1.5]]);
    if (url.includes("bitstamp"))
      return ok([
        { market: "BTC/USD", last: "NaN" },
        { market: "SOL/USD", last: "100", market_type: "PERPETUAL" },
        { pair: "ETH/USD", last: "90", open: "70" },
      ]);
    if (url.includes("kraken"))
      return {
        ok: true,
        json: async () => {
          throw new Error("bad JSON");
        },
      };
    throw new Error("timeout");
  });
  const { quotes } = await fetchQuotes();
  assert.equal(quotes.length, 3);
  assert.deepEqual(quotes[0], {
    venue: "coinbase",
    asset: "BTC",
    price: 10,
    open: null,
    high: null,
    low: null,
    volume: 0,
    bid: null,
    ask: null,
  });
  assert.equal(quotes[1].open, null);
  assert.equal(quotes[2].open, 2.5);
});

test("all unavailable returns 503 without cached sample data, non-GET skips upstream", async (t) => {
  const { default: handler } = await quotesModule;
  const requests = t.mock.method(globalThis, "fetch", async () => ({ ok: false }));
  const res = response();
  await handler({ method: "POST" }, res);
  assert.equal(res.code, 405);
  assert.equal(res.headers.Allow, "GET");
  assert.equal(requests.mock.callCount(), 0);
  await handler({ method: "GET" }, res);
  assert.equal(res.code, 503);
  assert.equal(res.headers["Cache-Control"], "no-store");
  assert.deepEqual(res.body.quotes, []);
});
