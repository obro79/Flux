"use strict";
const test = require("node:test");
const assert = require("node:assert/strict");

let policyLink, policyOriginNote, liveRouteLink, recordedRates, readSettings, report;
test.before(async () => {
  ({ policyLink, policyOriginNote, liveRouteLink, recordedRates } = await import("../../web/benchmark-links.mjs"));
  ({ readSettings } = await import("../../web/router-settings.mjs"));
  ({ default: report } = await import("../../web/policy-data.mjs"));
});

const params = (link) => new URL(link, "https://example.org").searchParams;
const selection = { side: "sell", delay: 1000, profile: "active" };
const frame = {
  asset: "ETH",
  side: "sell",
  quantity: 4321.123,
  fees: { coinbase: 18, kraken: 18, bitstamp: 18, bitfinex: 0 },
  delays: { coinbase: 1000, kraken: 1000, bitstamp: 1000, bitfinex: 1000 },
};
const all = Object.keys(frame.fees);

test("recorded scenarios round-trip through Router with a fixed USD starting filter", () => {
  assert.deepEqual(recordedRates, { entry: [60, 80, 40, 0], active: [18, 18, 18, 0] });
  for (const scenario of report.scenarios) {
    const { asset, side, profile, delay, switches } = scenario;
    const live = params(liveRouteLink(scenario, asset, null));
    assert.equal(live.get("view"), "router");
    assert.equal(live.get("policy"), "aware");
    assert.equal(live.has("size"), false);
    const settings = readSettings(live);
    const link = policyLink({ ...Object.fromEntries(live), ...settings }, settings.enabled);
    assert.ok(link.startsWith("/policy.html?"));
    assert.deepEqual(Object.fromEntries(params(link)), {
      asset, side, profile, delay: String(delay), usd: "10000", from: "router",
    });
    assert.match(policyOriginNote(params(link)), /USD.*quantity/);
    for (const record of switches) {
      const quantity = record[5];
      assert.equal(Number(params(liveRouteLink(scenario, asset, quantity)).get("size")), quantity);
    }
  }
});

test("only unsupported dimensions change and no custom values leak", () => {
  for (const fees of [null, { ...frame.fees, kraken: 17.99 }, { ...frame.fees, bitfinex: "0" }]) {
    for (const delays of [null, { ...frame.delays, coinbase: 999 }, Object.fromEntries(all.map(id => [id, 50]))]) {
      for (const enabled of [null, all.slice(1), [...all.slice(1), "kraken"]]) {
        const query = params(policyLink({ ...frame, fees, delays }, enabled));
        assert.deepEqual(Object.fromEntries(query), {
          asset: "ETH", side: "sell", profile: "entry", delay: "250", usd: "10000",
          from: "router", fallback: "fees,delay,venues",
        });
        assert.match(policyOriginNote(query), /entry fees.*250 ms.*all four venues/);
      }
    }
  }
  const feesOnly = params(policyLink({ ...frame, fees: null }, all));
  assert.equal(feesOnly.get("delay"), "1000");
  assert.equal(feesOnly.get("fallback"), "fees");
  const delayOnly = params(policyLink({ ...frame, delays: null }, all));
  assert.equal(delayOnly.get("profile"), "active");
  assert.equal(delayOnly.get("fallback"), "delay");
  assert.equal(params(policyLink(frame, all.slice(1))).get("fallback"), "venues");
});

test("generic links stay neutral and origin text never reflects arbitrary query values", () => {
  assert.equal(policyOriginNote(params("/policy.html?fallback=fees")), "");
  assert.doesNotMatch(policyOriginNote(params("/policy.html?from=router&fallback=delay,injected")), /injected/);
  assert.equal(policyLink({ ...frame, side: "bad" }, all), "/policy.html");
  assert.equal(policyLink({ ...frame, asset: "__proto__" }, all), "/policy.html");
});

test("live sizes must round-trip exactly in plain decimal notation", () => {
  const size = (quantity) => params(liveRouteLink(selection, "BTC", quantity)).get("size");
  assert.equal(size(1e-8), "0.00000001");
  assert.equal(size(1e9), "1000000000");
  assert.equal(size(0.12345678), "0.12345678");
  for (const invalid of [0, -1, 1e-9, 0.123456789, NaN, Infinity, 1e9 + 1, "1", null, undefined])
    assert.equal(size(invalid), null);
});
