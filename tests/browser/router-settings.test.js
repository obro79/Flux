"use strict";
const test = require("node:test");
const assert = require("node:assert/strict");

let referenceFees, schedules, takerBps;
let feeLabel, parseRate, parseDelay, readSettings, writeSettings, restrictBooks;
test.before(async () => {
  ({ referenceFees, schedules, takerBps } = await import("../../web/router-fees.mjs"));
  ({ feeLabel, parseRate, parseDelay, readSettings, writeSettings, restrictBooks } =
    await import("../../web/router-settings.mjs"));
});

const read = (query) => readSettings(new URLSearchParams(query));
const all = ["coinbase", "kraken", "bitstamp", "bitfinex"];
const zero = { coinbase: 0, kraken: 0, bitstamp: 0, bitfinex: 0 };

test("each fee tier starts at its exact lower bound and stays local to its venue", () => {
  assert.deepEqual(referenceFees, { coinbase: 60, kraken: 80, bitstamp: 40, bitfinex: 0 });
  assert.deepEqual(
    all.map((id) => takerBps(id, 10000)),
    [40, 38, 30, 0],
  );
  for (const id of all) {
    const { tiers } = schedules[id];
    for (const [i, [minimum, rate]] of tiers.entries()) {
      assert.equal(takerBps(id, minimum), rate);
      if (i) assert.equal(takerBps(id, minimum - 0.01), tiers[i - 1][1]);
    }
    assert.equal(takerBps(id, Number.MAX_SAFE_INTEGER), tiers.at(-1)[1]);
  }
  for (const bad of [-1, "10000", null, Infinity, NaN]) assert.equal(takerBps("coinbase", bad), null);
  for (const bad of ["constructor", "unknown"]) assert.equal(takerBps(bad, 0), null);
});

test("fees accept hundredths of a basis point while delays require whole milliseconds", () => {
  assert.deepEqual(["0", ".29", "2.55", "1000.00"].map(parseRate), [0, 0.29, 2.55, 1000]);
  assert.deepEqual(["0", "250", "5000"].map(parseDelay), [0, 250, 5000]);
  for (const bad of ["", " ", " 1", "+2", "-1", "1e2", "2ms", "1.001", null, 0]) {
    assert.equal(parseRate(bad), null);
    assert.equal(parseDelay(bad), null);
  }
  assert.equal(parseRate("1000.01"), null);
  assert.equal(parseDelay("1.0"), null);
  assert.equal(parseDelay("5001"), null);
});

test("sharing pins the entry fees and preserves explicit zero fees", () => {
  const defaults = read("");
  assert.deepEqual(defaults, {
    fees: referenceFees,
    delays: { coinbase: 250, kraken: 250, bitstamp: 250, bitfinex: 250 },
    enabled: all,
  });
  assert.equal(feeLabel(defaults.fees), "Entry fees");
  for (const fees of [defaults.fees, zero]) {
    const params = new URLSearchParams("asset=ETH");
    writeSettings(params, { ...defaults, fees });
    assert.equal(params.get("asset"), "ETH");
    assert.equal(params.get("fees"), all.map((id) => fees[id]).join(","));
    assert.ok(!params.has("delays") && !params.has("venues"));
    assert.deepEqual(read(params.toString()), { ...defaults, fees });
  }
  assert.equal(feeLabel(zero), "Zero fees");
});

test("shared venue order is canonical and never changes fee or delay associations", () => {
  const settings = read("venues=bitfinex,kraken&fees=0,.29,1000,3.5&delays=0,5000,1,42");
  assert.deepEqual(settings.enabled, ["kraken", "bitfinex"]);
  assert.deepEqual(settings.fees, { coinbase: 0, kraken: 0.29, bitstamp: 1000, bitfinex: 3.5 });
  assert.deepEqual(settings.delays, { coinbase: 0, kraken: 5000, bitstamp: 1, bitfinex: 42 });
  assert.equal(feeLabel(settings.fees), "Custom fees");
  const params = new URLSearchParams();
  writeSettings(params, settings);
  assert.deepEqual(read(params.toString()), settings);
  const snapshot = Object.fromEntries(all.map((id) => [id, { state: "open", book: { id }, seen: 1 }]));
  const filtered = restrictBooks(snapshot, settings.enabled);
  assert.deepEqual(filtered.coinbase, { state: "excluded", book: null, seen: null });
  assert.deepEqual(filtered.bitstamp, filtered.coinbase);
  assert.equal(filtered.kraken, snapshot.kraken);
  assert.equal(filtered.bitfinex, snapshot.bitfinex);
  assert.equal(snapshot.coinbase.book.id, "coinbase");
});

test("malformed links remain invalid when reshared instead of falling back to defaults", () => {
  const defaults = read("");
  for (const [field, key, bad] of [
    ["fees", "fees", ["", "0,0,0,", "0,1,2", "0,1,2,3,4", "0,0,0,1.001", "0,0,0,0&fees=1,1,1,1"]],
    ["delays", "delays", ["", "1,,2,3", "1,2,3,5001", "1,2,3,4&delays=1,2,3,4"]],
    [
      "enabled",
      "venues",
      ["", "kraken", "kraken,kraken", "kraken,unknown", "kraken,bitfinex&venues=coinbase,bitstamp"],
    ],
  ]) {
    for (const value of bad) {
      const settings = read(key + "=" + value);
      assert.deepEqual(settings, { ...defaults, [field]: null }, value);
      const params = new URLSearchParams();
      writeSettings(params, settings);
      assert.deepEqual(read(params.toString()), settings);
    }
  }
  assert.equal(feeLabel(null), "Check fees");
});

test("restoring all venues and default delays clears overrides on an existing link", () => {
  const params = new URLSearchParams("asset=BTC&venues=kraken,coinbase&delays=1,2,3,4");
  writeSettings(params, read(""));
  assert.equal(params.get("asset"), "BTC");
  assert.ok(!params.has("venues") && !params.has("delays"));
  assert.deepEqual(readSettings(params), read(""));
});

test("tier labels require an exact fee match at every venue", () => {
  for (const [volume, label] of [
    [100000, "$100K tier"],
    [1e6, "$1M tier"],
  ]) {
    const fees = Object.fromEntries(all.map((id) => [id, takerBps(id, volume)]));
    assert.equal(feeLabel(fees), label);
    assert.equal(feeLabel({ ...fees, bitfinex: 0.01 }), "Custom fees");
  }
});

test("study deep links carry only exact four-venue BTC scenarios", async () => {
  const { studyLink, ids, perVenue } = await import("../../web/router-settings.mjs");
  const frame = {
    asset: "BTC",
    side: "buy",
    quantity: 5,
    fees: perVenue((id) => (id === "bitfinex" ? 0 : 18)),
  };
  assert.equal(studyLink(frame, ids), "/study.html?order=buy-5&profile=active");
  assert.equal(
    studyLink({ ...frame, side: "sell", fees: perVenue(() => 0) }, ids),
    "/study.html?order=sell-5&profile=zero",
  );
  for (const change of [
    { quantity: 2 },
    { asset: "DOGE" },
    { fees: perVenue(() => 12) },
    { side: "sell", quantity: 15 },
  ])
    assert.equal(studyLink({ ...frame, ...change }, ids), "/study.html");
  assert.equal(studyLink(frame, ids.slice(1)), "/study.html");
});
