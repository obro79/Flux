const { before, test } = require("node:test");
const assert = require("node:assert/strict");

let scenarioHash, readScenario, recording, ScenarioError, ids, perVenue;
before(async () => {
  ({ scenarioHash, readScenario, recording, ScenarioError } = await import("../../web/replay-link.mjs"));
  ({ ids, perVenue } = await import("../../web/router-settings.mjs"));
});

test("built-in examples preserve selected horizon, rates and every valid subset without copying books", () => {
  const fees = { coinbase: 1.01, kraken: 80, bitstamp: 18.25, bitfinex: 0 };
  const delays = { coinbase: 2000, kraken: 100, bitstamp: 250, bitfinex: 0 };
  for (const kind of ["decision", "replay"]) {
    for (let index = 0; index < 7; index++) {
      for (let mask = 0; mask < 16; mask++) {
        const enabled = ids.filter((_, i) => mask & (1 << i));
        if (enabled.length < 2) continue;
        const settings = { index, fees, mix: { enabled, delays } };
        const hash = scenarioHash(kind, { ...settings, history: "private", book: "private" });
        assert.equal(recording(hash), kind);
        assert(!hash.includes("private") && hash.length < 160);
        assert.deepEqual(readScenario(hash), settings);
      }
    }
  }
});

test("bare links keep the original fees, default to one second and allow zero delay and zero fees", () => {
  const base = { index: 5, fees: null, mix: null };
  assert.deepEqual(readScenario("#replay"), base);
  assert.equal(scenarioHash("decision", base), "#decision");
  assert.deepEqual(readScenario("#decision?fees=0,0,0,0&delay=0"), { ...base, index: 0, fees: perVenue(() => 0) });
  assert.equal(recording("#decision-old"), null);
  assert.throws(() => scenarioHash("local", base), ScenarioError);
});

test("invalid or ambiguous settings fail instead of substituting a different decision", () => {
  for (const query of [
    "delay=", "delay=37", "delay=50&delay=50", "delay=-0", "fees=1,2,3",
    "fees=1,2,3,", "fees=1,2,3,4.567", "fees=1001,1,1,1", "delays=250,50,0,60",
    "venues=coinbase,kraken", "delays=0,0,0,0&venues=coinbase",
    "delays=0,0,0,0&venues=kraken,kraken", "delays=0,0,0,0&venues=coinbase,unknown",
    "asset=ETH", "history=foo", "delay=0" + "&".repeat(513),
  ]) assert.throws(() => readScenario("#decision?" + query), ScenarioError, query);
});
