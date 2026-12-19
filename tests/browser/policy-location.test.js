const { test } = require("node:test");
const assert = require("node:assert/strict");

const markets = new Set(["LINK", "SOL"]);

test("market and time block check is shareable inside the risk test", async () => {
  const { readLocation, reportSearch } = await import("../../web/policy-location.mjs");
  const read = (search) => readLocation(new URLSearchParams(search), markets);
  const state = read("?view=risk&leave=1&asset=SOL&weight=35&delay=250&period=late");
  assert.equal(state.risk.leave, true);
  assert.deepEqual(read(reportSearch(state)).risk, state.risk);
  assert.equal(read("?view=risk&leave=true").risk.leave, false);
  assert.equal(read("?view=all&leave=1").risk.leave, false);
});

test("a share link points at one recording, while changing runs resets only the row index", async () => {
  const { recordingSearch } = await import("../../web/policy-location.mjs");
  for (const key of ["order", "switch"]) {
    const start = "?asset=SOL&detail=1&delay=250&" + key + "=77";
    const share = recordingSearch(start, true);
    assert.equal(share, start + "&run=repeat");
    assert.equal(recordingSearch(share, false, true), start.replace("77", "1"));
    assert.equal(recordingSearch(share, true), share);
  }
  const weight = "?view=risk&weight=150&delay=1000&asset=ETH&period=late";
  assert.equal(recordingSearch(weight, true, true), weight + "&run=repeat");
});

test("inspection URL retains chart measure, heatmap and matched cohort", async () => {
  const { readLocation, reportSearch } = await import("../../web/policy-location.mjs");
  const params = new URLSearchParams("view=matrix&asset=SOL&delay=250&usd=50000&profile=entry&side=sell&switch=7&series=each&cohort=LINK");
  const view = readLocation(params, markets);
  assert.equal(view.position, 7);
  assert.equal(view.cohort, "LINK");
  assert.equal(view.series, "each");
  assert.equal(view.detail, false);
  assert.deepEqual(view.selection, { delay: 250, usd: 50000, profile: "entry", side: "sell" });
  assert.deepEqual(readLocation(new URLSearchParams(reportSearch(view)), markets), view);
});

test("a selected market without switches stays in the market list after reload", async () => {
  const { readLocation, reportSearch } = await import("../../web/policy-location.mjs");
  const state = readLocation(new URLSearchParams("asset=LINK"), markets);
  assert.equal(state.detail, true);
  const saved = reportSearch({ ...state, position: null, detail: false });
  assert.equal(readLocation(new URLSearchParams(saved), markets).detail, false);
});

test("untrusted values never become report selections or provenance text", async () => {
  const { readLocation, reportSearch } = await import("../../web/policy-location.mjs");
  const params = new URLSearchParams("from=router&fallback=delay,junk,fees&asset=bad&usd=50&side=x&cohort=bad&view=constructor&switch=NaN&series=x");
  const state = readLocation(params, markets);
  assert.deepEqual(state.selection, { delay: 1000, usd: 10000, profile: "active", side: "buy" });
  assert.equal(state.asset, null);
  assert.equal(state.view, "markets");
  assert.equal(state.position, 1);
  assert.equal(state.cohort, "");
  assert.equal(state.series, "net");
  assert.deepEqual(state.origin, ["fees", "delay"]);
  assert.doesNotMatch(reportSearch({ ...state, asset: "SOL" }), /junk|bad|constructor/);
});
