const { test } = require("node:test");
const assert = require("node:assert/strict");
const { createHash } = require("node:crypto");
const { readFileSync } = require("node:fs");
const { gunzipSync } = require("node:zlib");

const archive = readFileSync(require.resolve("../../web/policy-study.csv.gz"));

function study(csv, scenarios) {
  return {
    csvSha256: createHash("sha256").update(csv).digest("hex"),
    csvRows: scenarios.reduce((n, s) => n + s.n, 0),
    scenarios,
  };
}

function checkSum(total, parts) {
  for (const [key, value] of Object.entries(total)) {
    if (key === "percent") continue;
    if (key === "largestAvoided" || key === "largestMissed") {
      const best = parts
        .map((row) => row[key])
        .filter(Boolean)
        .sort((a, b) => b.amount - a.amount || a.asOf - b.asOf)[0];
      assert.equal(value?.amount, best?.amount);
      assert.equal(value?.asOf, best?.asOf);
      continue;
    }
    const sum = parts.reduce((n, row) => n + row[key], 0);
    assert.ok(Math.abs(value - sum) < 1e-8, `${key}: ${value} vs ${sum}`);
  }
}

test("published archive loads once, retries failures and partitions every cutoff", async (t) => {
  const fetch = t.mock.method(globalThis, "fetch", async () => new Response(archive));
  const { loadSensitivity } = await import("../../web/policy-sensitivity.mjs");
  const { default: report } = await import("../../web/policy-data.mjs");
  assert.equal(fetch.mock.callCount(), 0);
  fetch.mock.mockImplementationOnce(async () => new Response(null, { status: 503 }));
  await assert.rejects(loadSensitivity(report), /503/);
  const [index, repeat] = await Promise.all([loadSensitivity(report), loadSensitivity(report)]);
  assert.equal(index, repeat);
  assert.equal(fetch.mock.callCount(), 2);

  const all = index.series();
  assert.equal(all.length, 41);
  assert.equal(all[0].currentTotal, all[0].awareTotal);
  assert.equal(all[0].overrides, 0);
  assert.equal(all[0].largestAvoided, null);
  assert.equal(all[0].largestMissed, null);
  assert.equal(all[0].avoidedTotal, 0);
  assert.equal(all[0].missedTotal, 0);
  assert.equal(all[20].awareLosses, 504);
  assert.ok(Math.abs(all[20].avoidedTotal - 81.61248388353553) < 1e-10);
  assert.ok(Math.abs(all[20].missedTotal - 132.0973934012766) < 1e-10);
  assert.deepEqual(all[20].largestAvoided, {
    asset: "DOGE",
    side: "sell",
    usd: 50000,
    profile: "entry",
    delay: 1000,
    order: 164,
    asOf: 1797618430346,
    amount: 8.418628355968437,
    quote: 0.5808528176763919,
    riskUsd: 0.6610848732523752,
    baseline: "bitstamp",
    choice: "single",
  });
  assert.deepEqual(all[20].largestMissed, {
    asset: "SUI",
    side: "buy",
    usd: 50000,
    profile: "active",
    delay: 1000,
    order: 1,
    asOf: 1797618671145,
    amount: 7.297616519073773,
    quote: 1.6848807141697502,
    riskUsd: 2.3260830407880264,
    baseline: "kraken",
    choice: "single",
  });
  for (const [i, expected] of [
    [20, [622, 173, 443, 6]],
    [40, [1309, 313, 990, 6]],
  ]) {
    const { overrides, avoided, missed, tied } = all[i];
    assert.deepEqual([overrides, avoided, missed, tied], expected);
  }
  const partitions = [
    [250, 1000].map((delay) => index.series({ delay })),
    ["early", "late"].map((period) => index.series({ period })),
    report.assets.map(({ asset }) => index.series({ asset })),
  ];
  for (const [i, row] of all.entries()) {
    assert.equal(row.percent, i * 5);
    assert.equal(row.matched, 33583);
    assert.equal(row.currentLosses, 677);
    assert.equal(row.currentTotal, all[0].currentTotal);
    assert.equal(row.awareLosses, 677 - row.avoided);
    assert.ok(Math.abs(row.awareTotal - row.currentTotal - (row.avoidedTotal - row.missedTotal)) < 1e-8);
    if (i) assert.ok(row.overrides >= all[i - 1].overrides);
    for (const parts of partitions)
      checkSum(
        row,
        parts.map((part) => part[i]),
      );
  }
});

test("100% reproduces each of the 192 published scenarios in isolation", async (t) => {
  const { loadSensitivity } = await import("../../web/policy-sensitivity.mjs");
  const { default: report } = await import("../../web/policy-data.mjs");
  const [header, ...lines] = gunzipSync(archive).toString().trimEnd().split(/\r?\n/);
  const groups = new Map();
  for (const line of lines) {
    const [asset, , side, usd, , delay, profile] = line.split(",", 7);
    const key = [asset, side, usd, delay, profile].join(",");
    if (!groups.has(key)) groups.set(key, []);
    groups.get(key).push(line);
  }
  let csv;
  t.mock.method(globalThis, "fetch", async () => new Response(csv));
  assert.equal(report.scenarios.length, 192);
  for (const s of report.scenarios) {
    const key = [s.asset, s.side, s.usd, s.delay, s.profile].join(",");
    csv = [header, ...groups.get(key)].join("\n");
    const index = await loadSensitivity(study(csv, [s]));
    const row = index.series({ asset: s.asset, delay: s.delay })[20];
    for (const key of ["matched", "avoided", "missed", "currentLosses", "awareLosses"]) {
      assert.equal(row[key], s[key]);
    }
    assert.equal(row.overrides, s.matchedOverrides);
    assert.ok(Math.abs(row.currentTotal - s.currentTotal) < 1e-8);
    assert.ok(Math.abs(row.awareTotal - s.awareTotal) < 1e-8);
  }
});

test("split time before exclusions, include equality, and never switch cold rows", async (t) => {
  const { loadSensitivity } = await import("../../web/policy-sensitivity.mjs");
  const csv = [
    "asset,asOf,side,usd,quantity,delay,profile,quote,riskUsd,reason,status,currentSavings",
    "BTC,5,buy,10000,1,250,entry,0,1,cold,complete,-5",
    "BTC,1,buy,10000,1,250,entry,0,1,risk,partial,",
    "BTC,2,buy,10000,1,250,entry,0,0,risk,complete,0",
    "BTC,3,buy,10000,1,250,entry,2,2,risk,complete,-3",
    "BTC,4,buy,10000,1,250,entry,3,2,edge,complete,7",
  ].join("\n");
  t.mock.method(globalThis, "fetch", async () => new Response(csv));
  const index = await loadSensitivity(
    study(csv, [{ asset: "BTC", side: "buy", usd: 10000, delay: 250, profile: "entry", n: 5 }]),
  );
  const early = index.series({ period: "early" });
  assert.equal(early[0].overrides, 0);
  assert.equal(early[1].matched, 1);
  assert.equal(early[1].tied, 1);
  assert.equal(early[1].largestAvoided, null);
  assert.equal(early[1].largestMissed, null);
  const late = index.series({ asset: "BTC", delay: 250, period: "late" });
  assert.equal(late[19].overrides, 0);
  assert.equal(late[20].awareTotal, 2);
  assert.equal(late[29].missed, 0);
  assert.equal(late[30].missed, 1);
  assert.equal(late[40].awareTotal, -5);
  assert.equal(late[40].avoidedTotal, 3);
  assert.equal(late[40].missedTotal, 7);
  assert.equal(late[40].largestAvoided.order, 3);
  assert.equal(late[40].largestMissed.order, 4);
  assert.equal(late[29].largestMissed, null);
  assert.equal(index.series({ delay: 1000 })[20].matched, 0);
});

test("equal effects prefer earlier orders then report order across different thresholds", async (t) => {
  const { loadSensitivity } = await import("../../web/policy-sensitivity.mjs");
  const csv = [
    "asset,asOf,side,usd,quantity,delay,profile,quote,riskUsd,reason,status,currentSavings,baseline,choice",
    "BTC,30,buy,10000,1,250,entry,1,2,risk,complete,-4,kraken,single",
    "BTC,10,buy,10000,1,250,entry,3,2,edge,complete,-4,bitstamp,keep",
    "ETH,10,buy,10000,1,250,entry,2,2,risk,complete,-4,coinbase,single",
  ].join("\n");
  t.mock.method(globalThis, "fetch", async () => new Response(csv));
  const scenarios = ["BTC", "ETH"].map((asset, i) => ({
    asset,
    side: "buy",
    usd: 10000,
    delay: 250,
    profile: "entry",
    n: 2 - i,
  }));
  const index = await loadSensitivity(study(csv, scenarios));
  const rows = index.series();
  assert.equal(rows[10].largestAvoided.asOf, 30);
  assert.equal(rows[20].largestAvoided.asset, "ETH");
  assert.equal(rows[30].largestAvoided.asset, "BTC");
  assert.equal(rows[30].largestAvoided.order, 1);
  assert.equal(rows[30].largestAvoided.choice, "keep");
  assert.equal(rows[30].avoidedTotal, 12);
  assert.equal(rows[30].missedTotal, 0);
  assert.equal(rows[30].largestMissed, null);
});

test("a decimal tie at 0.05× switches, while a one-digit edge stays split", async (t) => {
  const { loadSensitivity } = await import("../../web/policy-sensitivity.mjs");
  const csv = [
    "asset,asOf,side,usd,quantity,delay,profile,quote,riskUsd,reason,status,currentSavings",
    "BTC,1,buy,10000,1,250,entry,0.0145,0.29,risk,complete,-1",
    "BTC,2,buy,10000,1,250,entry,0.014500000000000002,0.29,risk,complete,3",
    "BTC,3,buy,10000,1,250,entry,0.00000001,0,edge,complete,5",
  ].join("\n");
  t.mock.method(globalThis, "fetch", async () => new Response(csv));
  const index = await loadSensitivity(
    study(csv, [{ asset: "BTC", side: "buy", usd: 10000, delay: 250, profile: "entry", n: 3 }]),
  );
  const rows = index.series();
  assert.equal(rows[0].overrides, 0);
  assert.equal(rows[1].avoided, 1);
  assert.equal(rows[1].missed, 0);
  assert.equal(rows[2].missed, 1);
  assert.equal(rows[40].overrides, 2);
});
