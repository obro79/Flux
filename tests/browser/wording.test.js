const { test } = require("node:test");
const assert = require("node:assert/strict");
const { readFileSync } = require("node:fs");
const { join } = require("node:path");

const web = join(__dirname, "../../web");
const read = (name) => readFileSync(join(web, name), "utf8");
const load = async (name) => (await import(`../../web/${name}`)).default;

test("the replay notes quote the study and the benchmark correctly", async () => {
  const text = read("router-replay-view.mjs");
  const study = await load("study-data.mjs");
  const { paired } = study.scenarios.find(
    (row) => row.side === "buy" && row.quantity === 5 && row.profile === "active" && row.delay === 1000,
  );
  const [, lost, all] = text.match(/In the study, ([\d,]+) of ([\d,]+) orders/);
  assert.deepEqual([lost, all], [paired.losses, paired.n].map((n) => n.toLocaleString("en-US")));

  assert.match(text, /In both benchmark recordings a switch missed a gain more often/);
  for (const name of ["policy-data.mjs", "policy-repeat.mjs"]) {
    const { scenarios } = await load(name);
    const sum = (key) => scenarios.reduce((total, row) => total + row[key], 0);
    assert.ok(sum("missed") > sum("avoided"), name);
  }
});

test("the worst 5% holds only losses and zeros, so a switch cannot make it worse", async () => {
  const { gunzipSync } = require("node:zlib");
  assert.match(read("policy.html"), /The worst 5% could not get worse either/);
  for (const name of ["policy-study.csv.gz", "policy-repeat.csv.gz"]) {
    const [header, ...lines] = gunzipSync(readFileSync(join(web, name))).toString().trim().split(/\r?\n/);
    const quote = header.split(",").indexOf("currentSavings");
    const aware = header.split(",").indexOf("awareSavings");
    const pairs = lines.map((line) => line.split(",")).filter((row) => row[quote] && row[aware]);
    assert.ok(pairs.filter((row) => Number(row[quote]) <= 0).length >= Math.ceil(pairs.length / 20), name);
    for (const row of pairs) assert.ok(row[aware] === row[quote] || Number(row[aware]) === 0, name);
  }
});
