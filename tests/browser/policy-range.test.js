const { test } = require("node:test");
const assert = require("node:assert/strict");
const { execFileSync } = require("node:child_process");
const { join } = require("node:path");

const root = join(__dirname, "../..");
const load = async () => ({
  ...(await import("../../web/policy-range.mjs")),
  first: (await import("../../web/policy-data.mjs")).default,
  repeat: (await import("../../web/policy-repeat.mjs")).default,
});

test("the ranges on the page are the ones scripts.policy_range prints", async () => {
  const { rangeOf, first, repeat } = await load();
  const output = execFileSync("python3", ["-B", "-m", "scripts.policy_range"], { cwd: root, encoding: "utf8" });
  const printed = [...output.matchAll(/cents per order: .*95% range (\S+) to (\S+)/g)];
  assert.deepEqual(
    printed.map(([, low, high]) => [Number(low), Number(high)]),
    [rangeOf(first), rangeOf(repeat)],
  );
});

test("only the first change is called different from zero, and an unknown recording has no range", async () => {
  const { rangeOf, rangeText, rangeVerdict, first, repeat } = await load();
  assert.equal(rangeText(rangeOf(first)), "−0.29¢ to −0.02¢");
  assert.equal(rangeText(rangeOf(repeat)), "−9.8¢ to +7.7¢");
  assert.match(rangeVerdict(rangeOf(first)), /−0\.29¢ to −0\.02¢, only just outside/);
  assert.match(rangeVerdict(rangeOf(repeat)), /cannot be told from zero/);
  assert.equal(rangeOf({ csvSha256: "another recording" }), null);
  assert.equal(rangeText(null), "—");
});

test("a switch never adds a loss in either recording", async () => {
  const { first, repeat } = await load();
  for (const { scenarios } of [first, repeat])
    for (const row of scenarios) assert.equal(row.currentLosses - row.awareLosses, row.avoided);
});
