"use strict";
const test = require("node:test");
const assert = require("node:assert/strict");
const { spawnSync } = require("node:child_process");
const { mkdtempSync, readFileSync, rmdirSync, unlinkSync, writeFileSync } = require("node:fs");
const { tmpdir } = require("node:os");
const { join } = require("node:path");

const cli = join(__dirname, "../../scripts/verify_execution.mjs");
const v1 = join(__dirname, "../../web/router-example.json");
const v2 = join(__dirname, "../../web/router-decision-example.json");
const receipt = (file) => JSON.parse(readFileSync(file, "utf8"));

function run(...args) {
  const result = spawnSync(process.execPath, [cli, ...args]);
  assert.ifError(result.error);
  return result;
}

function reject(args, status, message) {
  const result = run(...args);
  assert.equal(result.status, status);
  assert.equal(result.stdout.length, 0);
  assert.match(result.stderr.toString(), message);
}

test("verified exports contain only the saved CSV bytes, including CRLF", () => {
  for (const file of [v1, v2]) {
    const data = receipt(file);
    const trial = run(file, "--csv");
    assert.equal(trial.status, 0, trial.stderr.toString());
    assert.deepEqual(trial.stdout, Buffer.from(data.expectedCSV));
  }
  const policy = run(v2, "--policy-csv");
  assert.equal(policy.status, 0, policy.stderr.toString());
  assert.deepEqual(policy.stdout, Buffer.from(receipt(v2).expectedPolicyCSV));
  reject([v1, "--policy-csv"], 1, /v1.*v2/);
});

test("only paired receipts summarize policy outcomes across one decision's horizons", () => {
  for (const file of [v1, v2]) {
    const result = run(file);
    assert.equal(result.status, 0, result.stderr.toString());
    const report = result.stdout.toString();
    assert.equal(report.split("\n")[0], "7 trials, 7 complete, 0 no baseline, 0 partial, 0 unavailable.");
    assert.match(report, /unauthenticated/);
    if (file === v1) assert.doesNotMatch(report, /policy/i);
    else {
      assert.match(report, /One decision evaluated at 7 delay horizons/);
      assert.match(report, /7 comparable pairs, 2 route changes, 2 losses avoided, 0 gains missed/);
    }
  }
});

test("tampering with either saved result blocks both exports and the size limit still applies", (t) => {
  const dir = mkdtempSync(join(tmpdir(), "flux-verify-"));
  const file = join(dir, "receipt.json");
  t.after(() => {
    unlinkSync(file);
    rmdirSync(dir);
  });
  for (const key of ["expectedPolicyCSV", "expectedCSV"]) {
    const data = receipt(v2);
    data[key] += "x";
    writeFileSync(file, JSON.stringify(data));
    for (const option of ["--policy-csv", "--csv"]) reject([file, option], 1, /CSV differs/);
  }
  writeFileSync(file, Buffer.alloc(2 * 1024 * 1024 + 1));
  reject([file, "--policy-csv"], 1, /2 MiB/);
});

test("missing files, unknown modes and extra flags fail before verification", () => {
  for (const args of [
    [], ["--policy-csv"], ["--off"], [v1, v2], [v2, "--off"],
    [v2, "--csv", "--policy-csv"], [v2, "--policy-csv", "--policy-csv"],
  ]) reject(args, 2, /Usage:.*--policy-csv/);
});
