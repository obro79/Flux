"use strict";
const { test } = require("node:test");
const assert = require("node:assert/strict");
const { createHash } = require("node:crypto");
const { readFileSync } = require("node:fs");
const { join } = require("node:path");
const { gunzipSync } = require("node:zlib");

const results = join(__dirname, "../../docs/results");
const { runs } = JSON.parse(readFileSync(join(results, "router-endurance.json"), "utf8"));
const readLog = (name) => gunzipSync(readFileSync(join(results, "router-endurance", name + ".jsonl.gz")));

test("each router endurance summary can be recomputed from a separate complete run", async () => {
  const { summarizeEndurance } = await import("../../scripts/router_endurance.mjs");
  const lengths = { development: 8820, candidate: 1800, release: 1080 };
  assert.deepEqual(Object.keys(runs).sort(), Object.keys(lengths).sort());
  for (const [name, seconds] of Object.entries(lengths)) {
    const raw = readLog(name);
    const { summary, log, sha256 } = runs[name];
    assert.equal(log, "router-endurance/" + name + ".jsonl.gz");
    assert.equal(createHash("sha256").update(raw).digest("hex"), sha256);
    assert.deepEqual(summarizeEndurance(raw.toString("utf8")), summary);
    assert.equal(summary.checks, seconds);
    assert.deepEqual(summary.widths, [320, 360, 390, 768, 1024, 1280, 1366, 1440]);
    for (const counter of ["stale", "recoveries", "sampledRecoveries", "freezes", "inspections", "runs"]) {
      assert.equal(summary[counter], seconds / 90, name + " " + counter);
    }
  }
});

function mutate(raw, change) {
  const records = raw
    .toString("utf8")
    .trimEnd()
    .split("\n")
    .map((line) => JSON.parse(line));
  change(records);
  return records.map((record) => JSON.stringify(record)).join("\n");
}

test("an incomplete run, hidden error or inconsistent counters cannot count as a pass", async () => {
  const { summarizeEndurance } = await import("../../scripts/router_endurance.mjs");
  const raw = readLog("release");
  const faults = {
    truncated: (rows) => rows.pop(),
    concatenated: (rows) => rows.push(...rows),
    gap: (rows) => rows.splice(2, 1),
    error: (rows) => rows[1].errors.push("page error"),
    timeout: (rows) => (rows.at(-1).failure = "watchdog"),
    missingFreeze: (rows) => rows[2].stats.freezes--,
    missedFrames: (rows) => (rows[1].stats.frames = 0),
    wrongViewport: (rows) => (rows[0].width = 390),
    footer: (rows) => rows.at(-1).stats.recoveries--,
    impossibleHeap: (rows) => (rows[0].JSHeapUsedSize = rows[0].JSHeapTotalSize + 1),
  };
  for (const [fault, change] of Object.entries(faults)) {
    assert.throws(() => summarizeEndurance(mutate(raw, change)), { name: "AssertionError" }, fault);
  }
});

test("the stale venue must leave the allocation even when all rows still total 3 BTC", async () => {
  const { summarizeEndurance } = await import("../../scripts/router_endurance.mjs");
  const raw = readLog("release");
  function stale(change) {
    return mutate(raw, (rows) => change(rows.find((row) => row.reason === "stale")));
  }
  const retained = stale((row) => (row.allocations = ["1", "1", "0", "1"]));
  const short = stale((row) => (row.allocations = ["1", "1", "0", "—"]));
  const overflow = stale((row) => (row.overflow = 1));
  assert.throws(() => summarizeEndurance(retained), /Invalid endurance record/);
  assert.throws(() => summarizeEndurance(short), /Allocation or overflow/);
  assert.throws(() => summarizeEndurance(overflow), /Allocation or overflow/);
});
