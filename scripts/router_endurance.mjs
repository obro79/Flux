// Verify a single run from tests/browser/router-endurance.cjs, including its last short cycle.
// node scripts/router_endurance.mjs RUN.jsonl[.gz]
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { pathToFileURL } from "node:url";
import { gunzipSync } from "node:zlib";

const natural = (n) => Number.isSafeInteger(n) && n >= 0;
const metric = (n) => Number.isFinite(n) && n >= 0;
const viewports = [1440, 390, 1024, 360, 1280, 768, 320, 1366];
// Bitfinex can pause. The other sockets send on updates 0, 1, 2, ...,
// 0, 3, 6, ... and 0, 5, 10, ... respectively.
const uninterruptedFrames = (n) => n + Math.ceil(n / 3) + Math.ceil(n / 5);
// Number of scheduled actions strictly before the given check counter.
const before = (second, phase, period = 90) => Math.max(0, Math.ceil((second - phase) / period));

export function summarizeEndurance(text) {
  const rows = text
    .trimEnd()
    .split(/\r?\n/)
    .map((line) => JSON.parse(line));
  const footer = rows.pop();
  const first = rows[0],
    last = rows.at(-1);
  assert(first?.reason === "start" && last?.reason === "finish", "Expected one complete endurance run");
  assert(
    metric(footer.runTime) && footer.runTime >= footer.elapsed && !("reason" in footer),
    "Missing run footer",
  );
  assert.deepEqual(footer.stats, last.stats, "Footer counters differ from finish");
  const { checks } = footer.stats;
  assert(natural(checks) && checks > 0 && last.elapsed >= checks, "Invalid run duration");

  const widths = new Set();
  const gc = [];
  let ticks = 0,
    stale = 0,
    threeOfFourSamples = 0,
    sampledRecoveries = 0;
  let allocationMismatches = 0,
    overflowMismatches = 0;
  let previous;
  for (const [i, row] of [...rows, footer].entries()) {
    const label = "Invalid endurance record at line " + (i + 1);
    assert(!("failure" in row) && Array.isArray(row.errors) && !row.errors.length, label);
    assert(metric(row.elapsed) && new Date(row.at).toISOString() === row.at, label);
    if (previous) {
      assert(row.at >= previous.at && row.elapsed >= previous.elapsed, label);
      assert(
        row.elapsed - previous.elapsed <= 31 && Date.parse(row.at) - Date.parse(previous.at) <= 31000,
        "Sample gap exceeds 31 seconds",
      );
    }
    if (row === footer) break;
    assert(!("runTime" in row), label);
    const s = row.stats;
    const t = s.checks;
    assert(natural(t) && t <= checks && (!previous || t > previous.stats.checks), label);
    // A late sample is fine. A sample cannot precede its scheduled second.
    assert(row.elapsed + 0.01 >= t, label);
    // The runner logs each sample before incrementing checks. A final short
    // cycle skips the entire outage unless it also has time to verify recovery.
    if (row === first) assert(t === 0 && row.state === "4/4 Live", label);
    else if (row === last) assert(t === checks && row.state === "4/4 Live", label);
    else if (row.reason === "tick") {
      assert(t === 2 + 30 * ticks && row.state === "4/4 Live", label);
      ticks++;
    } else if (row.reason === "stale") {
      assert(t === 56 + 90 * stale && row.state === "3/4 Live", label);
      stale++;
    } else assert(row.reason === "afterGC" && t === 89 + 300 * gc.length, label);

    const prior = previous?.stats.updates ?? 0;
    assert(natural(s.frames) && natural(s.updates) && s.updates >= prior, label);
    const periodic = uninterruptedFrames(s.updates) - uninterruptedFrames(prior);
    const bitfinex = s.frames - (previous?.stats.frames ?? 0) - periodic;
    const possible = Math.ceil(s.updates / 2) - Math.ceil(prior / 2);
    assert(bitfinex >= 0 && bitfinex <= possible, label);
    if (previous && t - previous.stats.checks >= 2) assert(s.updates > prior, "No market updates");
    assert(s.snapshots === i + 1 && s.layoutFailures === 0 && s.stale === stale, label);
    assert(s.freezes === before(t, 10) && s.inspections === before(t, 17) && s.runs === before(t, 24), label);
    assert(s.recoveries === before(t, 64), label);

    // A resize happens at second 6 of each cycle. "finish" is recorded
    // after the last completed second, before the next one would begin.
    const second = row === last ? t - 1 : t;
    const cycle = Math.max(0, Math.floor((second - 6) / 90));
    assert.equal(row.width, viewports[cycle % viewports.length], "Wrong viewport at line " + (i + 1));
    assert(natural(row.overflow), label);
    widths.add(row.width);
    assert(["3/4 Live", "4/4 Live"].includes(row.state), label);
    if (row.state === "3/4 Live") threeOfFourSamples++;
    else if (previous?.state === "3/4 Live") sampledRecoveries++;
    assert(Array.isArray(row.allocations) && row.allocations.length === 4, label);
    // A silent venue must drop out of the allocation, even if the total
    // still adds up. Bitfinex is the fourth row in this fixture.
    assert(!row.allocations.slice(0, 3).includes("—"), label);
    assert.equal(row.allocations[3] === "—", row.state === "3/4 Live", label);
    const sum = row.allocations.reduce((total, value) => {
      assert(typeof value === "string" && (value === "—" || /^\d+(\.\d+)?$/.test(value)), label);
      return total + (value === "—" ? 0 : Number(value));
    }, 0);
    if (row.allocation !== 3 || sum !== row.allocation) allocationMismatches++;
    if (row.overflow !== 0) overflowMismatches++;

    const { count, total, max } = row.longs;
    assert(natural(count) && metric(max) && metric(total) && total >= max, label);
    assert(count ? max >= 50 && total >= count * 50 && total <= count * max : total === 0, label);
    if (previous)
      assert(
        ["count", "total", "max"].every((k) => row.longs[k] >= previous.longs[k]),
        label,
      );
    const { JSHeapUsedSize: heapBytes, Nodes: nodes, JSEventListeners: listeners } = row;
    assert([heapBytes, nodes, listeners].every(natural), label);
    assert([row.Documents, row.LayoutCount, row.RecalcStyleCount, row.JSHeapTotalSize].every(natural), label);
    assert(metric(row.TaskDuration) && heapBytes <= row.JSHeapTotalSize, label);
    if (row.reason === "afterGC" || row === last) gc.push({ heapBytes, nodes, listeners });
    previous = row;
  }

  assert(ticks === before(checks, 2, 30) && gc.length === before(checks, 89, 300) + 1, "Missing samples");
  assert(
    stale === last.stats.recoveries && sampledRecoveries === stale,
    "Unmatched stale or recovery events",
  );
  assert(!allocationMismatches && !overflowMismatches, "Allocation or overflow mismatch");
  return {
    start: first.at,
    end: footer.at,
    elapsedSeconds: footer.elapsed,
    ...footer.stats,
    widths: [...widths].sort((a, b) => a - b),
    threeOfFourSamples,
    sampledRecoveries,
    allocationMismatches,
    overflowMismatches,
    longTasks: last.longs,
    postGC: { count: gc.length, first: gc[0], last: gc.at(-1) },
  };
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  try {
    const path = process.argv[2];
    assert(
      process.argv.length === 3 && /\.jsonl(\.gz)?$/.test(path),
      "Usage: node scripts/router_endurance.mjs PATH.jsonl[.gz]",
    );
    const bytes = readFileSync(path);
    const text = new TextDecoder("utf-8", { fatal: true }).decode(
      path.endsWith(".gz") ? gunzipSync(bytes) : bytes,
    );
    console.log(JSON.stringify(summarizeEndurance(text), null, 2));
  } catch (error) {
    console.error(error.message);
    process.exitCode = 1;
  }
}
