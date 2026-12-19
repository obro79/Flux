import { openSync, fstatSync, closeSync, readSync } from "node:fs";
import { MAX_RECEIPT_BYTES, verifyReceipt } from "../web/router-receipt.mjs";
import { policyCSV, trialComparison } from "../web/router-policy-trials.mjs";
import { isSweep } from "../web/router-replay-scenario.mjs";
import { summarizeTrials, trialCSV } from "../web/router-trials.mjs";

function readReceipt(path) {
  const fd = openSync(path, "r");
  try {
    const stat = fstatSync(fd);
    if (!stat.isFile() || stat.size > MAX_RECEIPT_BYTES) throw new Error("Expected a file up to 2 MiB");
    const bytes = Buffer.alloc(MAX_RECEIPT_BYTES + 1);
    let used = 0;
    while (used < bytes.length) {
      const n = readSync(fd, bytes, used, bytes.length - used);
      if (!n) break;
      used += n;
    }
    if (used > MAX_RECEIPT_BYTES) throw new Error("Receipt too large");
    return new TextDecoder("utf-8", { fatal: true }).decode(bytes.subarray(0, used));
  } finally {
    closeSync(fd);
  }
}

const args = process.argv.slice(2);
const flags = args.filter((arg) => arg.startsWith("-"));
const paths = args.filter((arg) => !arg.startsWith("-"));
const [mode] = flags;
if (paths.length !== 1 || !paths[0] || flags.length > 1 || (mode && !["--csv", "--policy-csv"].includes(mode))) {
  console.error("Usage: node scripts/verify_execution.mjs <file> [--csv | --policy-csv]");
  process.exitCode = 2;
} else {
  try {
    const trials = verifyReceipt(readReceipt(paths[0]));
    const paired = trials.every((trial) => trial.decision);
    if (mode === "--csv") process.stdout.write(trialCSV(trials));
    else if (mode === "--policy-csv") {
      if (!paired) throw new Error("A v1 receipt has no policy evidence. Use a paired v2 receipt for --policy-csv.");
      process.stdout.write(policyCSV(trials));
    } else {
      const s = summarizeTrials(trials);
      console.log(
        `${s.total} trials, ${s.complete} complete, ${s.noBaseline} no baseline, ${s.partial} partial, ${s.unavailable} unavailable.`,
      );
      if (paired) {
        const { matched, overrides, avoided, missed } = trialComparison(trials);
        if (isSweep(trials)) console.log(`One decision evaluated at ${trials.length} delay horizons.`);
        console.log(
          `Verified policy CSV. ${matched} comparable pairs, ${overrides} route changes, ${avoided} losses avoided, ${missed} gains missed.`,
        );
      }
      console.log(
        "Recomputed simulation matches the saved CSV. Feed origin and timestamps are unauthenticated.",
      );
    }
  } catch (error) {
    console.error(error.code ? "Cannot read receipt file." : error.message);
    process.exitCode = 1;
  }
}
