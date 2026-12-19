// The packer writes only numbers, booleans and fixed identifiers, so no
// cells need CSV quoting. Retain line slices and type only the selected set.
const archives = new WeakMap();
const strings = new Set(["asset", "side", "profile", "baseline", "choice", "reason", "status"]);

function key({ asset, side, usd, delay, profile }) {
  return [asset, side, usd, delay, profile].join(",");
}

function parse(columns, line) {
  const cells = line.split(",");
  const row = {};
  columns.forEach((name, i) => {
    const value = cells[i];
    if (value === "") row[name] = null;
    else if (strings.has(name)) row[name] = value;
    else if (name.endsWith("Full")) row[name] = value === "true";
    else row[name] = Number(value);
  });
  return row;
}

export const archivePath = (report) => report.repeat ? "./policy-repeat.csv.gz" : "./policy-study.csv.gz";

async function readArchive(report) {
  const { csvSha256, csvRows } = report;
  const response = await fetch(new URL(archivePath(report), import.meta.url));
  if (!response.ok) throw new Error(`Order archive returned HTTP ${response.status}`);
  let bytes = new Uint8Array(await response.arrayBuffer());
  // Hosting may already have decoded the content encoding.
  if (bytes[0] === 0x1f && bytes[1] === 0x8b) {
    const stream = new Blob([bytes]).stream().pipeThrough(new DecompressionStream("gzip"));
    bytes = new Uint8Array(await new Response(stream).arrayBuffer());
  }
  const digest = await crypto.subtle.digest("SHA-256", bytes);
  const hex = Array.from(new Uint8Array(digest), (b) => b.toString(16).padStart(2, "0")).join("");
  if (hex !== csvSha256) throw new Error("Order archive checksum mismatch");

  const lines = new TextDecoder().decode(bytes).trimEnd().split(/\r?\n/);
  if (lines.length !== csvRows + 1) throw new Error("Order archive row count mismatch");
  const groups = new Map();
  for (let i = 1; i < lines.length; i++) {
    const [asset, , side, usd, , delay, profile] = lines[i].split(",", 7);
    const id = key({ asset, side, usd, delay, profile });
    if (!groups.has(id)) groups.set(id, []);
    groups.get(id).push(lines[i]);
    if (i % 4096 === 0) await new Promise((resolve) => setTimeout(resolve, 0));
  }
  return { columns: lines[0].split(","), groups };
}

export async function loadOrders(report, scenario) {
  const id = key(scenario);
  const expected = scenario.n;
  if (!archives.has(report)) {
    archives.set(report, readArchive(report).catch((error) => {
      archives.delete(report);
      throw error;
    }));
  }
  const { columns, groups } = await archives.get(report);
  const lines = groups.get(id) ?? [];
  if (lines.length !== expected) throw new Error("Scenario row count mismatch");
  const rows = lines.map((line) => parse(columns, line)).sort((a, b) => a.asOf - b.asOf);
  if (rows.some((row, i) => i > 0 && row.asOf === rows[i - 1].asOf)) {
    throw new Error("Duplicate order timestamp");
  }
  return rows;
}
