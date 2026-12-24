// Rebuild the tour's figures from the same verified receipt as /study.html#decision.
import assert from "node:assert/strict";
import { readFile, writeFile } from "node:fs/promises";
import { pathToFileURL } from "node:url";
import { venues } from "../web/catalog.mjs";
import { scoreChoice } from "../web/router-policy.mjs";
import { verifyReceipt } from "../web/router-receipt.mjs";

const source = new URL("../web/router-decision-example.json", import.meta.url);
const money = (usd, digits = 2) => (usd < 0 ? "−" : "") + "$" + Math.abs(usd).toFixed(digits);
const duration = (ms) => (ms >= 1000 ? ms / 1000 + " s" : ms + " ms");

function rowsFor(trials) {
  const { asOf, result } = trials[0].frame;
  return trials.map(({ frame, delays, outcome, decision }) => {
    assert.equal(frame.asOf, asOf);
    assert.deepEqual(frame.result.allocations, result.allocations);
    assert.equal(outcome.status, "complete");
    assert.equal(new Set(Object.values(delays)).size, 1);
    const { currentSavings, awareSavings } = scoreChoice(decision, outcome);
    assert([decision.riskUsd, currentSavings, awareSavings].every(Number.isFinite));
    const single = decision.choice === "single";
    assert.equal(single, decision.riskUsd >= result.savings);
    return {
      delay: duration(delays.coinbase),
      risk: decision.riskUsd,
      single,
      split: money(currentSavings),
      aware: money(awareSavings),
    };
  });
}

function draw(frame, rows, compact) {
  const { quantity, asset, asOf, result } = frame;
  const baseline = venues[result.baseline];
  const quoted = money(result.savings, 3);
  const split = Object.entries(result.allocations)
    .map(([venue, size]) => `${((100 * size) / quantity).toFixed(1)}% ${venues[venue]}`)
    .join(" · ");
  const stamp = new Date(asOf).toISOString().slice(0, 19).replace("T", " ") + " UTC";
  const title = `Simulated buy of ${quantity} ${asset}`;
  const width = compact ? 360 : 840;
  const inset = compact ? 13 : 24;
  const first = compact ? 126 : 128;
  const pitch = compact ? 44 : 36;
  const height = first + pitch * rows.length + 36;
  const start = compact ? 72 : 187;
  const end = compact ? 154 : 434;
  const route = compact ? 166 : 472;
  const current = compact ? 279 : 682;
  const aware = width - inset;
  const baseSize = compact ? 13 : 15;
  const maxRisk = Math.max(result.savings, ...rows.map((row) => row.risk));
  const ceiling = Math.ceil(maxRisk * 10) / 10;
  const position = (amount) => start + (amount / ceiling) * (end - start);
  const riskLine = position(result.savings).toFixed(2);
  const elements = [];
  const ink = "#f2f4f7",
    muted = "#a4abb6",
    accent = "#89b2ff";
  function text(x, y, value, color = ink, anchor = "start", size = baseSize) {
    elements.push(
      `<text x="${x}" y="${y}" font-size="${size}" fill="${color}" text-anchor="${anchor}">${value}</text>`,
    );
  }
  function rule(y) {
    elements.push(`<path d="M${inset} ${y}H${aware}" stroke="#292d34"/>`);
  }

  text(inset, 30, title, ink, "start", compact ? 18 : 21);
  if (!compact) text(aware, 30, stamp, muted, "end", 13);
  text(inset, 54, "Initial split · " + split, muted);
  rule(69);
  text(inset, 91, `Quoted saving vs ${baseline}  ${quoted}`, accent);
  if (!compact) text(aware, 91, `Arrival savings vs ${baseline}`, muted, "end");
  text(inset, 116, "Delay", muted);
  text(compact ? start : 109, 116, compact ? "Downside" : "Estimated downside", muted);
  text(route, 116, compact ? "Route" : "Aware route", muted);
  text(current, 116, compact ? "Split" : "Quote only", muted, "end");
  text(aware, 116, compact ? "Aware" : "Latency aware", muted, "end");
  rule(first);
  rows.forEach(({ delay, risk, single, split, aware: net }, index) => {
    const top = first + index * pitch;
    const y = top + (compact ? 24 : 23);
    const barY = top + (compact ? 30 : 14);
    const color = single ? accent : "#808b9b";
    elements.push(`<rect x="${start}" y="${barY}" width="${end - start}" height="6" fill="#242830"/>`);
    elements.push(
      `<rect x="${start}" y="${barY}" width="${(position(risk) - start).toFixed(2)}" height="6" fill="${color}"/>`,
    );
    elements.push(`<path d="M${riskLine} ${barY - 4}v14" stroke="${accent}" stroke-width="2"/>`);
    text(inset, y, delay);
    text(compact ? start : 109, compact ? y - 3 : y, money(risk, 3));
    text(route, y, single ? baseline : "Split", single ? accent : ink);
    text(current, y, split, ink, "end");
    text(aware, y, net, single ? accent : ink, "end");
  });
  rule(height - 36);
  const note = compact
    ? "Savings vs " + baseline + " after modeled fees"
    : "When downside reaches the blue tick, the router gives up the split and uses " + baseline + " alone.";
  text(inset, height - 13, note, muted, "start", compact ? 12 : 14);
  const description = rows
    .map(
      (r) =>
        `${r.delay}, estimated downside ${money(r.risk, 3)}, ${r.single ? baseline : "split"}, quote only ${r.split}, latency aware ${r.aware}.`,
    )
    .join(" ");
  return `<svg xmlns="http://www.w3.org/2000/svg" width="${width}" height="${height}" viewBox="0 0 ${width} ${height}" role="img" aria-labelledby="title detail">
<title id="title">${title} at seven delays</title>
<desc id="detail">${stamp}. ${split}. The split was quoted ${quoted} cheaper than ${baseline}. Simulated savings at arrival after modeled fees, in USD. ${description}</desc>
<rect width="100%" height="100%" fill="#0b0c0e"/>
<g font-family="system-ui, sans-serif" font-weight="460" style="font-variant-numeric:tabular-nums">
${elements.join("\n")}
</g>
</svg>
`;
}

export async function decisionFigures() {
  const trials = verifyReceipt(await readFile(source, "utf8"));
  const rows = rowsFor(trials);
  return [false, true].map((compact) => ({
    file: new URL(`../docs/routing-decision${compact ? "-mobile" : ""}.svg`, import.meta.url),
    svg: draw(trials[0].frame, rows, compact),
  }));
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  for (const { file, svg } of await decisionFigures()) await writeFile(file, svg);
}
