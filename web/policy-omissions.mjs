import { icon, mark } from "./marks.mjs";
import { count, hue } from "./policy-metrics.mjs";
import { cents } from "./policy-risk-plot.mjs";

const $ = (id) => document.getElementById(id);
const stamp = (ms) => new Date(ms).toISOString().slice(11, 19);

// Re-sum the remaining groups instead of subtracting a large outlier from a
// rounded grand total. In particular, no remaining switches means exactly 0.
export function leaveOneOut(groups, index) {
  return groups.map((group) => {
    let matched = 0,
      delta = 0;
    for (const other of groups) {
      if (other === group) continue;
      matched += other.matched;
      delta += other.deltas[index];
    }
    return { key: group.key, matched, mean: matched ? delta / matched : null };
  });
}

function label(key) {
  if (typeof key === "string") {
    return `<button type="button" data-market="${key}" aria-label="Inspect 30-second windows for ${key}">
      ${mark(key)}${key}<i>${icon("right")}</i></button>`;
  }
  const time = new Date(key).toISOString();
  return `<time datetime="${time}" title="${time} to ${new Date(key + 30000).toISOString()}">${stamp(key)}</time>`;
}

export class OmissionTable {
  constructor(select, toggle) {
    this.panel = $("removal");
    this.panel.ontoggle = () => {
      if (this.panel.open) this.draw();
      toggle(this.panel.open);
    };
    $("removalRows").onclick = (event) => {
      const button = event.target.closest("[data-market]");
      if (!button) return;
      select(button.dataset.market);
      $("allRiskMarkets").focus({ preventScroll: true });
      this.panel.scrollIntoView({ block: "start" });
    };
    $("allRiskMarkets").onclick = () => {
      const from = this.asset;
      select("");
      const related = $("removalRows").querySelector(`[data-market="${from}"]`);
      related?.focus({ preventScroll: true });
      related?.scrollIntoView({ block: "nearest" });
    };
  }

  set(groups, { asset }) {
    this.groups = groups;
    this.asset = asset;
    this.panel.hidden = groups.length < 2;
    $("removalTitle").textContent = asset ? `Leave out 30 seconds of ${asset}` : "Leave one market out";
    $("allRiskMarkets").hidden = !asset;
    $("removedGroup").textContent = asset ? "Start (UTC)" : "Without";
    $("removalGuide").textContent = asset
      ? "Each row leaves out a 30-second block, starting from the first sample. Only pairs in the selected period count."
      : "Each row leaves out one market and compares the strategies on the remaining pairs. Select a market to inspect its 30-second blocks.";
  }

  // `unclear` means the full change has a 95% range that includes zero.
  pick(i, row, unclear) {
    if (this.panel.hidden) return;
    const mean = (row.avoidedTotal - row.missedTotal) / row.matched;
    this.rows = leaveOneOut(this.groups, i);
    this.mean = mean;
    const reversed = this.rows.filter((item) => item.mean * mean < 0);
    const units = this.asset ? "blocks" : "markets";
    $("removalSummary").textContent =
      mean === 0
        ? "No net change in the full sample"
        : !reversed.length
          ? "The sign stays the same"
          : `The sign flips without any one of ${reversed.length} ${units}`;
    $("remainingTitle").textContent = `${cents(mean)} with all ${units}`;
    $("removalBase").textContent =
      `${count(row.matched)} pairs at ${row.percent / 100}× risk. The tick shows the original change in savings per pair.${
        unclear ? " That change cannot be told from zero, so a flipped sign is not a finding." : ""
      }`;
    if (this.panel.open) this.draw();
  }

  draw() {
    if (!this.rows || this.panel.hidden) return;
    const scale = Math.max(Math.abs(this.mean), ...this.rows.map((item) => Math.abs(item.mean))) || 1;
    const reference = 50 + (49 * this.mean) / scale;
    $("removalRows").style.setProperty("--reference", reference + "%");
    $("removalRows").innerHTML = this.rows
      .map(({ key, mean, matched }) => {
        const width = (49 * Math.abs(mean)) / scale;
        const flip = this.mean * mean < 0;
        const note = flip ? '<span class="sr">Reverses the sign</span>' : "";
        return `<tr data-key="${key}"${flip ? " data-reversal" : ""}>
        <th scope="row">${label(key)}${note}<span class="pairs-below">${count(matched)} pairs</span></th>
        <td data-left>${count(matched)}</td>
        <td class="removal-bar ${hue(mean)}" aria-hidden="true">
          <span><i style="width:${width}%;left:${mean < 0 ? 50 - width : 50}%"></i></span>
        </td>
        <td class="${hue(mean)}" data-change>${mean == null ? "—" : cents(mean)}</td>
      </tr>`;
      })
      .join("");
  }
}
