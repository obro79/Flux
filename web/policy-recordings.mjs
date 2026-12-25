import { change, count, hue, signed, totals } from "./policy-metrics.mjs";
import { archivePath } from "./policy-orders.mjs";
import { recordingSearch } from "./policy-location.mjs";
import { rangeOf, rangeText } from "./policy-range.mjs";

const $ = (id) => document.getElementById(id);
const date = new Intl.DateTimeFormat("en-GB", { dateStyle: "medium", timeZone: "UTC" });
const time = (value) => new Date(value).toISOString().slice(11, 16);

function comparisonRow(run, active) {
  const total = totals(run.scenarios);
  const difference = change(total);
  return `<tr${run === active ? ' aria-current="true"' : ""}>
    <th scope="row">${time(run.startedAt)}</th>
    <td>${count(total.matched)}</td>
    <td>${count(total.currentLosses)}</td><td>${count(total.awareLosses)}</td>
    <td class="${hue(difference)}">${signed(difference, true)}</td>
    <td>${rangeText(rangeOf(run))}</td>
    <td>${count(total.avoided)}</td><td>${count(total.missed)}</td>
  </tr>`;
}

function labelRun(link, run, second) {
  link.textContent = time(run.startedAt);
  link.title = `${second ? "Repeat" : "First run"} · ${time(run.startedAt)}–${time(run.recordedAt)} UTC`;
  link.setAttribute("aria-label", link.title);
}

function renderComparison(report, other, second) {
  if (!other) {
    $("compareStatus").textContent = "The other recording couldn’t load. Reload to compare both runs.";
    return;
  }
  const runs = second ? [other, report] : [report, other];
  $("runComparison").tBodies[0].innerHTML = runs.map((run) => comparisonRow(run, report)).join("");
  $("compareStatus").hidden = true;
  $("compareTable").hidden = $("comparisonNote").hidden = false;
}

// Only the selected summary is needed to start. A failure or slow transfer
// for its counterpart must not block the inspector or swap the CSV link.
export async function attachRecordings() {
  const second = new URLSearchParams(location.search).get("run") === "repeat";
  const summaries = [
    import("./policy-data.mjs").then(
      (m) => m.default,
      () => null,
    ),
    import("./policy-repeat.mjs").then(
      (m) => ({ ...m.default, repeat: true }),
      () => null,
    ),
  ];
  const report = await summaries[Number(second)];
  if (!report) {
    $("recording").textContent = "Couldn’t load this recording. Check your connection and try again.";
    $("otherReport").href = recordingSearch(location.search, !second, true);
    $("reloadReport").href = location.href;
    $("loadError").hidden = false;
    return null;
  }

  const active = $(second ? "secondRun" : "firstRun");
  const alternate = $(second ? "firstRun" : "secondRun");
  labelRun(active, report, second);
  active.setAttribute("aria-current", "true");
  alternate.textContent = second ? "First run" : "Repeat";
  $("runDate").textContent = date.format(new Date(report.startedAt)) + " · UTC";
  $("policyDownload").href = archivePath(report);
  $("policyDownload").title = `Download ${time(report.startedAt)} UTC simulations as CSV (.gz)`;
  $("policyDownload").hidden = $("recordings").hidden = false;
  document.querySelector(".views").hidden = false;

  summaries[Number(!second)].then((other) => {
    if (other) labelRun(alternate, other, !second);
    renderComparison(report, other, second);
  });

  function synchronize(search) {
    alternate.href = recordingSearch(search, !second, true);
    return recordingSearch(search, second);
  }
  return { report, synchronize };
}
