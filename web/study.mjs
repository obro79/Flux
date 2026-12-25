import { compareScenarios } from "./study-comparison.mjs";
import { attachReceiptViewer } from "./study-replay.mjs";
import { recording } from "./replay-link.mjs";
import { StudyPlot } from "./study-plot.mjs";
import { schedules } from "./router-fees.mjs";
import { venues } from "./catalog.mjs";
import { icon, mark } from "./marks.mjs";
import { attachReportMenu } from "./report-menu.mjs";

const $ = (id) => document.getElementById(id);
for (const el of document.querySelectorAll("[data-icon]")) el.innerHTML = icon(el.dataset.icon);
attachReportMenu("BTC execution");
const report = await import("./study-data.mjs").then(
  (m) => m.default,
  () => null,
);
if (!report) {
  $("studyWindow").textContent = "Couldn’t load this recording. Check your connection and reload.";
  for (const el of document.querySelectorAll("#study > :not(.report-bar, .study-caption), #pairedReplay")) el.remove();
  // Nothing below works without the recording.
  await new Promise(() => {});
}
const count = (value) => value.toLocaleString("en-US");
const pct = (value) => (value == null ? "—" : value.toFixed(1) + "%");
const usd = new Intl.NumberFormat("en-US", { style: "currency", currency: "USD" });
const money = (value) => (value == null ? "—" : usd.format(value));
const clock = (start, offset = 0) => new Date(Date.parse(start) + offset * 60000).toISOString().slice(11, 19);
const mapped = (row) => row.side + "-" + row.quantity;
const label = (row) => (row.side === "buy" ? "Buy " : "Sell ") + row.quantity + " BTC";
const params = new URLSearchParams(location.search);
const orders = [...document.querySelectorAll("[data-order]")];
const profiles = [...document.querySelectorAll("[data-profile]")];
const ids = Object.keys(venues);
const { pairs, profiles: fees, startedAt, recordedAt, csvRows, csvSha256 } = report;
let order = orders.find((el) => el.dataset.order === params.get("order"))?.dataset.order ?? "buy-5";
let profile =
  profiles.find((el) => el.dataset.profile === params.get("profile"))?.dataset.profile ?? "reference";
const comparisons = [...document.querySelectorAll("[data-compare]")];
let compare =
  comparisons.find((el) => el.dataset.compare === params.get("compare"))?.dataset.compare ?? "orders";
let series;
let points;
let changeMode = params.get("metric") === "change";
const metrics = [...document.querySelectorAll("[data-metric]")];

const date = new Intl.DateTimeFormat("en-GB", { timeZone: "UTC", dateStyle: "medium" });
$("studyWindow").textContent = report.final ? "Recorded BTC/USD" : "Interim BTC/USD";
$("studyDate").textContent = date.format(Date.parse(startedAt));
$("studyTimes").textContent = clock(startedAt) + "–" + clock(recordedAt) + " UTC";
$("studyLength").textContent = Math.round((Date.parse(recordedAt) - Date.parse(startedAt)) / 60000);
$("pairCount").textContent = count(pairs);
$("studyDigest").textContent =
  count(csvRows) + " data rows. SHA-256 of the uncompressed CSV is " + csvSha256 + ".";
$("studySource").innerHTML = `Fee profiles use independent 30-day spot volume tiers as of ${startedAt.slice(0, 10)}. ${ids
  .map((id) => `<a href="${schedules[id].source}">${schedules[id].product}</a>`)
  .join(
    ", ",
  )}. Actual access, fees and discounts vary by account and jurisdiction.`;

const plot = new StudyPlot($("studyChart"), (index) => {
  const [minute, matched, quote, short, long] = points[index];
  $("minuteQuote").textContent = money(quote);
  $("minute250").textContent = money(short);
  $("minute1000").textContent = money(long);
  $("minuteReadout").textContent =
    clock(startedAt, minute) +
    " UTC · " +
    count(matched) +
    " matched decisions · " +
    (matched ? (changeMode ? "Mean change in USD" : "Mean savings in USD") : "No comparable orders");
});

function comparison(rows) {
  const quote = rows[0].paired;
  $("matchedCount").textContent = count(quote.n);
  $("studyQuote").textContent = money(quote.meanQuote);
  $("quoteMedian").textContent = money(quote.medianQuote);
  $("retentionNote").textContent = quote.positiveQuotes
    ? `Retention uses the ${count(quote.positiveQuotes)} decisions with positive quoted savings.`
    : "No matched order had positive quoted savings. Retention is undefined.";
  $("pairedOutcomes").innerHTML = rows
    .map(({ delay, paired }) => {
      const { n, wins, ties, losses, meanSavings, medianSavings, aggregateRetainedPct } = paired;
      $("mean" + delay).textContent = money(meanSavings);
      $("median" + delay).textContent = money(medianSavings);
      $("ret" + delay).textContent = pct(aggregateRetainedPct);
      const bar = (value) => (n ? (value / n) * 100 + "%" : "0%");
      return `<div class="outcome-strip">
      <div><strong>${delay === 250 ? "250 ms" : "1 s"}</strong>
      <span>${count(wins)} won</span><span>${count(ties)} tied</span><span>${count(losses)} lost</span></div>
      <div class="outcome-bar" aria-hidden="true"><i style="width:${bar(wins)}"></i><i style="width:${bar(ties)}"></i><i style="width:${bar(losses)}"></i></div>
    </div>`;
    })
    .join("");
}

function coverage(rows) {
  $("studyFilter").textContent =
    `Flux collected ${count(pairs)} paired decisions with four available books. ${count(report.interrupted)} timing ${report.interrupted === 1 ? "interruption" : "interruptions"} and ${count(report.unhealthy)} mismatched or unhealthy starts were skipped. While waiting for feeds to recover, Flux polled ${count(report.recoveryPolls)} times.`;
  $("coverageTable").innerHTML =
    `<table><thead><tr><th>Delay</th><th>Complete</th><th>Partial</th><th>No baseline</th><th>Unavailable</th></tr></thead><tbody>${rows
      .map(
        (r) => `<tr><th scope="row">${r.delay === 250 ? "250 ms" : "1 s"}</th>
      <td>${count(r.complete)}</td><td>${count(r.partial)}</td><td>${count(r.noBaseline)}</td><td>${count(r.missing)}</td></tr>`,
      )
      .join("")}</tbody></table>`;
}

function pick(type, value) {
  if (type === "profile") profile = value;
  else order = value;
  render();
  document.querySelector("[data-" + type + "][aria-pressed=true]").focus({ preventScroll: true });
  document.querySelector(".study-toolbar").scrollIntoView({ block: "start" });
}

function render() {
  for (const b of orders) b.setAttribute("aria-pressed", order === b.dataset.order);
  for (const b of profiles) b.setAttribute("aria-pressed", profile === b.dataset.profile);
  const all = report.scenarios.filter((row) => row.profile === profile).sort((a, b) => a.delay - b.delay);
  const rows = all.filter((row) => mapped(row) === order);
  series = report.timeline.find((r) => mapped(r) === order && r.profile === profile);
  points = changeMode
    ? series.points.map(([minute, n, quote, fast, slow]) =>
        n ? [minute, n, 0, fast - quote, slow - quote] : [minute, 0, null, null, null],
      )
    : series.points;
  for (const b of metrics) b.setAttribute("aria-pressed", (b.dataset.metric === "change") === changeMode);
  $("plotTitle").textContent =
    label(series) + " · " + (changeMode ? "Change per order" : "Savings per order");
  $("metricNote").textContent = changeMode
    ? "Below zero, the original advantage shrank. Above zero, the split gained ground against the single venue."
    : "Each point shows a minute of simulated savings against the single venue chosen at quote time.";
  $("studyChart").setAttribute(
    "aria-label",
    changeMode ? "Mean change in savings by minute in USD" : "Mean savings by minute in USD",
  );
  $("studyLive").href =
    "/?" +
    new URLSearchParams({
      view: "router",
      asset: "BTC",
      side: series.side,
      size: series.quantity,
      fees: ids.map((id) => fees[profile][id]).join(","),
    });
  $("studyFees").innerHTML = ids
    .map((id) => `<span><i class="venue">${mark(id)}</i>${venues[id]} <b>${fees[profile][id]} bps</b></span>`)
    .join("");
  plot.update(points, startedAt);
  comparison(rows);
  coverage(rows);
  for (const b of comparisons) b.setAttribute("aria-pressed", b.dataset.compare === compare);
  compareScenarios({ report, order, profile, mode: compare, money, pick });
  // A bare link to a recording has its own fixed order and rates. Don't
  // append the table's unrelated defaults to that URL.
  if (!location.search && recording(location.hash)) return;
  const url = new URLSearchParams({ order, profile });
  if (compare !== "orders") url.set("compare", compare);
  if (changeMode) url.set("metric", "change");
  history.replaceState(null, "", "/study.html?" + url + location.hash);
}

for (const b of comparisons)
  b.onclick = () => {
    compare = b.dataset.compare;
    const selected = plot.index;
    render();
    if (selected != null) plot.inspect(selected);
  };
for (const b of metrics)
  b.onclick = () => {
    changeMode = b.dataset.metric === "change";
    const selected = plot.index;
    render();
    if (selected != null) plot.inspect(selected);
  };
for (const b of orders)
  b.onclick = () => {
    order = b.dataset.order;
    render();
  };
for (const b of profiles)
  b.onclick = () => {
    profile = b.dataset.profile;
    render();
  };
render();

attachReceiptViewer();
