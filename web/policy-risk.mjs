import { downloadCSV } from "./capture.mjs";
import { change, count, hue, signed, usd } from "./policy-metrics.mjs";
import { icon, mark } from "./marks.mjs";
import { recordingSearch } from "./policy-location.mjs";
import { includesZero, isWhole, lossRule, rangeOf, rangeVerdict } from "./policy-range.mjs";
import { RiskPlot, cents } from "./policy-risk-plot.mjs";
import { loadSensitivity } from "./policy-sensitivity.mjs";
import { OmissionTable } from "./policy-omissions.mjs";

const $ = (id) => document.getElementById(id);
const periods = ["all", "early", "late"];
const multiplier = (percent) => (percent / 100).toFixed(2) + "×";
const percentOf = (value, n) => ((100 * value) / n).toFixed(2) + "%";

export function riskCSV(rows, filters, sha256) {
  const header =
    "market,delay_ms,period,risk_weight_pct,matched,quote_only_usd,selected_usd,change_usd_per_order,quote_losses,selected_losses,switches,avoided,missed,tied,avoided_usd_per_pair,missed_usd_per_pair,source_sha256";
  const lines = rows.map((row) =>
    [
      filters.asset || "all",
      filters.delay || "both",
      filters.period,
      row.percent,
      row.matched,
      row.currentTotal,
      row.awareTotal,
      change(row),
      row.currentLosses,
      row.awareLosses,
      row.overrides,
      row.avoided,
      row.missed,
      row.tied,
      row.matched ? row.avoidedTotal / row.matched : "",
      row.matched ? -row.missedTotal / row.matched : "",
      sha256,
    ].join(","),
  );
  return [header, ...lines, ""].join("\r\n");
}

function claim(row) {
  const { percent, overrides, avoided, missed } = row;
  if (!percent) return "At 0× the router keeps every quoted allocation.";
  const weight = `At ${percent / 100}×`;
  if (!overrides) return weight + ", every allocation stayed the same.";
  const losses = avoided === 1 ? "loss" : "losses";
  const gains = missed === 1 ? "gain" : "gains";
  return `${weight}, switching avoided <strong>${count(avoided)} ${losses}</strong> and missed <strong>${count(missed)} ${gains}</strong>.`;
}

// These are individual outcomes in the current slice. The source order is
// always opened at the recorded policy, even when testing a different weight.
function showEffect(link, example, sign, repeat) {
  link.hidden = !example;
  if (!example) {
    link.removeAttribute("href");
    return;
  }
  const { asset, delay, side, usd, profile, order, amount } = example;
  const params = new URLSearchParams({ asset, delay, side, usd, profile, order, detail: 1 });
  const label = sign > 0 ? "Loss avoided" : "Gain missed";
  const description = `${asset} · ${side === "buy" ? "Buy" : "Sell"} $${usd / 1000}K · ${delay === 250 ? "250 ms" : "1 s"}`;
  const price = signed(sign * amount);
  link.href = recordingSearch(params, repeat);
  link.setAttribute("aria-label", `${label} ${price}. Open original ${description} at 1×`);
  link.innerHTML = `<span>${label}</span><strong class="${hue(sign)}">${price}</strong>
    <span class="effect-detail">${mark(asset)}${description}</span><i>${icon("right")}</i>`;
}

function summary(row, repeat) {
  const { currentTotal, awareTotal, currentLosses, awareLosses, matched, avoided, missed, tied } = row;
  const line = (heading, quote, selected) =>
    `<tr><th scope="row">${heading}</th><td>${quote}</td><td>${selected}</td></tr>`;
  $("riskCompared").textContent = multiplier(row.percent) + " risk";
  $("riskRows").innerHTML =
    line("Mean savings", usd(currentTotal / matched, true), usd(awareTotal / matched, true)) +
    line("Losses", count(currentLosses), count(awareLosses)) +
    line("Loss rate", percentOf(currentLosses, matched), percentOf(awareLosses, matched));
  $("switchTitle").textContent =
    count(row.overrides) + (row.overrides === 1 ? " switch to one venue" : " switches to one venue");
  const outcome = (name, n, total) => `<tr><th scope="row">${name}</th>
    <td data-count>${count(n)}</td>
    <td data-effect class="${hue(total)}">${matched ? cents(total / matched) : "—"}</td></tr>`;
  $("riskOutcomes").tBodies[0].innerHTML =
    outcome("Losses avoided", avoided, row.avoidedTotal) +
    outcome("Gains missed", missed, -row.missedTotal) +
    outcome("Ties", tied, 0);
  $("effectNote").textContent = matched
    ? `Each total is divided by all ${count(matched)} complete ${matched === 1 ? "pair" : "pairs"}.`
    : "No complete pairs in this selection.";
  showEffect($("effectAvoided"), row.largestAvoided, 1, repeat);
  showEffect($("effectMissed"), row.largestMissed, -1, repeat);
  const largest = Math.max(row.largestAvoided?.amount ?? 0, row.largestMissed?.amount ?? 0);
  const alone = `The larger one alone moves the average by ${cents(largest / matched).slice(1)}.`;
  $("examplesNote").textContent =
    !avoided && !missed
      ? "No switch changed the cost at this weight."
      : row.percent === 100
        ? `${alone} Open a recorded order.`
        : `${alone} Links open the original 1× decision.`;
}

// The range belongs to the whole recording under the recorded rule. A slice or
// another weight has none, and says so instead of borrowing it.
export function riskRange(range, filters, change) {
  if (!change) return "";
  if (!range) return "No 95% range was worked out for this recording.";
  if (isWhole(filters)) return rangeVerdict(range);
  return "No range was worked out for this selection. The one for the whole recording at 1× does not apply to it.";
}

export class RiskTest {
  constructor(report, changeLocation) {
    this.report = report;
    this.changeLocation = changeLocation;
    $("riskRule").textContent = lossRule;
    this.plot = new RiskPlot($("riskSvg"), $("riskWeight"));
    this.omissions = new OmissionTable(
      (asset) => this.update({ asset }),
      (leave) => {
        if (this.filters.leave === leave) return;
        this.filters.leave = leave;
        this.changeLocation();
      },
    );
    for (const { asset } of report.assets) $("riskMarket").add(new Option(asset + "/USD", asset));
    $("riskMarket").onchange = (e) => this.update({ asset: e.target.value });
    // Render every movement, commit one shareable link at gesture end.
    $("riskWeight").oninput = (e) => this.choose(e.target.valueAsNumber, false);
    $("riskWeight").onchange = changeLocation;
    for (const button of document.querySelectorAll("[data-horizon]"))
      button.onclick = () => this.update({ delay: Number(button.dataset.horizon) });
    for (const button of document.querySelectorAll("[data-period-test]"))
      button.onclick = () => this.update({ period: button.dataset.periodTest });
    for (const button of document.querySelectorAll("[data-weight]"))
      button.onclick = () => this.choose(Number(button.dataset.weight));
    $("riskRetry").onclick = () => {
      $("riskStatus").focus({ preventScroll: true });
      this.reveal();
    };
    $("riskCSV").onclick = () => {
      const { asset, delay, period } = this.filters;
      const filename = `flux-risk-${report.repeat ? "repeat-" : ""}${asset || "all"}-${delay || "both"}-${period}.csv`;
      try {
        downloadCSV(riskCSV(this.samples[period], this.filters, report.csvSha256), filename);
      } catch {
        $("periodNote").textContent = "Export unavailable. Check browser downloads and try again.";
      }
    };
  }

  restore(filters) {
    this.filters = filters;
    $("removal").open = filters.leave;
    $("riskMarket").value = filters.asset;
    for (const button of document.querySelectorAll("[data-horizon]"))
      button.setAttribute("aria-pressed", Number(button.dataset.horizon) === filters.delay);
  }

  update(patch) {
    this.restore({ ...this.filters, ...patch });
    if (this.index) this.render();
    this.changeLocation();
  }

  async reveal() {
    if (this.loading) return;
    if (this.index) return this.render();
    this.loading = true;
    $("riskRetry").hidden = true;
    $("riskStatus").firstElementChild.textContent = "Checking the order recording…";
    try {
      this.index = await loadSensitivity(this.report);
    } catch {
      $("riskStatus").firstElementChild.textContent =
        "Couldn’t verify the orders. The market comparison is still available.";
      $("riskRetry").hidden = false;
      if (document.activeElement === $("riskStatus")) $("riskRetry").focus();
      return;
    } finally {
      this.loading = false;
    }
    const retry = document.activeElement === $("riskStatus");
    this.render();
    if (retry) $("riskWeight").focus();
  }

  render() {
    const { asset, delay, period, percent } = this.filters;
    this.samples = Object.fromEntries(
      periods.map((p) => [p, this.index.series({ asset, delay, period: p })]),
    );
    $("riskStatus").hidden = true;
    $("riskContent").hidden = false;
    $("riskCSV").disabled = false;
    $("riskWeight").value = percent;
    this.plot.set(this.samples[period]);
    this.omissions.set(this.index.omissions(this.filters), this.filters);
    for (const button of document.querySelectorAll("[data-period-test]"))
      button.setAttribute("aria-pressed", button.dataset.periodTest === period);
    const n = this.samples[period][0].matched;
    const scope = asset || this.report.assets.length + " markets";
    $("riskSample").textContent =
      `${scope} · ${count(n)} simulated pairs · ${period === "all" ? "Full run" : period === "early" ? "First half" : "Second half"}`;
    this.choose(percent, false);
  }

  choose(percent, notify = true) {
    if (!this.samples) return;
    this.filters.percent = percent;
    const i = percent / 5;
    const row = this.samples[this.filters.period][i];
    const input = $("riskWeight");
    input.value = percent;
    const factor = multiplier(percent);
    const delta = cents(change(row));
    input.setAttribute(
      "aria-valuetext",
      `${factor}, ${delta} per order, ${row.avoided} losses avoided, ${row.missed} gains missed`,
    );
    $("riskClaim").innerHTML = claim(row);
    $("riskFactor").textContent = factor;
    $("riskChange").firstElementChild.textContent = delta;
    $("riskChange").firstElementChild.className = hue(change(row));
    $("riskRange").textContent = riskRange(rangeOf(this.report), this.filters, change(row));
    this.plot.pick(percent);
    for (const button of document.querySelectorAll("[data-weight]"))
      button.setAttribute("aria-pressed", Number(button.dataset.weight) === percent);
    for (const button of document.querySelectorAll("[data-period-test]")) {
      const amount = change(this.samples[button.dataset.periodTest][i]);
      const value = button.querySelector("b");
      value.textContent = cents(amount);
      value.className = hue(amount);
    }
    summary(row, this.report.repeat);
    const range = rangeOf(this.report);
    this.omissions.pick(i, row, Boolean(range) && isWhole(this.filters) && includesZero(range));
    if (notify) this.changeLocation();
  }
}
