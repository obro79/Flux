import { change, count, hue, pairedDelays, signed, totals, usd } from "./policy-metrics.mjs";
import { cents, includesZero, lossRule, rangeOf, rangeVerdict } from "./policy-range.mjs";

const $ = (id) => document.getElementById(id);

function compareBars(id, price, aware, format) {
  const max = Math.max(Math.abs(price), Math.abs(aware));
  $(id).innerHTML = [price, aware]
    .map((value, index) => {
      const width = max ? (Math.abs(value) / max) * 100 : 0;
      return `<div><span>${index ? "Latency aware" : "Quote only"}</span>
        <i style="width:${width}%"></i><b>${format(value)}</b></div>`;
    })
    .join("");
}

function sensitivity(report) {
  const select = $("delayAsset");
  for (const { asset } of report.assets) select.add(new Option(asset + "/USD", asset));
  function show() {
    const rows = pairedDelays(report.commonDelays.filter((row) => !select.value || row.asset === select.value));
    $("delaySample").textContent = `${count(rows[0].matched)} cases filled on both strategies and the single venue at both delays.`;
    $("delayRows").innerHTML = rows.map((row) => {
      const mean = (total) => row.matched ? usd(total / row.matched, true) : "—";
      return `<tr><th scope="row">${row.delay === 250 ? "250 ms" : "1 s"}</th>
        <td>${mean(row.currentTotal)}</td><td>${mean(row.awareTotal)}</td>
        <td class="${hue(change(row))}">${signed(change(row), true)}</td>
        <td>${count(row.overrides)}</td>
        <td>${count(row.currentLosses)}</td><td>${count(row.awareLosses)}</td></tr>`;
    }).join("");
  }
  select.addEventListener("change", show);
  return (asset) => {
    select.value = asset;
    show();
  };
}

export function renderOverview(report) {
  const all = totals(report.scenarios);
  const grouped = [250, 1000].map((delay) => totals(report.scenarios.filter((s) => s.delay === delay)));
  const ties = all.matchedOverrides - all.avoided - all.missed;
  const unpaired = all.overrides - all.matchedOverrides;
  const diff = change(all);
  const lossReduction = all.currentLosses - all.awareLosses;
  const losses = all.avoided === 1 ? "loss" : "losses";
  const gains = all.missed === 1 ? "gain" : "gains";
  const pct = all.currentLosses ? (100 * lossReduction / all.currentLosses).toFixed(1) : null;
  const movement = diff < 0 ? "fell" : "rose";
  const range = rangeOf(report);
  const verdict = range ? rangeVerdict(range) : "but no 95% range was worked out.";
  const mean = diff == null ? "No paired fills." : diff === 0 ? "Mean savings held steady." :
    range && includesZero(range) ? "No clear change in mean savings." :
    `Mean savings ${movement} <strong>${(Math.abs(diff) * 100).toFixed(2)}¢</strong> per order.`;
  $("tradeoff").innerHTML =
    `Latency-aware routing avoided <strong>${count(all.avoided)} ${losses}</strong> and missed <strong>${count(all.missed)} ${gains}</strong>. ${mean}`;
  const measured = `${cents(100 * diff, 2)} per order, ${verdict}`;
  $("certainty").textContent = `Change in mean savings: ${measured} ${lossRule}`;
  $("recording").textContent =
    `All scenarios · ${count(all.matched)} of ${count(report.csvRows)} simulated pairs`;
  $("sample").textContent =
    `Flux sampled ${count(report.decisions)} decision times in staggered three-minute sessions after a 25-second warmup per market. Every second it tested both sides, two sizes, two fee tiers and two delays against the latest valid books received by each deadline.`;
  $("digest").textContent = report.csvSha256;
  $("outcome").textContent = pct === null ? "Outcomes against the best single venue" :
    `${Math.abs(Number(pct))}% ${lossReduction < 0 ? "more" : "fewer"} losses than quote only`;
  $("finding").textContent = `Both strategies chose the same route in ${(100 - (100 * all.matchedOverrides) / all.matched).toFixed(1)}% of pairs. In the other ${count(all.matchedOverrides)}, using one venue avoided ${count(all.avoided)} losses, missed ${count(all.missed)} gains and tied ${count(ties)} times. Mean savings changed by ${measured} Losses could not rise.`;
  compareBars("lossPlot", all.currentLosses, all.awareLosses, count);
  compareBars("tailPlot", report.tails[2].current, report.tails[2].aware, usd);
  $("overallRows").innerHTML = [...grouped, all]
    .map((s, i) => {
      const mean = (num) => (s.matched ? usd(num / s.matched, true) : "—");
      return `<tr><th scope="row">${["250 ms", "1 s", "Both"][i]}</th>
      <td>${count(s.matched)}</td><td>${mean(s.currentTotal)}</td><td>${mean(s.awareTotal)}</td>
      <td class="${hue(change(s))}">${signed(change(s), true)}</td>
      <td class="switch-count">${count(s.overrides)}</td><td>${usd(report.tails[i].current)}</td><td>${usd(report.tails[i].aware)}</td></tr>`;
    })
    .join("");
  $("fillRate").textContent =
    `Of ${count(all.n)} simulations, Quote only filled ${count(all.currentFull)} and Latency aware filled ${count(all.awareFull)}. The single venue chosen at quote time beat them ${count(all.currentLosses)} and ${count(all.awareLosses)} times, respectively, across ${count(all.matched)} complete pairs.${unpaired ? ` Switches include ${count(unpaired)} without a complete pair.` : ""}`;
  return sensitivity(report);
}
