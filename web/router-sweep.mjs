import { horizons } from "./router-experiment.mjs";
import { trialComparison } from "./router-policy-trials.mjs";
import { money } from "./router-results.mjs";

const compact = new Intl.NumberFormat("en-US", {
  style: "currency",
  currency: "USD",
  notation: "compact",
  maximumSignificantDigits: 3,
});

const missing = { unavailable: "Lost feed", "no-baseline": "No baseline", partial: "Partial" };

function short(value) {
  return Math.abs(value) >= 1000 ? compact.format(value) : money(value);
}

function headers() {
  const row = document.createElement("div");
  row.className = "sweep-columns";
  row.setAttribute("aria-hidden", "true");
  row.innerHTML = '<span>Delay</span><span></span><span>Quote only</span><span>Aware</span><span>Change</span>';
  return row;
}

export function plotSweep(trials, choose) {
  const chart = document.getElementById("sweepPlot");
  const paired = trials.every((trial) => trial.decision);
  chart.toggleAttribute("data-paired", paired);
  chart.setAttribute("aria-label", paired
    ? "Savings at arrival by delay. Bar for quote only, dot for latency aware."
    : "Quote-only savings against the single venue by delay");
  document.getElementById("sweepHeading").textContent = paired ? "Savings by delay" : "Quote-only savings by delay";
  const amounts = trials.map((t) => t.outcome.savings);
  const low = Math.min(0, ...amounts.filter(Number.isFinite));
  const high = Math.max(0, ...amounts.filter(Number.isFinite));
  const span = high - low || 1;
  const zero = -low / span;
  chart.style.setProperty("--zero", zero * 100 + "%");

  const buttons = trials.map((trial, index) => {
    const { outcome } = trial;
    const { savings, status } = outcome;
    const delay = horizons[index];
    const bar = document.createElement("button");
    const direction =
      savings == null ? "missing" : savings > 0 ? "positive" : savings < 0 ? "negative" : "zero";
    const value = savings == null ? missing[status] : money(savings);
    bar.dataset.horizon = delay;
    bar.className = direction;
    const display = savings == null ? missing[status] : short(savings);
    bar.innerHTML = `<span class="sweep-value">${display}</span><span class="sweep-track"><span></span></span>
      <span class="sweep-delay">${delay >= 1000 ? delay / 1000 + " s" : delay + " ms"}</span>`;
    const fill = bar.querySelector(".sweep-track span");
    fill.hidden = savings == null;
    if (savings != null) {
      bar.style.setProperty("--start", (zero + Math.min(0, savings) / span) * 100 + "%");
      bar.style.setProperty("--extent", (Math.abs(savings) / span) * 100 + "%");
    }
    let label = savings == null ? "No comparison · " + value : "Quote only " + value;
    if (paired) {
      const { awareMean, deltaMean } = trialComparison([trial]);
      // The aware route can keep the split or use the original baseline.
      // Either outcome is inside the quote-only domain, including zero.
      if (awareMean != null) {
        const marker = document.createElement("i");
        marker.style.left = (zero + awareMean / span) * 100 + "%";
        fill.after(marker);
        label += " · Latency aware " + money(awareMean) + " · Change " + money(deltaMean);
      }
      const aware = document.createElement("span");
      aware.className = "sweep-aware";
      aware.textContent = short(awareMean);
      const change = document.createElement("span");
      change.className = "sweep-change" + (deltaMean < 0 ? " down" : deltaMean > 0 ? " up" : "");
      change.textContent = short(deltaMean);
      bar.append(aware, change);
    }
    bar.title = delay + " ms · " + label;
    bar.setAttribute("aria-label", bar.title);
    bar.onclick = () => choose(index);
    bar.onkeydown = (event) => {
      if (event.metaKey || event.ctrlKey || event.altKey) return;
      const keys = {
        ArrowLeft: index - 1,
        ArrowRight: index + 1,
        ArrowUp: index - 1,
        ArrowDown: index + 1,
        Home: 0,
        End: trials.length - 1,
      };
      if (!Object.hasOwn(keys, event.key)) return;
      event.preventDefault();
      const next = Math.max(0, Math.min(trials.length - 1, keys[event.key]));
      buttons[next].focus();
      choose(next);
    };
    return bar;
  });
  chart.replaceChildren(...buttons);
  if (paired) chart.prepend(headers());
  document.getElementById("sweepResults").hidden = false;
  return (index) => buttons.forEach((el, i) => el.setAttribute("aria-pressed", i === index));
}
