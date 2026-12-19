import { assets, mark } from "./marks.mjs";
import { change, count, hue, signed, totals, usd } from "./policy-metrics.mjs";

const $ = (id) => document.getElementById(id);
const getters = {
  market: (s) => s.asset,
  paired: (s) => s.matched,
  quoted: (s) => s.matched ? s.currentTotal / s.matched : null,
  aware: (s) => s.matched ? s.awareTotal / s.matched : null,
  change,
  switches: (s) => s.overrides,
};

// Stable ties preserve the catalog order. Missing comparisons always sort last.
export function rankMarkets(rows, sort) {
  const [key, direction] = sort.split("-");
  if (!Object.hasOwn(getters, key)) return rows;
  const value = getters[key];
  const sign = direction === "desc" ? -1 : 1;
  return [...rows].sort((a, b) => {
    const left = value(a), right = value(b);
    if (left === right) return 0;
    if (left == null) return 1;
    if (right == null) return -1;
    return left < right ? -sign : sign;
  });
}

export function cycleSort(sort, key) {
  const [current, direction] = sort.split("-");
  const first = key === "market" ? "asc" : "desc";
  if (current !== key) return key + "-" + first;
  if (first !== direction) return "";
  return key + (first === "asc" ? "-desc" : "-asc");
}

export function bindSorting(onSort) {
  const select = $("marketSort");
  for (const button of document.querySelectorAll("[data-sort]")) {
    const key = button.dataset.sort;
    button.onclick = () => onSort(cycleSort(select.value, key));
    for (const direction of ["asc", "desc"]) {
      const label = direction === "asc" ? "ascending" : "descending";
      select.add(new Option(button.textContent + ", " + label, key + "-" + direction));
    }
  }
  select.onchange = () => onSort(select.value);
}

function marketLabel(s) {
  if (!s.asset) return "All markets";
  const switches = count(s.overrides) + (s.overrides === 1 ? " switch" : " switches");
  return `<button aria-label="Inspect ${s.asset}, ${switches}">${mark(s.asset)}
    <b>${s.asset}<small>${switches}</small></b>
    <span>${assets[s.asset] === s.asset ? "" : assets[s.asset]}</span>
  </button>`;
}

function row(s, scale) {
  const delta = change(s);
  const detail = delta !== 0 && Math.abs(delta) < 0.0001;
  const bar = scale ? (Math.abs(delta) / scale) * 50 : 0;
  return `<tr ${s.asset ? `data-asset="${s.asset}"` : ""}>
    <th scope="row">${marketLabel(s)}</th>
    <td class="paired" data-field="matched">${count(s.matched)}</td>
    <td data-field="current">${usd(getters.quoted(s), detail)}</td>
    <td data-field="aware">${usd(getters.aware(s), detail)}</td>
    <td data-field="delta" class="difference ${hue(delta)}" title="${signed(delta, true)} per pair">
      <span class="delta-plot" aria-hidden="true"><i style="width:${bar}%"></i></span>${signed(delta, detail)}</td>
    <td class="switch-count">${count(s.overrides)}</td>
  </tr>`;
}

export function renderMarkets(rows, sort) {
  const total = totals(rows);
  const [key, direction] = sort.split("-");
  $("marketSort").value = sort;
  const title = { market: "Market", paired: "Paired", quoted: "Quote", aware: "Aware", change: "Change", switches: "Switches" };
  $("compactSort").firstElementChild.textContent = sort
    ? title[key] + (direction === "asc" ? " ↑" : " ↓")
    : "Sort";
  const scale = Math.max(...rows.map((s) => Math.abs(change(s))));
  const ticks = scale ? usd(scale) : "";
  $("barScale").innerHTML = scale ? `<span>−${ticks}</span><span>0</span><span>+${ticks}</span>` : "";
  for (const button of document.querySelectorAll("[data-sort]")) {
    const th = button.parentElement;
    const next = cycleSort(sort, button.dataset.sort);
    if (button.dataset.sort !== key) th.removeAttribute("aria-sort");
    else th.setAttribute("aria-sort", direction === "asc" ? "ascending" : "descending");
    button.title = !next ? "Restore market order" : next.endsWith("asc") ? "Sort ascending" : "Sort descending";
  }
  $("policyRows").innerHTML = rankMarkets(rows, sort).map((s) => row(s, scale)).join("");
  $("policyTotal").innerHTML = row(total, scale);
  $("coverage").textContent = `Filtered · ${count(total.matched)} of ${count(total.n)} paired orders · ${count(total.avoided)} losses avoided · ${count(total.missed)} gains missed`;
}
