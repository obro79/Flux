import { mark } from "./marks.mjs";

// Each column is a fixed scenario, each cell links to its individual decisions.
const columns = [];
for (const delay of [250, 1000]) {
  for (const profile of ["entry", "active"]) {
    for (const usd of [10000, 50000]) {
      for (const side of ["buy", "sell"]) columns.push({ delay, profile, usd, side });
    }
  }
}

const amount = (s) => (s.matched ? (s.awareTotal - s.currentTotal) / s.matched : null);
const labels = (values, repeat, width) =>
  Array.from({ length: repeat }, () =>
    values
      .map((name) => `<th colspan="${width}" scope="${width === 1 ? "col" : "colgroup"}">${name}</th>`)
      .join(""),
  ).join("");

function cents(delta) {
  if (delta === null) return "—";
  if (delta === 0) return "0";
  const n = Math.abs(delta) * 100;
  const precision = n >= 10 ? 1 : 2;
  return (delta < 0 ? "−" : "+") + (n < 0.01 ? "<.01" : n.toFixed(precision));
}

export function renderMatrix(table, report, select, filter, current) {
  const restoreFocus = table.contains(document.activeElement);
  const scale = Math.max(0.000001, ...report.scenarios.map((s) => Math.abs(amount(s))));
  const visible = filter
    ? columns.filter((c) => c.delay === filter.delay && c.profile === filter.profile)
    : columns;
  const groups = visible.length / 4;
  const headers = filter
    ? ""
    : `<tr><th rowspan="4" scope="col">Market</th>${labels(["250 ms", "1 s"], 1, 8)}</tr>
    <tr>${labels(["Entry fees", "$1M tier"], 2, 4)}</tr>`;
  table.innerHTML = `<thead>${headers}
    <tr>${filter ? '<th rowspan="2" scope="col">Market</th>' : ""}${labels(["$10k", "$50k"], groups, 2)}</tr>
    <tr>${labels(["Buy", "Sell"], 2 * groups, 1)}</tr>
  </thead><tbody></tbody>`;
  const buttons = [];
  for (const { asset } of report.assets) {
    const row = table.tBodies[0].insertRow();
    row.innerHTML = `<th scope="row"><span>${mark(asset)}${asset}</span></th>`;
    const choices = report.scenarios.filter((s) => s.asset === asset);
    for (const option of visible) {
      const s = choices.find((item) => Object.keys(option).every((k) => item[k] === option[k]));
      const delta = amount(s);
      const button = document.createElement("button");
      const fee = s.profile === "active" ? "$1M" : "entry";
      const label = `${asset}, ${s.side} $${s.usd / 1000}k, ${fee} fees, ${s.delay} ms. ${delta == null ? "No paired fills" : cents(delta) + " cents per order"}`;
      button.textContent = cents(delta);
      button.title = label;
      button.setAttribute("aria-label", label);
      if (delta) {
        button.className = delta > 0 ? "gain" : "loss";
        button.style.setProperty("--intensity", 10 + 22 * Math.sqrt(Math.abs(delta) / scale) + "%");
      }
      const selected = asset === current.asset && Object.keys(option).every((key) => option[key] === current[key]);
      button.tabIndex = selected ? 0 : -1;
      if (selected) button.setAttribute("aria-current", "true");
      buttons.push(button);
      button.onclick = () => select(asset, option);
      row.insertCell().append(button);
    }
  }

  // Keep the grid a single Tab stop and move within it by asset or scenario.
  const initial = buttons.find((button) => button.tabIndex === 0) ?? buttons[0];
  initial.tabIndex = 0;
  if (restoreFocus) initial.focus({ preventScroll: true });
  table.onfocusin = (event) => {
    if (!buttons.includes(event.target)) return;
    const previous = table.querySelector('button[tabindex="0"]');
    if (previous) previous.tabIndex = -1;
    event.target.tabIndex = 0;
  };
  const stride = visible.length;
  table.onkeydown = (event) => {
    if (event.altKey || event.metaKey || event.ctrlKey || event.shiftKey) return;
    const index = buttons.indexOf(event.target);
    if (index < 0) return;
    const column = index % stride;
    const next = {
      ArrowRight: column === stride - 1 ? index : index + 1,
      ArrowLeft: column ? index - 1 : index,
      ArrowUp: index - stride,
      ArrowDown: index + stride,
      Home: index - column,
      End: index - column + stride - 1,
    }[event.key];
    if (!Number.isInteger(next)) return;
    event.preventDefault();
    if (!buttons[next]) return;
    buttons[next].focus();
  };
}
