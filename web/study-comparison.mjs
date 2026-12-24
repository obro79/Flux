// A fee comparison must keep the same decisions across every column. The
// order table can use the larger matched sample for a single fee profile.
const $ = (id) => document.getElementById(id);
const titles = { reference: "Entry fees", active: "$1M each", zero: "Zero fees" };
const ids = Object.keys(titles);
const key = (row) => row.side + "-" + row.quantity;
const count = (n) => n.toLocaleString("en-US");
const label = ({ side, quantity }) => (side === "buy" ? "Buy " : "Sell ") + quantity + " BTC";

function mobileColumns(risk) {
  const table = $("scenarioScroll");
  const toggle = $("scenarioOutcomes");
  function update(showCounts) {
    table.classList.toggle("show-counts", showCounts);
    $("scenarioMetric").textContent = showCounts
      ? risk ? "Outcomes" : "Outcomes at 1 s"
      : risk ? "Savings distribution (USD)" : "Mean savings (USD)";
    toggle.textContent = showCounts ? "Show savings" : "Show outcomes";
  }
  toggle.onclick = () => update(!table.classList.contains("show-counts"));
  update(table.classList.contains("show-counts"));
}

function priceRows({ data, fees, profile, order, money }) {
  const rows = data.filter((row) => (fees ? key(row) === order : row.profile === profile));
  const group = (row) => (fees ? row.profile : key(row));
  const choices = fees ? ids : [...document.querySelectorAll("[data-order]")].map((el) => el.dataset.order);
  return choices
    .map((id) => {
      const [fast, slow] = rows.filter((row) => group(row) === id).sort((a, b) => a.delay - b.delay);
      const p = slow.paired;
      const name = fees ? titles[id] : label(slow);
      const current = id === (fees ? profile : order);
      return `<tr><th scope="row"><button data-pick="${id}" aria-pressed="${current}">${name}</button></th>
      <td>${count(p.n)}</td><td>${money(p.meanQuote)}</td><td>${money(fast.paired.meanSavings)}</td><td>${money(p.meanSavings)}</td>
      <td>${count(p.wins)}</td><td>${count(p.losses)}</td><td>${count(p.ties)}</td></tr>`;
    })
    .join("");
}

function riskRows(rows, money) {
  return rows
    .map(({ delay, split }) => {
      const amounts = [split.meanQuote, split.p10Savings, split.p50Savings, split.p90Savings];
      return `<tr><th scope="row">${delay === 250 ? "250 ms" : "1 s"}</th>
    ${amounts.map((v) => `<td>${money(v)}</td>`).join("")}
    <td>${count(split.wins)}</td><td>${count(split.losses)}</td><td>${count(split.ties)}</td></tr>`;
    })
    .join("");
}

export function compareScenarios({ report, profile, order, mode, money, pick }) {
  const risks = report.risk
    .filter((row) => key(row) === order && row.profile === profile)
    .sort((a, b) => a.delay - b.delay);
  const { split } = risks[0];
  const sample = label(risks[0]);
  const losses = split.gainToLoss;
  $("splitNote").textContent = split.n
    ? `Of ${count(split.n)} multi-venue routes, ${count(losses)} went from a win at 250 ms to a loss at 1 s. ${count(split.lossToGain)} moved the other way.`
    : "No matched order split across exchanges.";
  const risk = mode === "risk";
  const fees = mode === "fees";
  mobileColumns(risk);
  const headers = risk
    ? ["Delay", "Mean quote", "10th pct.", "Median", "90th pct.", "Won", "Lost", "Tied"]
    : [
        fees ? "Fee tier" : "Order",
        "Matched",
        "Mean quote",
        "250 ms",
        "1 s",
        "Won at 1 s",
        "Lost at 1 s",
        "Tied at 1 s",
      ];
  $("scenarioColumns").innerHTML = headers.map((text) => `<th scope="col">${text}</th>`).join("");
  const target = $("studyOrders");
  target.innerHTML = risk
    ? riskRows(risks, money)
    : priceRows({ data: fees ? report.commonProfiles : report.scenarios, fees, profile, order, money });
  const description = fees
    ? `${sample} · Same decisions across all fee tiers. Both strategies had to fill at both delays under all three fee schedules. The chart above uses every match for the selected tier.`
    : risk
      ? `${sample} · ${count(split.n)} multi-venue routes with full fills at both delays. The percentiles show arrival savings in USD. All four feeds updated by both deadlines for ${count(split.allFeedsUpdated)} decisions.`
      : "The table shows mean savings in USD. Each order size includes every full comparison at both delays for the selected fee tier. Larger orders filled less often, so the rows cover different moments and do not compare size alone.";
  $("scenarioNote").textContent = description;
  $("scenarioScroll").setAttribute(
    "aria-label",
    risk
      ? "Arrival savings on multi-venue routes"
      : fees
        ? "Compare fees on the same decisions"
        : "Compare simulated BTC order sizes",
  );
  for (const el of target.querySelectorAll("[data-pick]"))
    el.onclick = () => pick(fees ? "profile" : "order", el.dataset.pick);
}
