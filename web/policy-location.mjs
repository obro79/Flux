// Store inspections in the URL. Only navigation to another surface should
// add a history entry, so scrubbing the chart never floods the Back stack.
const choices = {
  delay: [1000, 250],
  usd: [10000, 50000],
  side: ["buy", "sell"],
  profile: ["active", "entry"],
};
export const fields = Object.keys(choices);
const sortKey = /^(market|paired|quoted|aware|change|switches)-(asc|desc)$/;

// A row number addresses only one recording. Keep the filters, selected
// chart and sort when changing recordings, and start at the first result.
export function recordingSearch(search, repeat, reset = false) {
  const query = new URLSearchParams(search);
  if (repeat) query.set("run", "repeat");
  else query.delete("run");
  if (reset) {
    for (const key of ["order", "switch"]) if (query.has(key)) query.set(key, "1");
  }
  return "?" + query;
}

export function readLocation(params, markets) {
  const selection = {};
  for (const [key, values] of Object.entries(choices)) {
    selection[key] = values.find((option) => String(option) === params.get(key)) ?? values[0];
  }
  const asset = markets.has(params.get("asset")) ? params.get("asset") : null;
  const view = ["matrix", "all", "risk"].includes(params.get("view")) ? params.get("view") : "markets";
  const weight = params.get("weight") ?? "";
  const order = Number(params.get("order"));
  const orders = Number.isSafeInteger(order) && order > 0;
  const position = orders ? order : Number(params.get("switch"));
  const origin = params.get("from") === "router";
  const fallback = new Set(params.get("fallback")?.split(","));
  return {
    selection,
    asset,
    view,
    risk: {
      leave: view === "risk" && params.get("leave") === "1",
      asset: view === "risk" && asset ? asset : "",
      delay: view === "risk" && params.has("delay") &&
        choices.delay.includes(Number(params.get("delay"))) ? Number(params.get("delay")) : 0,
      period: ["early", "late"].includes(params.get("period")) ? params.get("period") : "all",
      percent: /^(?:0|[1-9]\d{0,2})$/.test(weight) && Number(weight) <= 200 && Number(weight) % 5 === 0
        ? Number(weight) : 100,
    },
    sort: sortKey.test(params.get("sort")) ? params.get("sort") : "",
    position: Number.isSafeInteger(position) && position > 0 ? position : 1,
    orders,
    series: orders ? (params.get("series") === "quoted" ? "quoted" : "aware")
      : params.get("series") === "each" ? "each" : "net",
    cohort: markets.has(params.get("cohort")) ? params.get("cohort") : "",
    detail: view === "markets" && (params.get("detail") === "1" ||
      (asset != null && !params.has("detail") && !params.has("switch") && !orders && !origin)),
    origin: origin ? ["fees", "delay", "venues"].filter((key) => fallback.has(key)) : null,
  };
}

export function reportSearch({ selection, asset, view, position, orders, series, cohort, detail, origin, sort, risk }) {
  if (view === "risk") {
    const query = new URLSearchParams({ view, weight: risk.percent });
    if (risk.asset) query.set("asset", risk.asset);
    if (risk.delay) query.set("delay", risk.delay);
    if (risk.period !== "all") query.set("period", risk.period);
    if (risk.leave) query.set("leave", "1");
    return "?" + query;
  }
  const query = new URLSearchParams({ ...selection, asset });
  if (position) query.set(orders ? "order" : "switch", position);
  if (view !== "markets") query.set("view", view);
  if (series === "each" || series === "quoted") query.set("series", series);
  if (cohort) query.set("cohort", cohort);
  if (sortKey.test(sort)) query.set("sort", sort);
  if (view === "markets" && (detail || !position)) query.set("detail", detail ? "1" : "0");
  if (origin) {
    query.set("from", "router");
    if (origin.length) query.set("fallback", origin.join(","));
  }
  return "?" + query;
}
