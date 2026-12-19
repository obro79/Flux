import { PolicyInspector } from "./policy-inspector.mjs";
import { renderMatrix } from "./policy-matrix.mjs";
import { attachRecordings } from "./policy-recordings.mjs";
import { venues, mark, icon } from "./marks.mjs";

import { bindSorting, renderMarkets } from "./policy-table.mjs";
import { liveRouteLink, policyOriginNote, recordedRates as rates } from "./benchmark-links.mjs";
import { renderOverview } from "./policy-overview.mjs";
import { fields, readLocation, reportSearch } from "./policy-location.mjs";
import { attachReportMenu } from "./report-menu.mjs";
import { RiskTest } from "./policy-risk.mjs";

const $ = (id) => document.getElementById(id);
attachReportMenu("Routing");
const recording = await attachRecordings();
if (recording) startBenchmark(recording);

function startBenchmark({ report, synchronize }) {
  const markets = new Map(report.assets.map((s) => [s.asset, s]));
  const views = { markets: $("markets"), matrix: $("scenarios"), all: $("overview"), risk: $("risk") };
  const narrowMatrix = matchMedia("(max-width: 1179px)");
  const small = matchMedia("(max-width: 929px)");
  const inspector = new PolicyInspector(report, () => writeLocation(), routeLink);
  const risk = new RiskTest(report, () => {
    routeLink(lastQuantity);
    writeLocation();
  });
  let selection, asset, view, scenario, origin, sort, lastQuantity;

  function writeLocation(push = false, state = history.state) {
    clearShare();
    const filters = reportSearch({
      selection, asset, view, origin, sort,
      risk: risk.filters,
      position: inspector.index + 1,
      orders: inspector.orders,
      series: inspector.series,
      cohort: $("delayAsset").value,
      detail: $("markets").classList.contains("is-detail"),
    });
    const search = synchronize(filters);
    if (push) history.pushState(state, "", search);
    else if (location.search !== search) history.replaceState(state, "", search);
  }

  function clearOrigin() {
    origin = null;
    $("routeContext").hidden = true;
  }

  function routeLink(quantity) {
    lastQuantity = quantity;
    if (view === "risk") {
      const { asset, delay } = risk.filters;
      const params = new URLSearchParams({ view: "router" });
      if (asset) params.set("asset", asset);
      if (delay) params.set("delays", [delay, delay, delay, delay].join(","));
      $("studyLive").href = "/?" + params;
      $("studyLive").title = "Open the live simulator at its default risk weight";
      return;
    }
    $("studyLive").href = liveRouteLink(selection, asset, quantity);
    $("studyLive").title = quantity
      ? "Try this quantity on current books"
      : "Open this market and fee tier on live books";
  }

  function matchesSelection(row) {
    return fields.every((key) => row[key] === selection[key]);
  }

  function render(state) {
    const rows = report.scenarios.filter(matchesSelection);
    for (const key of fields) {
      for (const button of document.querySelectorAll(`[data-${key}]`))
        button.setAttribute("aria-pressed", String(selection[key]) === button.dataset[key]);
    }
    renderMarkets(rows, sort);
    $("fees").textContent =
      Object.values(venues)
        .map((name, i) => `${name} ${rates[selection.profile][i]} bps`)
        .join(" · ") + ".";
    if (!markets.has(asset)) asset = rows.reduce((a, b) => (a.overrides >= b.overrides ? a : b)).asset;
    selectMarket(asset, state);
  }

  function selectMarket(next, state) {
    asset = next;
    scenario = report.scenarios.find((s) => s.asset === asset && matchesSelection(s));
    markSelection();
    const meta = markets.get(asset);
    $("marketSelect").value = asset;
    $("marketName").innerHTML = mark(asset) + asset + "<span>/USD</span>";
    inspector.select(scenario, meta, state);
  }

  function markSelection() {
    for (const row of $("policyRows").rows) {
      const selected = row.dataset.asset === asset;
      row.setAttribute("aria-current", selected);
      row.querySelector("button").setAttribute("aria-pressed", selected);
    }
  }

  function selectedRow() {
    return $("policyRows").querySelector('[aria-current="true"] button');
  }

  function focusInspection() {
    if (small.matches) {
      $("inspect").focus({ preventScroll: true });
      $("markets").scrollIntoView({ block: "start" });
    } else {
      const button = selectedRow();
      button.focus({ preventScroll: true });
      button.scrollIntoView({ block: "nearest" });
    }
  }

  function closeInspection() {
    if (history.state?.source === "matrix" || history.state?.source === "list") {
      history.back();
      return;
    }
    $("markets").classList.remove("is-detail");
    writeLocation();
    selectedRow().focus();
  }

  function showView(next, detail = false) {
    view = next;
    routeLink(lastQuantity);
    $("riskSummary").hidden = next !== "risk";
    $("tradeoff").parentElement.hidden = next === "risk";
    $("markets").classList.toggle("is-detail", detail);
    for (const button of document.querySelectorAll(".views [data-panel]")) {
      const active = button.dataset.panel === next;
      button.setAttribute("aria-pressed", active);
      views[button.dataset.panel].hidden = !active;
    }
    if (view === "matrix") drawMatrix();
    if (view === "risk") risk.reveal();
    // A fast Back/Forward traversal can hide and reveal the chart in one
    // frame. Its size then never changes from ResizeObserver's perspective.
    if (view === "markets") inspector.reveal();
  }

  function enterFromMatrix(symbol, option) {
    selection = { ...option };
    asset = symbol;
    clearOrigin();
    render();
    // Remember the inspected cell on the originating entry before opening its result.
    writeLocation();
    showView("markets", small.matches);
    writeLocation(true, { source: "matrix" });
    $("backToTable").setAttribute("aria-label", "Back to heatmap");
    focusInspection();
  }

  function drawMatrix() {
    for (const button of document.querySelectorAll("[data-period]"))
      button.setAttribute("aria-pressed", Number(button.dataset.period) === selection.delay);
    for (const button of document.querySelectorAll("[data-tier]"))
      button.setAttribute("aria-pressed", button.dataset.tier === selection.profile);
    renderMatrix($("matrix"), report, enterFromMatrix, narrowMatrix.matches ? selection : null, {
      ...selection, asset,
    });
  }

  function restore(event) {
    const params = new URLSearchParams(location.search);
    const state = readLocation(params, markets);
    ({ asset, selection, origin, sort } = state);
    risk.restore(state.risk);
    $("routeContext").textContent = policyOriginNote(params);
    $("routeContext").hidden = !origin;
    $("backToTable").setAttribute("aria-label",
      history.state?.source === "matrix" ? "Back to heatmap" : "Back to markets");
    setCohort(state.cohort);
    render(state);
    showView(state.view, small.matches && state.detail);
    writeLocation();
    if (state.detail && small.matches && event) focusInspection();
    else if (event) {
      const target = view === "matrix" ? $("matrix").querySelector('button[tabindex="0"]')
        : view === "markets" ? selectedRow() : document.querySelector(`[data-panel="${view}"]`);
      target.focus({ preventScroll: true });
    }
  }

  for (const item of document.querySelectorAll("[data-icon]")) item.innerHTML = icon(item.dataset.icon);
  for (const key of fields) {
    for (const button of document.querySelectorAll(`button[data-${key}]`)) {
      button.onclick = () => {
        const value = button.dataset[key];
        if (String(selection[key]) === value) return;
        selection[key] = typeof selection[key] === "number" ? Number(value) : value;
        clearOrigin();
        render();
        writeLocation();
      };
    }
  }

  bindSorting((next) => {
    sort = next;
    renderMarkets(report.scenarios.filter(matchesSelection), sort);
    markSelection();
    writeLocation();
  });

  $("policyRows").addEventListener("keydown", (event) => {
    const row = event.target.closest("tr");
    if (!row || event.altKey || event.metaKey || event.ctrlKey) return;
    const rows = $("policyRows").rows;
    const i = row.sectionRowIndex;
    const target = { Home: 0, End: rows.length - 1, ArrowUp: i - 1, ArrowDown: i + 1 };
    if (!Object.hasOwn(target, event.key)) return;
    event.preventDefault();
    rows[target[event.key]]?.querySelector("button").focus();
  });

  for (const symbol of markets.keys()) $("marketSelect").add(new Option(symbol + "/USD", symbol));
  $("policyRows").addEventListener("click", (event) => {
    const row = event.target.closest("tr[data-asset]");
    if (!row) return;
    clearOrigin();
    if (row.dataset.asset !== asset) selectMarket(row.dataset.asset);
    writeLocation();
    if (small.matches) {
      showView("markets", true);
      writeLocation(true, { source: "list" });
      $("backToTable").setAttribute("aria-label", "Back to markets");
      focusInspection();
    }
  });
  $("marketSelect").onchange = (event) => {
    clearOrigin();
    selectMarket(event.target.value);
    writeLocation();
  };
  $("backToTable").onclick = closeInspection;
  $("shareDecision").onclick = copyDecision;
  $("manualLink").onfocus = (event) => event.target.select();
  $("inspect").addEventListener("keydown", (event) => {
    if (event.key !== "Escape") return;
    if (!$("manualLink").hidden) {
      clearShare();
      $("shareDecision").focus();
    } else if (small.matches) closeInspection();
  });
  // A wide inspector can be in use when the viewport narrows on rotation.
  // Remember the last focused control even if the media query hides it first.
  let inspectionFocus;
  document.addEventListener("focusin", ({ target }) => {
    inspectionFocus = $("inspect").contains(target) ? target : null;
  });
  small.addEventListener("change", () => {
    if (view !== "markets") return;
    if (small.matches && inspectionFocus?.isConnected) {
      $("markets").classList.add("is-detail");
      writeLocation();
    }
    inspector.reveal();
    if (inspectionFocus?.isConnected) {
      const control = inspectionFocus.getClientRects().length ? inspectionFocus : $("marketSelect");
      control.focus({ preventScroll: true });
      control.scrollIntoView({ block: "nearest" });
    }
  });
  narrowMatrix.addEventListener("change", () => {
    if (view === "matrix") drawMatrix();
  });
  for (const button of document.querySelectorAll("#matrixFilters button")) {
    button.onclick = () => {
      if (button.dataset.period) selection.delay = Number(button.dataset.period);
      if (button.dataset.tier) selection.profile = button.dataset.tier;
      clearOrigin();
      render();
      drawMatrix();
      writeLocation();
    };
  }
  for (const button of document.querySelectorAll(".views [data-panel]")) {
    button.onclick = () => {
      if (button.dataset.panel === view && !$("markets").classList.contains("is-detail")) return;
      showView(button.dataset.panel);
      writeLocation(true, null);
    };
  }
  $("guideButton").onclick = () => {
    const open = $("method").hidden;
    $("method").hidden = !open;
    $("guideButton").setAttribute("aria-expanded", open);
  };
  const setCohort = renderOverview(report);
  $("delayAsset").addEventListener("change", () => writeLocation());
  window.addEventListener("popstate", restore);
  let shareTimer;

  function clearShare() {
    clearTimeout(shareTimer);
    $("shareResult").textContent = "";
    $("manualLink").hidden = true;
  }

  async function copyDecision() {
    clearShare();
    const current = location.href;
    const link = new URL(current);
    // A link copied on desktop should still open this exact decision on mobile.
    link.searchParams.set("detail", "1");
    try {
      await navigator.clipboard.writeText(link.href);
      if (location.href !== current) return;
      $("shareResult").textContent = "Link copied";
      shareTimer = setTimeout(clearShare, 1800);
    } catch {
      if (location.href !== current) return;
      const field = $("manualLink");
      field.value = link.href;
      field.hidden = false;
      field.focus();
      field.select();
    }
  }

  restore();
}
