import { formatPrice, priceDecimals, priceDigits, venues } from "./catalog.mjs";
import { downloadCSV } from "./capture.mjs";
import { icon, mark } from "./marks.mjs";
import { units, bps } from "./order-size.mjs";
import { priceBooks } from "./router-quote.mjs";
import { routerCSV } from "./router-csv.mjs";
import { inspectRoute } from "./router-details.mjs";
import { editFees } from "./router-fee-editor.mjs";
import { ids, feeLabel, studyLink, readSettings, restrictBooks, writeSettings } from "./router-settings.mjs";
import { openLatency } from "./router-latency.mjs";
import { BookHistory } from "./router-motion.mjs";
import { chooseRoute } from "./router-policy.mjs";
import { selectedFrame } from "./router-guided.mjs";
import { displayDecision, inspectDecision } from "./router-decision.mjs";
import { SavingsPlot } from "./router-plot.mjs";
import { policyLink } from "./benchmark-links.mjs";

const $ = (id) => document.getElementById(id);
const money = new Intl.NumberFormat("en-US", { style: "currency", currency: "USD" });
const formatBps = (v) => (v > 0 && v < 0.005 ? "<0.01" : bps.format(v));
const savingLabel = (n) => (n == null ? "—" : n > 0 && n < 0.005 ? "<$0.01" : money.format(n));
const set = (node, value) => {
  if (node.textContent !== value) node.textContent = value;
};
const notices = {
  connecting: "Waiting",
  offline: "Offline",
  stale: "Stale",
  retrying: "Retrying",
  unavailable: "Unavailable",
  excluded: "Off",
};

function venueRow(id) {
  const row = $("routeRows").insertRow();
  row.dataset.routeVenue = id;
  row.innerHTML = `<th scope="row"><span><i class="venue">${mark(id)}</i>${venues[id]}</span><small></small></th>
    <td class="route-quantity" data-field="filled"></td>
    <td data-field="vwap"></td><td data-field="impact"></td>
    <td data-field="allocation"></td>`;
  const [label, filled, vwap, impact, allocation] = row.cells;
  const note = label.querySelector("small");
  return ({ snapshot, fees, result, asOf, quantity }, price) => {
    const { state, seen } = snapshot[id];
    const single = result?.singles[id];
    const part = result?.allocations[id] ?? 0;
    const status = single ? (single.complete ? "full" : "partial") : state;
    const age = seen == null ? "" : `${Math.floor((asOf - seen) / 1000)}s`;
    const detail = status === "partial" ? `Partial · ${units(single.filled)}` :
      [notices[status], !single && age].filter(Boolean).join(" · ");
    if (row.dataset.status !== status) row.dataset.status = status;
    const description = [
      venues[id],
      fees ? fees[id] + " bps fee" : "Check fee settings",
      seen != null ? asOf - seen + " ms old" : "No sample",
      detail,
    ]
      .filter(Boolean)
      .join(" · ");
    if (row.title !== description) row.title = description;
    set(note, detail);
    set(filled, single ? units(single.filled) : "—");
    set(vwap, single ? price(single.netVwap) : "—");
    set(impact, single ? formatBps(single.impactBps) : "—");
    set(allocation, single ? units(part) : "—");
    const share = part ? (100 * part) / quantity : 0;
    allocation.style.setProperty("--share", share + "%");
    allocation.title = part ? units(part) + " · " + share.toFixed(2) + "% of requested size" : "";
    allocation.classList.toggle("routed", part > 0);
  };
}

export class RouterView {
  constructor({ order, pool, params, showSheet, message, updateLink }) {
    this.order = order;
    this.pool = pool;
    this.history = new BookHistory(pool);
    this.aware = params.get("policy") !== "price";
    this.side = params.get("side") === "sell" ? "sell" : "buy";
    Object.assign(this, readSettings(params));
    this.rows = ids.map(venueRow);
    this.plot = new SavingsPlot($("routePlot"), (value) => order.pick(value));
    this.buttons = document.querySelectorAll("[data-route-side]");
    const change = () => {
      this.render();
      updateLink();
    };
    for (const button of this.buttons)
      button.onclick = () => {
        this.side = button.dataset.routeSide;
        change();
      };
    for (const button of document.querySelectorAll("[data-policy]"))
      button.onclick = () => {
        this.aware = button.dataset.policy === "aware";
        change();
      };
    $("policyState").onclick = () => inspectDecision(showSheet, this.frame, this.enabled);
    $("policyDelay").onclick = () => $("routeLatency").click();
    $("routeFees").onclick = () =>
      editFees(showSheet, this, ({ fees, enabled }) => {
        this.fees = fees;
        this.enabled = enabled;
        change();
      });
    $("routeLatency").onclick = () => {
      this.refresh();
      if (!this.frame || !$("routeLatency").isConnected || $("routeLatency").disabled) return;
      openLatency({
        showSheet,
        pool,
        history: this.history,
        frame: this.frame,
        enabled: this.enabled,
        held: this.held,
        delays: this.delays,
        onDelays: (next) => {
          this.delays = next;
          change();
        },
      });
    };
    $("routeFreeze").onclick = () => {
      this.refresh();
      if (!this.held && $("routeFreeze").disabled) return;
      this.held = !this.held;
      this.render();
    };
    $("routeLimit").onclick = () => {
      this.refresh();
      if (!this.curve) return;
      this.held = true;
      order.pick(this.curve.max);
    };
    function save(frame) {
      if (!frame.result) return;
      try {
        downloadCSV(routerCSV(frame), `flux-route-${frame.asset}-${frame.side}-${frame.asOf}.csv`);
      } catch {
        message("Unable to export this route. Try a fresh snapshot.");
      }
    }
    $("routeCSV").onclick = () => {
      this.refresh();
      save(this.frame);
    };
    $("routeInspect").onclick = () => {
      this.refresh();
      if (this.frame?.result) {
        inspectRoute(showSheet, { ...this.frame, quotedResult: this.quoted.result }, save);
      }
    };
  }

  writeParams(query) {
    query.set("side", this.side);
    query.set("policy", this.aware ? "aware" : "price");
    writeSettings(query, this);
  }

  show(visible) {
    $("router").hidden = $("routeState").hidden = !visible;
    if (this.frame?.asset !== this.order.asset || !visible) {
      this.held = false;
      this.frame = this.quoted = this.curve = this.fullSnapshot = this.observations = null;
      if ($("latencyPanel") && $("sheet").open) $("sheet").close();
    }
    if (visible) {
      this.history.start(this.order.asset);
      this.render();
    } else this.history.stop();
  }

  refresh() {
    if (!this.held && !$("router").hidden) this.render();
  }

  render() {
    const {
      side,
      fees,
      order: { asset, quantity },
    } = this;
    // A freeze captures all four receipts together. Size, side and fees
    // remain editable against those exact books until the user resumes.
    const asOf = this.held ? this.frame.asOf : Date.now();
    if (!this.held) {
      this.fullSnapshot = this.pool.latest(asOf);
      this.observations = this.history.snapshot(asOf, asset);
    }
    const snapshot = restrictBooks(this.fullSnapshot, this.enabled);
    const count = ids.filter((id) => snapshot[id].book).length;
    const next = priceBooks({ asOf, snapshot, asset, side, fees, quantity }, this.quoted, this.curve);
    this.quoted = next.quoted;
    this.curve = next.curve;
    const { result } = this.quoted;
    // Keep the original split separate, including when latency risk overrides it.
    const decision = chooseRoute(this.quoted, this.delays, this.observations);
    const selected = this.aware ? selectedFrame(this.quoted, decision) : this.quoted;
    this.frame = {
      ...selected,
      held: this.held,
      enabled: this.enabled,
      decision,
      priceQuote: result?.savings,
      aware: this.aware,
      delays: this.delays,
    };

    this.controls(count);
    displayDecision(this.frame, this.enabled);
    const time = $("routeTime");
    const iso = new Date(asOf).toISOString();
    set(time, count || this.held ? iso.slice(11, 19) + " UTC" : "—");
    time.dateTime = iso;
    let digits = priceDecimals(asset);
    if (result) {
      for (const single of Object.values(result.singles))
        for (const { price } of single.levels) digits = priceDigits(price, digits);
    }
    const price = (value) => formatPrice(value, asset, "$", digits);
    for (const row of this.rows) row(this.frame, price);
    this.summary(price);
    this.plot.update(this.curve, this.quoted);
    let notice = "";
    if (!fees) notice = "Invalid fees in this link. Open Fees to set or reset them.";
    else if (!this.enabled) notice = "Invalid venues in this link. Open Fees and choose at least two.";
    else if (!quantity) notice = "Enter a positive size up to 1 billion with up to 8 decimal places.";
    else if (!count && this.held) notice = "No eligible books in this snapshot. Resume or change venues.";
    else if (!count) {
      const states = this.enabled.map((id) => snapshot[id].state);
      if (states.every((state) => state === "offline")) notice = "Offline. Reconnect to refresh the books.";
      else if (states.includes("stale")) notice = "No fresh books. Quotes expire after 10 seconds.";
      else if (states.includes("retrying")) notice = "Reconnecting to exchanges…";
      else if (states.every((state) => state === "unavailable")) notice = "No venue supports this book.";
      else notice = "Waiting for fresh order books…";
    }
    else if (count < 2) notice = this.held ? "Only one book in this snapshot. Resume to compare." : "Savings need two fresh books.";
    else if (!result || !this.curve) notice = "No comparable size in the visible books.";
    set($("routeMessage"), notice);
  }

  controls(count) {
    const { result, asset, side, fees } = this.frame;
    const custom = fees && Object.values(fees).some(Boolean);
    for (const button of this.buttons) button.setAttribute("aria-pressed", button.dataset.routeSide === side);
    const state = $("routeState");
    const stale = !count && this.enabled?.some((id) => this.frame.snapshot[id].state === "stale");
    const status = this.held ? "Frozen" : count ? "Live" : stale ? "Stale" : "Waiting";
    set(state, count + "/" + (this.enabled?.length ?? 4) + " " + status);
    const connection = this.held ? "held" : count === this.enabled?.length ? "open" : "waiting";
    if (state.dataset.state !== connection) state.dataset.state = connection;
    const freeze = $("routeFreeze");
    if (freeze.getAttribute("aria-pressed") !== String(this.held)) {
      freeze.setAttribute("aria-pressed", this.held);
      const text = this.held ? "Resume" : "Freeze";
      freeze.innerHTML = `<i>${icon(this.held ? "play" : "pause")}</i><span>${text}</span>`;
      freeze.title = text;
      freeze.setAttribute("aria-label", text);
    }
    freeze.disabled = !count && !this.held;
    $("routeCSV").disabled = $("routeInspect").disabled = !result;
    $("routeFees").classList.toggle("active", custom);
    set($("feeNote"), feeLabel(fees));
    const study = $("routeStudy");
    const href = studyLink(this.frame, this.enabled);
    if (study.getAttribute("href") !== href) study.setAttribute("href", href);
    const benchmark = $("routeBenchmark");
    const target = policyLink(this.frame, this.enabled);
    if (benchmark.getAttribute("href") !== target) benchmark.setAttribute("href", target);
    set(
      $("routeGross"),
      custom && this.frame.grossSavings != null
        ? "Zero-fee savings " + savingLabel(this.frame.grossSavings)
        : "",
    );
    $("routeLatency").disabled = !fees || !this.enabled || !this.frame.quantity;
    $("routeLatency").title = "Test the same order against fresh books after a simulated delay";
    set($("routePriceTitle"), custom ? "Net price" : "Avg. price");
    set($("routeAllocation"), "Allocated (" + asset + ")");
    $("routeLimit").disabled = !this.curve;
    const over = this.curve && this.frame.quantity > this.curve.max;
    $("routeLimit").classList.toggle("beyond", !!over);
    set($("routeLimit").firstElementChild, "Max");
    $("routeLimit").title = this.held ? "Use the largest single-venue size" : "Freeze at the largest single-venue size";

    set($("routeLimit").lastElementChild, this.curve ? units(this.curve.max) + " " + asset : "");
  }

  summary(price) {
    const { asset, result, quantity } = this.frame;
    const { route, baseline, savings, savingsBps, singles, allocations } = result ?? {};
    const split = allocations && Object.keys(allocations).length > 1;
    const matched = savings != null;
    const filled = route && units(route.filled) + (route.complete ? "" : " of " + units(quantity));
    set($("routeFilled"), route ? filled + " " + asset + " filled" : "—");
    $("routePrice").hidden = !route;
    set($("routeAverage"), price(route?.netVwap));
    set($("routeSavings"), savingLabel(savings));
    $("routeSavings").classList.toggle("up", savings > 0);
    set($("routeBps"), matched ? formatBps(savingsBps) + " bps" : "");
    let comparison = "No comparison";
    if (matched) comparison = "vs " + venues[baseline];
    else if (route && !route.complete) comparison = "Partial fill";
    else if (route) comparison = baseline ? "One venue" : "No single can fill";
    set($("routeBaseline"), comparison);
    set($("routeSingle"), matched && split ? price(singles[baseline].netVwap) : "");
  }
}
