import { loadOrders } from "./policy-orders.mjs";
import { EvidencePlot } from "./policy-plot.mjs";
import { nextMatch, orderSeries, positionAt, switchSeries } from "./policy-series.mjs";
import { orderReceipt, switchReceipt } from "./policy-receipt.mjs";
import { icon } from "./marks.mjs";

const $ = (id) => document.getElementById(id);
const time = (stamp) => new Date(stamp).toISOString().slice(11, 19);
const show = (id, visible) => { $(id).hidden = !visible; };

function stats(scenario, meta) {
  const { overrides, avoided, missed, matchedOverrides } = scenario;
  $("sampleStats").innerHTML = `<dt>UTC window</dt><dd>${time(meta.startedAt)} – ${time(meta.recordedAt)}</dd>
    <dt>Decisions</dt><dd>${scenario.n}</dd>
    <dt>Complete pairs</dt><dd>${scenario.matched}</dd>
    <dt>Switched to one venue</dt><dd>${overrides}</dd>
    <dt>Tied switches</dt><dd>${matchedOverrides - avoided - missed}</dd>
    <dt>Unpaired switches</dt><dd>${overrides - matchedOverrides}</dd>
    <dt>Insufficient history</dt><dd>${scenario.cold}</dd>`;
}

// Loading the full recording is optional. The switch chart and the summary
// remain usable when the archive can't be verified or the user is offline.
export class PolicyInspector {
  constructor(report, onChange, routeLink) {
    this.report = report;
    this.routeLink = routeLink;
    this.onChange = onChange;
    this.plot = new EvidencePlot((index) => this.move(index, false));
    $("cursor").onchange = onChange;
    this.request = 0;
    this.switchMode = "net";
    this.orderMode = "aware";
    $("showOrders").onclick = () => this.changeScope(true);
    $("showSwitches").onclick = () => this.changeScope(false);
    $("retryOrders").onclick = () => {
      $("orderStatus").focus({ preventScroll: true });
      this.fetchOrders();
    };
    $("previous").onclick = () => this.move(this.index - 1);
    $("next").onclick = () => this.move(this.index + 1);
    for (const button of document.querySelectorAll("[data-series]")) {
      button.onclick = () => {
        if (!this.rows || button.dataset.series === this.series) return;
        if (this.orders) this.orderMode = button.dataset.series;
        else this.switchMode = button.dataset.series;
        this.drawChart();
        this.tallies();
        this.onChange();
      };
    }
  }

  get series() {
    return this.orders ? this.orderMode : this.switchMode;
  }

  select(scenario, meta, state = {}) {
    this.scenario = scenario;
    const { side, usd, delay, profile, overrides, n } = scenario;
    const order = `${side === "buy" ? "Buy" : "Sell"} $${usd / 1000}k`;
    const tier = profile === "active" ? "$1M fee tier" : "Entry fees";
    $("inspectScope").textContent = `${order} · ${delay === 1000 ? "1 s" : "250 ms"} delay · ${tier}`;
    $("showSwitches").disabled = !overrides;
    $("showSwitches").lastElementChild.textContent = overrides;
    $("showOrders").lastElementChild.textContent = n;
    stats(scenario, meta);
    if (state.series) {
      if (state.orders) this.orderMode = state.series;
      else this.switchMode = state.series;
    }
    this.open(state.orders || !overrides, (state.position || 1) - 1);
  }

  changeScope(orders) {
    if (orders === this.orders || (!orders && !this.scenario.overrides)) return;
    const previous = this.rows?.[this.index];
    const time = previous?.asOf ?? previous?.[0] ?? this.timestamp;
    this.open(orders, 0, time);
    this.onChange();
  }

  open(orders, index, time) {
    this.request++;
    this.orders = orders;
    this.rows = null;
    this.timestamp = time;
    this.loading = false;
    const count = orders ? this.scenario.n : this.scenario.overrides;
    this.index = index >= 0 && index < count ? index : 0;
    $("showSwitches").setAttribute("aria-pressed", !orders);
    $("showOrders").setAttribute("aria-pressed", orders);
    $("recordTitle").textContent = orders ? "Recorded order" : "Routing decision";
    for (const [id, direction] of [["previous", "Previous"], ["next", "Next"]])
      $(id).setAttribute("aria-label", direction + (orders ? " order" : " switch"));
    this.routeLink(null);
    if (orders) {
      this.status("Loading recorded orders…");
      this.reveal();
    } else {
      const rows = this.scenario.switches;
      if (time != null) this.index = positionAt(rows, time);
      this.ready(rows);
    }
  }

  reveal() {
    if (!$("inspect").getClientRects().length) return;
    if (this.rows) this.plot.draw();
    else if (this.orders && !this.loading && $("retryOrders").hidden) this.fetchOrders();
  }

  status(message, retry = false) {
    $("orderStatus").firstElementChild.textContent = message;
    show("retryOrders", retry);
    show("orderStatus", true);
    for (const id of ["evidence", "receipt", "tally"]) show(id, false);
  }

  async fetchOrders() {
    const request = ++this.request;
    this.loading = true;
    this.status("Checking the order recording…");
    let rows;
    try {
      rows = await loadOrders(this.report, this.scenario);
    } catch {
      if (request !== this.request) return;
      this.loading = false;
      this.status("Couldn’t verify the recording. The market comparison is still available.", true);
      if (document.activeElement === $("orderStatus")) $("retryOrders").focus();
      return;
    }
    // A slow fetch must never replace a more recent market or switch view.
    if (request !== this.request) return;
    this.loading = false;
    if (this.timestamp != null) this.index = positionAt(rows, this.timestamp);
    const retry = document.activeElement === $("orderStatus");
    this.ready(rows);
    if (retry) $("cursor").focus();
    if (this.timestamp != null) this.onChange();
  }

  ready(rows) {
    this.rows = rows;
    show("orderStatus", false);
    for (const id of ["evidence", "receipt", "tally"]) show(id, true);
    this.drawChart();
    this.tallies();
    this.move(this.index, false);
  }

  drawChart() {
    const options = this.orders ? orderSeries(this.rows, this.series) : switchSeries(this.rows, this.series);
    $("evidence").querySelector('[data-series="net"]').parentElement.hidden = this.orders;
    show("orderModes", this.orders && this.scenario.overrides > 0);
    for (const button of $("evidence").querySelectorAll("[data-series]"))
      button.setAttribute("aria-pressed", button.dataset.series === this.series);
    this.plot.reset(options, this.index);
  }

  move(index, notify = true) {
    if (!this.rows || index < 0 || index >= this.rows.length) return;
    this.index = index;
    this.plot.pick(index);
    const n = this.rows.length;
    $("previous").disabled = index === 0;
    $("next").disabled = index === n - 1;
    $("position").textContent = `${index + 1} / ${n}`;
    const { html, description, quantity } = this.orders
      ? orderReceipt(this.rows[index]) : switchReceipt(this.scenario, index);
    $("cursor").setAttribute("aria-valuetext",
      `${this.orders ? "Order" : "Switch"} ${index + 1} of ${n}, ${description}`);
    $("record").innerHTML = html;
    this.routeLink(quantity);
    if (notify) this.onChange();
  }

  tallies() {
    const tally = $("tally");
    tally.replaceChildren();
    const add = (value, label, color, match, target) => {
      const active = value > 0 && !!match;
      const el = document.createElement(active ? "button" : "span");
      el.innerHTML = `<b class="${color}">${value}</b> ${label}`;
      if (active) {
        el.title = "Go to next " + target;
        el.setAttribute("aria-label", value + " " + label + ". " + el.title);
        el.insertAdjacentHTML("beforeend", "<i>" + icon("right") + "</i>");
        el.onclick = () => this.move(nextMatch(this.rows, this.index, match));
      }
      tally.append(el);
    };
    const { overrides, avoided, missed, matched, n } = this.scenario;
    if (this.orders) {
      const metric = this.orderMode === "quoted" ? "currentSavings" : "awareSavings";
      const loss = (row) => row[metric] < 0;
      const losses = this.rows.filter(loss).length;
      add(matched, "paired", "");
      add(losses, losses === 1 ? "loss" : "losses", "loss", loss, "loss against one venue");
      add(n - matched, "unpaired", "missing", (row) => row.status !== "complete", "unpaired order");
    } else {
      add(overrides, overrides === 1 ? "switch" : "switches", "");
      add(avoided, avoided === 1 ? "loss avoided" : "losses avoided", "gain", (row) => row[4] < 0, "avoided loss");
      add(missed, missed === 1 ? "gain missed" : "gains missed", "loss", (row) => row[4] > 0, "missed gain");
    }
  }
}
