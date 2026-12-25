import { formatPrice, priceDecimals, priceDigits } from "./catalog.mjs";
import { downloadCSV } from "./capture.mjs";
import { icon } from "./marks.mjs";
import { sizes, bps } from "./order-size.mjs";
import { marketImpact } from "./impact.mjs";
import { impactCSV } from "./impact-csv.mjs";
import { inspectFills } from "./impact-details.mjs";
import { ImpactPlot } from "./impact-plot.mjs";

const $ = (id) => document.getElementById(id);
function set(el, text) {
  if (el.textContent !== text) el.textContent = text;
}

function sideSummary(id, label, quote) {
  const root = $(id);
  root.append($("impactSummary").content.cloneNode(true));
  const fields = Object.fromEntries(
    Array.from(root.querySelectorAll("[data-field]"), (el) => [el.dataset.field, el]),
  );
  set(fields.side, label);
  set(fields.quote, quote);
  return (fill, asset, digits) => {
    const status = !fill ? "waiting" : fill.complete ? "full" : "partial";
    if (root.dataset.status !== status) root.dataset.status = status;
    if (!fill) {
      set(fields.status, "");
      set(fields.levels, "");
      set(fields.unit, "");
      fields.filled.removeAttribute("title");
      for (const id of ["best", "vwap", "bps", "filled"]) set(fields[id], "—");
      return;
    }
    const count = fill.levels.length;
    set(fields.status, fill.complete ? "" : "Partial");
    set(fields.levels, count + (count === 1 ? " level" : " levels"));
    set(fields.vwap, formatPrice(fill.vwap, asset, "$", digits));
    set(fields.best, formatPrice(fill.best, asset, "$", digits));
    const small = fill.impactBps > 0 && fill.impactBps < 0.005;
    set(fields.bps, (small ? "<0.01" : bps.format(fill.impactBps)) + " bps");
    const amount = fill.filled < 1e-8 ? "<0.00000001" : sizes.format(fill.filled);
    set(fields.filled, amount);
    set(fields.unit, " " + asset);
    fields.filled.title =
      fill.filled + " " + asset + " filled" + (fill.complete ? "" : " · " + fill.remaining + " unfilled");
  };
}

export class ImpactView {
  constructor({ order, message, showSheet }) {
    this.order = order;
    this.sell = sideSummary("impactSell", "Sell into bids", "Best bid");
    this.buy = sideSummary("impactBuy", "Buy from asks", "Best ask");
    this.plot = new ImpactPlot($("impactPlot"), (quantity) => order.pick(quantity));
    $("impactFreeze").onclick = () => {
      this.hold(this.frozen ? null : this.live);
      this.render();
    };
    function save(snapshot) {
      if (!snapshot) return;
      try {
        const { venue, asset, received } = snapshot;
        downloadCSV(impactCSV(snapshot), ["flux-impact", venue, asset, received].join("-") + ".csv");
      } catch {
        message("Could not export this book. Try a fresh snapshot.");
      }
    }
    $("impactCSV").onclick = () => save(this.snapshot);
    $("impactInspect").onclick = () => {
      if (this.snapshot) inspectFills(showSheet, this.snapshot, save);
    };
  }

  setMarket(venue, asset) {
    if (venue === this.venue && asset === this.asset) return;
    this.venue = venue;
    this.asset = asset;
    this.hold(null);
    this.update(null);
  }

  show(visible) {
    $("impact").hidden = !visible;
    $("impactState").hidden = !visible;
    if (visible) this.render();
  }

  hold(book) {
    this.frozen = book;
    const button = $("impactFreeze");
    button.setAttribute("aria-pressed", !!book);
    button.innerHTML = book ? "<i>" + icon("play") + "</i>Resume" : "<i>" + icon("pause") + "</i>Freeze";
  }

  // Each depth delivery owns a new pair of level arrays. Hold that exact
  // book while the ladder continues, including through socket reconnects.
  update(book, state) {
    this.live = book;
    this.state = state;
    if (!this.frozen && !$("impact").hidden) this.render();
  }

  age(stale) {
    this.stale = stale;
    if (!$("impact").hidden) this.render();
  }

  render() {
    const { asset, venue } = this;
    const { quantity } = this.order;
    const book = this.frozen ?? this.live;
    const result = book && quantity ? marketImpact(book, quantity) : null;
    const received = book?.received;
    const state = $("impactState");
    const offline = this.state === "offline";
    const label = this.frozen ? "Frozen" : book ? (this.stale ? "Stale" : "Live") : offline ? "Offline" : "Waiting";
    if (state.textContent !== label) {
      set(state, label);
      state.dataset.state = this.frozen ? "held" : book && !this.stale ? "open" : "waiting";
    }
    $("impactFreeze").disabled = !book;
    $("impactCSV").disabled = $("impactInspect").disabled = !result;

    const time = $("impactTime");
    const iso = book && new Date(received).toISOString();
    set(time, book ? iso.slice(11, 19) + " UTC" : "—");
    if (book) time.dateTime = iso;
    else time.removeAttribute("datetime");

    let digits = priceDecimals(asset);
    if (result) {
      for (const fill of [result.buy, result.sell])
        for (const row of fill.levels) digits = priceDigits(row.price, digits);
    }
    this.snapshot = result ? { venue, asset, received, quantity, result, digits } : null;
    this.sell(result?.sell, asset, digits);
    this.buy(result?.buy, asset, digits);
    this.plot.update(book, quantity, asset, result);
    let notice = "";
    if (!quantity) notice = "Use a size from 0.00000001 to 1 billion, with up to 8 decimal places.";
    else if (!book) notice = offline ? "Offline · Waiting for the order book" : "Waiting for the order book…";
    else if (!result) notice = "No estimate for this order book.";
    set($("impactMessage"), notice);
  }
}
