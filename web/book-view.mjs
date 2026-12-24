import { formatPriceGap, priceDecimals, priceDigits, priceFormat } from "./catalog.mjs";

function observedDigits(rows, digits) {
  for (const [price] of rows) digits = priceDigits(price, digits);
  return digits;
}

// Prices are grouped away from the spread. The spread itself always uses raw top-of-book.
function levels(rows, step, side, limit) {
  const groups = [];
  let total = 0;
  for (const [price, size] of rows) {
    if (!(price > 0 && size > 0 && Number.isFinite(price) && Number.isFinite(size))) continue;
    // Snap binary floating point noise before the directional rounding.
    const ratio = price / step;
    const nearest = Math.round(ratio);
    const tick =
      Math.abs(ratio - nearest) <= Number.EPSILON * ratio * 2
        ? nearest
        : side === "asks"
          ? Math.ceil(ratio)
          : Math.floor(ratio);
    const previous = groups.at(-1);
    if (previous && previous.tick === tick) {
      previous.size += size;
      total += size;
      previous.total = total;
    } else {
      if (groups.length === limit) break;
      total += size;
      groups.push({ tick, size, total });
    }
  }
  return groups;
}

function amount(value, digits) {
  const precision = Math.max(0, Math.min(digits, 7 - Math.floor(Math.log10(Math.max(1, value)))));
  const text = value.toFixed(precision);
  return Number(text) === 0 ? "<" + (10 ** -precision).toFixed(precision) : text;
}

function write(node, text) {
  if (node.textContent !== text) node.textContent = text;
}

function drawSide(container, rows, max, price, step, digits) {
  while (container.childElementCount > rows.length) container.lastElementChild.remove();
  rows.forEach((level, i) => {
    let row = container.children[i];
    if (!row) {
      row = document.createElement("div");
      row.className = "book-level";
      row.innerHTML = "<span></span><span></span><span></span>";
      container.append(row);
    }
    const [rate, size, total] = row.children;
    write(rate, price.format(level.tick * step));
    write(size, amount(level.size, digits));
    write(total, amount(level.total, digits));
    row.style.setProperty("--depth", ((100 * level.total) / max).toFixed(2) + "%");
  });
}

function share(tenths) {
  if (tenths === 0) return "<0.1%";
  if (tenths === 1000) return ">99.9%";
  return (tenths / 10).toFixed(1) + "%";
}

const messages = {
  connecting: "Connecting to order book…",
  open: "Waiting for depth…",
  retrying: "Reconnecting to order book…",
  offline: "Order book offline",
  unavailable: "Order book unavailable",
};

function sideOption(value, label) {
  const widths = { both: [14, 9, 9, 14], bids: [5, 8, 11, 14], asks: [14, 11, 8, 5] };
  const bars = widths[value].map((width, index) => {
    const ask = value === "asks" || (value === "both" && index < 2);
    return `<rect y="${index * 4}" width="${width}" height="2" fill="var(--${ask ? "down" : "up"})"/>`;
  });
  return `<label title="${label}">
    <input type="radio" name="book-side" value="${value}" aria-label="${label}" ${value === "both" ? "checked" : ""}>
    <svg width="14" height="14" viewBox="0 0 14 14" aria-hidden="true">
      ${bars.join("")}
    </svg>
  </label>`;
}

export class BookView {
  constructor(root) {
    this.root = root;
    root.innerHTML = `
      <div class="book-head">
        <h2>Order book</h2>
        <div class="book-sides" role="radiogroup" aria-label="Order book display">
          ${sideOption("both", "Bids and asks")}
          ${sideOption("bids", "Bids only")}
          ${sideOption("asks", "Asks only")}
        </div>
        <label class="book-group" title="Group price levels by USD increment">
          <select aria-label="Price grouping in USD"></select>
          <svg width="12" height="12" viewBox="0 0 12 12" aria-hidden="true">
            <path d="M2 4l4 4 4-4" fill="none" stroke="currentColor" stroke-width="1.4"/>
          </svg>
        </label>
      </div>
      <div class="book-columns">
        <span>Price (USD)</span><span>Size</span><span>Total</span>
      </div>
      <div class="book-body">
        <div class="book-asks" role="group" aria-label="Asks"></div>
        <div class="book-spread" title="Best ask minus best bid, relative to the midpoint">
          <span>Spread</span><span></span><span></span>
        </div>
        <div class="book-bids" role="group" aria-label="Bids"></div>
        <div class="book-empty" role="status"></div>
      </div>
      <div class="book-balance" hidden>
        <span class="book-bid-share">Bids <span></span></span>
        <button type="button" aria-expanded="false" aria-controls="book-explanation">
          Visible size
          <svg width="13" height="13" viewBox="0 0 16 16" fill="none" aria-hidden="true">
            <circle cx="8" cy="8" r="6.5" stroke="currentColor" stroke-width="1.3"/>
            <path d="M8 7v5M8 4v1.5" stroke="currentColor" stroke-width="1.5"/>
          </svg>
        </button>
        <span class="book-ask-share">Asks <span></span></span>
        <div class="book-ratio" aria-hidden="true"></div>
        <p id="book-explanation" hidden>
          The split compares the total size of open bids and asks in the visible rows.
          Grouping prices or resizing the book can change which orders count.
        </p>
      </div>`;
    this.select = root.querySelector("select");
    this.asks = root.querySelector(".book-asks");
    this.bids = root.querySelector(".book-bids");
    this.spread = root.querySelector(".book-spread");
    this.empty = root.querySelector(".book-empty");
    this.balance = root.querySelector(".book-balance");
    this.bidShare = this.balance.querySelector(".book-bid-share span");
    this.askShare = this.balance.querySelector(".book-ask-share span");
    const help = this.balance.querySelector("button");
    const explanation = this.balance.querySelector("p");
    this.showHelp = (open) => {
      explanation.hidden = !open;
      help.setAttribute("aria-expanded", String(open));
    };
    help.addEventListener("click", () => {
      help.focus({ preventScroll: true });
      this.showHelp(explanation.hidden);
    });
    help.addEventListener("blur", () => this.showHelp(false));
    help.addEventListener("keydown", (event) => {
      if (event.key === "Escape") this.showHelp(false);
    });
    this.select.addEventListener("change", () => this.render());
    root.querySelector(".book-sides").addEventListener("change", ({ target }) => {
      this.asks.hidden = target.value === "bids";
      this.bids.hidden = target.value === "asks";
      this.render();
    });
    this.status("connecting");
    this.resize = new ResizeObserver(() => this.render());
    this.resize.observe(root);
  }

  setMarket(venue, asset) {
    if (this.venue === venue && this.asset === asset) return;
    const previous = this.asset === asset ? this.select.value : null;
    this.venue = venue;
    this.asset = asset;
    this.root.setAttribute("aria-label", venue + " " + asset + "/USD order book");
    const headers = this.root.querySelector(".book-columns").children;
    write(headers[1], "Size (" + asset + ")");
    write(headers[2], "Total (" + asset + ")");
    this.setSteps(priceDecimals(asset), previous);
    this.status("connecting");
  }

  setSteps(digits, previous) {
    this.precision = digits;
    const base = priceDecimals(this.asset);
    const steps = [];
    for (let d = digits; d > 2; d--) steps.push((10 ** -d).toFixed(d));
    steps.push("0.01");
    if (base <= 5) steps.push("0.10");
    if (base <= 4) steps.push("1.00");
    if (base <= 3) steps.push("5.00", "10.00");
    this.select.replaceChildren(...steps.map((step) => new Option(step, step)));
    if (steps.includes(previous)) this.select.value = previous;
  }

  age(stale) {
    const title = this.root.querySelector("h2");
    title.textContent = stale ? "Stale book" : "Order book";
    title.title = stale ? "No update from this exchange for ten seconds" : "";
  }

  status(state) {
    this.state = state;
    if (state !== "open") this.data = null;
    this.render();
  }

  update({ bids, asks }) {
    this.state = "open";
    this.data = bids?.length && asks?.length ? { bids, asks } : null;
    if (this.data) {
      const digits = observedDigits(asks, observedDigits(bids, this.precision));
      if (digits > this.precision) {
        this.setSteps(digits, this.select.selectedIndex > 0 ? this.select.value : null);
      }
    }
    this.render();
  }

  render() {
    const ready = Boolean(this.data && this.select.value);
    if (this.empty.hidden !== ready) this.empty.hidden = ready;
    if (this.spread.hidden === ready) this.spread.hidden = !ready;
    const both = !this.bids.hidden && !this.asks.hidden;
    const showBalance = ready && both;
    if (this.balance.hidden === showBalance) this.balance.hidden = !showBalance;
    if (!ready) {
      this.showHelp(false);
      this.bids.replaceChildren();
      this.asks.replaceChildren();
      write(this.empty, messages[this.state] ?? messages.unavailable);
      return;
    }

    const height = (this.bids.hidden ? this.asks : this.bids).getBoundingClientRect().height;
    const count = Math.max(1, Math.floor(height / 19));
    const step = Number(this.select.value);
    const bids = levels(this.data.bids, step, "bids", count);
    const asks = levels(this.data.asks, step, "asks", count);
    const bidTotal = bids.at(-1)?.total ?? 0;
    const askTotal = asks.at(-1)?.total ?? 0;
    if (!(bidTotal > 0 && askTotal > 0 && Number.isFinite(bidTotal + askTotal))) {
      this.status("unavailable");
      return;
    }
    const max = Math.max(this.bids.hidden ? 0 : bidTotal, this.asks.hidden ? 0 : askTotal);
    if (both) {
      const fraction = bidTotal / (bidTotal + askTotal);
      const tenths = Math.round(fraction * 1000);
      write(this.bidShare, share(tenths));
      write(this.askShare, share(1000 - tenths));
      this.balance.style.setProperty("--bid-share", (fraction * 100).toFixed(3) + "%");
    }
    const price = priceFormat(this.select.value.split(".")[1].length);
    const digits = this.asset === "BTC" ? 5 : this.asset === "ETH" ? 4 : 3;
    this.root.style.setProperty("--book-height", Math.min(23, height / count) + "px");
    if (!this.asks.hidden) drawSide(this.asks, asks, max, price, step, digits);
    if (!this.bids.hidden) drawSide(this.bids, bids, max, price, step, digits);

    const bid = this.data.bids[0][0];
    const ask = this.data.asks[0][0];
    const spread = ask - bid;
    const percent = (spread * 200) / (ask + bid);
    write(this.spread.children[1], formatPriceGap(ask, bid, this.asset, "$"));
    write(this.spread.children[2], percent > 0 && percent < 0.001 ? "<0.001%" : percent.toFixed(3) + "%");
  }
}
