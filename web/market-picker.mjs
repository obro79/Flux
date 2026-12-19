import { formatMarketPrice } from "./catalog.mjs";
import { assets, venues, mark, icon, markCached, markChange } from "./marks.mjs";

function replaceText(node, value) {
  if (node.textContent !== value) node.textContent = value;
}

export function openPicker({ showSheet, asset, venue, tick, select }) {
  let preview = venue;
  const exchanges = Object.entries(venues).map(
    ([id, name]) =>
      `<button type="button" data-venue="${id}" aria-pressed="${id === venue}">${mark(id)}${name}</button>`,
  );
  const markets = Object.entries(assets).map(
    ([id, name]) => `
    <button type="button" class="choice" data-asset="${id}" aria-pressed="${id === asset}">
      <span class="coin">${mark(id)}</span>
      <span><b>${name}</b><small>${id}/USD</small></span>
      <strong>—</strong>
      <span class="market-change"><span class="sr">24 hour change </span><span>—</span></span>
    </button>`,
  );
  const arrow =
    '<svg width="11" height="11" viewBox="0 0 12 12" fill="none" stroke="currentColor" stroke-width="1.4"><path d="M6 11V1.5M1.5 6 6 1.5 10.5 6"/></svg>';
  showSheet(
    "Choose a market",
    `
    <div class="market-picker">
      <div class="market-venues" role="group" aria-label="Exchange">${exchanges.join("")}</div>
      <div class="market-search">
        <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" aria-hidden="true">
          <circle cx="10" cy="10" r="6.5"/><path d="m15 15 6 6"/>
        </svg>
        <input type="search" placeholder="Search by name or symbol" aria-label="Search by name or symbol"
          autocomplete="off" autocapitalize="off" spellcheck="false" enterkeyhint="go" aria-controls="market-results">
        <button type="button" hidden aria-label="Clear search">${icon("close")}</button>
      </div>
      <div class="market-columns" aria-hidden="true">
        <span>Markets <span class="market-count"></span></span><span>Last price</span><span>24h change</span>
      </div>
      <div id="market-results">
        ${markets.join("")}
        <div class="market-empty" hidden>No matching markets</div>
      </div>
      <span class="sr" role="status"></span>
      <div class="market-keys" aria-hidden="true">
        <span><kbd>/</kbd> Search</span>
        <span><kbd>${arrow}</kbd><kbd>${arrow}</kbd> Navigate</span>
        <span><kbd>Enter</kbd> Select</span>
        <span><kbd>Esc</kbd> <span class="escape-action">Close</span></span>
      </div>
    </div>`,
  );

  const picker = document.querySelector("#sheetBody .market-picker");
  const buttons = [...picker.querySelectorAll("[data-venue]")];
  const list = picker.querySelector("#market-results");
  const rows = [...list.querySelectorAll(".choice")];
  const search = picker.querySelector("input");
  const clear = picker.querySelector(".market-search button");
  const empty = list.querySelector(".market-empty");
  const count = picker.querySelector(".market-count");
  const status = picker.querySelector('[role="status"]');
  const escapeHint = picker.querySelector(".escape-action");
  let visible = rows;

  function filter() {
    const query = search.value.trim().toLowerCase();
    visible = rows.filter((row) => {
      const id = row.dataset.asset;
      row.hidden = !`${assets[id]} ${id}/USD`.toLowerCase().includes(query);
      return !row.hidden;
    });
    empty.hidden = visible.length > 0;
    count.textContent = query ? `(${visible.length} of ${rows.length})` : `(${rows.length})`;
    status.textContent = `${visible.length} ${visible.length === 1 ? "market" : "markets"} found`;
    escapeHint.textContent = search.value ? "Clear" : "Close";
    clear.hidden = !search.value;
    list.scrollTop = 0;
  }

  search.oninput = filter;
  clear.onclick = () => {
    search.value = "";
    filter();
    search.focus();
  };
  picker.onkeydown = (event) => {
    if (event.isComposing || event.metaKey || event.ctrlKey || event.altKey) return;
    if (event.key === "Escape" && search.value) {
      event.preventDefault();
      clear.click();
    } else if (event.key === "/" && event.target !== search) {
      event.preventDefault();
      search.focus();
      search.select();
    }
  };
  search.onkeydown = (event) => {
    if (event.isComposing) return;
    if (visible.length && ["Enter", "ArrowDown", "ArrowUp"].includes(event.key)) {
      event.preventDefault();
      if (event.key === "Enter") visible[0].click();
      else visible.at(event.key === "ArrowUp" ? -1 : 0).focus();
    }
  };

  function refresh() {
    for (const row of rows) {
      const market = tick(preview, row.dataset.asset);
      const { price, cached } = market;
      const valid = Number.isFinite(price) && price > 0;
      const delta = row.querySelector(".market-change");
      const label = row.querySelector("strong");
      markCached(label, cached);
      replaceText(label, valid ? formatMarketPrice(price, row.dataset.asset, "$") : "—");
      markChange(delta, market, delta.lastElementChild);
    }
  }

  function previewVenue(button) {
    preview = button.dataset.venue;
    for (const other of buttons) other.setAttribute("aria-pressed", other === button);
    // Only mark a pair as active on its actual exchange.
    for (const row of rows)
      row.setAttribute("aria-pressed", preview === venue && row.dataset.asset === asset);
    refresh();
  }

  for (const [index, button] of buttons.entries()) {
    button.onclick = () => previewVenue(button);
    button.onkeydown = (event) => {
      if (event.key === "ArrowDown") {
        event.preventDefault();
        search.focus();
        return;
      }
      if (!["ArrowLeft", "ArrowRight"].includes(event.key)) return;
      event.preventDefault();
      const step = event.key === "ArrowLeft" ? -1 : 1;
      const next = buttons[(index + step + buttons.length) % buttons.length];
      next.focus();
      previewVenue(next);
    };
  }
  for (const row of rows) {
    row.onkeydown = (event) => {
      if (event.key === "Home" || event.key === "End") {
        event.preventDefault();
        visible.at(event.key === "Home" ? 0 : -1).focus();
        return;
      }
      if (event.key !== "ArrowDown" && event.key !== "ArrowUp") return;
      event.preventDefault();
      const index = visible.indexOf(row) + (event.key === "ArrowDown" ? 1 : -1);
      (visible[index] ?? search).focus();
    };
    row.onclick = () => {
      picker.closest("dialog").close();
      select({ venue: preview, asset: row.dataset.asset });
    };
  }

  refresh();
  filter();
  // Leave room for results on phones until someone asks for the keyboard.
  const activeVenue = buttons.find((button) => button.dataset.venue === venue);
  const initial = matchMedia("(max-width: 655px), (pointer: coarse)").matches ? activeVenue : search;
  initial?.focus({ preventScroll: true });
  const selected = rows.find((row) => row.dataset.asset === asset);
  if (selected && selected.offsetTop + selected.offsetHeight > list.clientHeight) {
    list.scrollTop = selected.offsetTop - (list.clientHeight - selected.offsetHeight) / 2;
  }
  return refresh;
}
