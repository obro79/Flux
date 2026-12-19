import { icon, mark } from "./marks.mjs";
import { schedules } from "./router-fees.mjs";

const compact = new Intl.NumberFormat("en-US", { notation: "compact", maximumFractionDigits: 2 });
const dollars = (value) => "$" + compact.format(value);

export function tierLabel(id, rate) {
  const { tiers } = schedules[id];
  const match = tiers.find(([, fee]) => fee === rate);
  if (!match) return "Custom rate";
  if (tiers.length === 1) return "All volumes";
  return match[0] ? dollars(match[0]) + "+" : "Under " + dollars(tiers[1][0]);
}

export function customRate(id, rate) {
  return rate != null && !schedules[id].tiers.some(([, fee]) => fee === rate) ? rate : null;
}

function option(id, rate, selected, customRate = null) {
  const custom = rate == null;
  const value = custom ? customRate : rate;
  return `<button type="button" role="menuitemradio" aria-checked="${selected}"
    data-rate="${rate ?? ""}" tabindex="${selected ? 0 : -1}">
    <i aria-hidden="true"></i><span>${custom ? "Custom rate" : tierLabel(id, rate)}</span>
    <span>${value == null ? "Enter bps" : value + " bps"}</span></button>`;
}

// A separate top layer keeps a long schedule clear of the fee sheet's scroll area.
// The browser owns inertness, Escape and focus restoration on dismissal.
export function chooseTier(trigger, { id, rate, custom, pointer }, onChoose) {
  const { product, tiers } = schedules[id];
  const manual = customRate(id, rate);
  const menu = document.createElement("dialog");
  menu.id = "tierPicker";
  menu.toggleAttribute("data-pointer", pointer);
  menu.setAttribute("aria-label", product + " volume tier");
  menu.innerHTML = `<div class="tier-title">
      <i class="venue">${mark(id)}</i>${product}
      <button type="button" aria-label="Close volume tiers"><i>${icon("close")}</i></button>
    </div>
    <div class="tier-columns"><span>30-day volume</span><span>Taker fee</span></div>
    <div class="tier-options" role="menu" aria-label="${product} taker fees">
      <div class="tier-list" role="none">
        ${tiers.map(([, fee]) => option(id, fee, fee === rate)).join("")}
      </div>
      ${option(id, null, manual != null, manual ?? custom)}
    </div>`;
  trigger.closest("form").after(menu);
  const options = Array.from(menu.querySelectorAll("[data-rate]"));
  const selected = menu.querySelector('[aria-checked="true"]') ?? options.at(-1);
  const list = menu.querySelector(".tier-list");
  const close = menu.querySelector(".tier-title button");
  const current = () => options.find((button) => button.tabIndex === 0);

  // Native overlay scrollbars disappear on macOS and touch screens. Keep a
  // small position indicator only where the browser doesn't reserve a gutter.
  function indicate() {
    const { clientHeight, scrollHeight, scrollTop } = list;
    const ratio = clientHeight / scrollHeight;
    const show = ratio < 1 && list.offsetWidth === list.clientWidth;
    list.parentElement.style.setProperty("--thumb", (show ? ratio * clientHeight : 0) + "px");
    list.parentElement.style.setProperty("--offset", Math.max(0, scrollTop) * ratio + "px");
  }
  list.onscroll = indicate;

  function place() {
    const rect = trigger.getBoundingClientRect();
    const above = rect.top > innerHeight - rect.bottom;
    const space = above ? rect.top : innerHeight - rect.bottom;
    const x = Math.max(8, Math.min(rect.left, innerWidth - menu.offsetWidth - 8));
    menu.style.setProperty("--x", x + "px");
    menu.style.setProperty("--space", Math.max(160, space - 12) + "px");
    const top = above ? rect.top - menu.offsetHeight - 4 : rect.bottom + 4;
    menu.style.setProperty("--y", Math.max(6, Math.min(top, innerHeight - menu.offsetHeight - 6)) + "px");
    // The mobile close button disappears when the anchored menu takes over.
    if (!options.includes(document.activeElement) && !close.offsetHeight) focus(current());
    if (options.includes(document.activeElement)) reveal(document.activeElement, true);
    indicate();
  }

  // Only scroll the rates, never the fee form underneath the picker.
  function reveal(target, center = false) {
    if (target.parentElement !== list) return;
    const bounds = list.getBoundingClientRect();
    const rect = target.getBoundingClientRect();
    if (center) {
      const rows = Math.floor((bounds.height - rect.height) / (2 * rect.height));
      list.scrollTop += rect.top - bounds.top - rows * rect.height;
    } else if (rect.top < bounds.top - 0.5) list.scrollTop -= bounds.top - rect.top;
    else if (rect.bottom > bounds.bottom + 0.5) list.scrollTop += rect.bottom - bounds.bottom;
    else return false;
    return true;
  }

  function focus(target) {
    for (const button of options) button.tabIndex = button === target ? 0 : -1;
    target.focus({ preventScroll: true });
    reveal(target);
  }

  let prefix = "";
  let typedAt = 0;
  function search(key) {
    const now = performance.now();
    const match = (text) =>
      options.find((button) =>
        button.querySelector("span").textContent.replace(/^\$/, "").toLowerCase().startsWith(text),
      );
    const letter = key.toLowerCase().replace(",", ".");
    prefix = now - typedAt < 800 ? prefix + letter : letter;
    typedAt = now;
    if (!match(prefix)) prefix = letter;
    const target = match(prefix);
    if (target) focus(target);
  }

  menu.onkeydown = (event) => {
    menu.removeAttribute("data-pointer");
    if (event.altKey || event.ctrlKey || event.metaKey) return;
    // WebKit can stop on the dialog itself and Firefox on its scroller.
    // The phone sheet has two tab stops. Tab exits the anchored menu.
    if (event.key === "Tab") {
      if (!close.offsetHeight) return dismiss();
      event.preventDefault();
      if (event.target === close) focus(current());
      else close.focus({ preventScroll: true });
      return;
    }
    const i = options.indexOf(event.target);
    if (i < 0) return;
    if (/^[a-z0-9.,]$/i.test(event.key)) {
      event.preventDefault();
      search(event.key);
      return;
    }
    prefix = "";
    // A wheel or touch scroll can move the focused option entirely out of
    // view. Reveal it before allowing the next deliberate keypress to apply.
    if (event.key === "Enter" || event.key === " ") {
      if (event.repeat || reveal(options[i])) event.preventDefault();
      return;
    }
    const page = Math.max(1, Math.floor(list.clientHeight / options[0].offsetHeight) - 1);
    const destinations = {
      Home: 0,
      End: options.length - 1,
      PageUp: Math.max(0, i - page),
      PageDown: Math.min(i + page, options.length - 1),
      ArrowUp: (i + options.length - 1) % options.length,
      ArrowDown: (i + 1) % options.length,
    };
    if (!Object.hasOwn(destinations, event.key)) return;
    event.preventDefault();
    focus(options[destinations[event.key]]);
  };
  function dispose() {
    menu.onclose = null;
    window.removeEventListener("resize", place);
    trigger.setAttribute("aria-expanded", "false");
    menu.remove();
  }

  // close() returns focus now, but the browser queues its close event. A
  // second keystroke can open a new menu before that event. Retire the old
  // menu synchronously so it cannot reset the new trigger's expanded state.
  function dismiss() {
    menu.close();
    dispose();
  }
  menu.oncancel = (event) => {
    event.preventDefault();
    dismiss();
  };
  menu.onclose = dispose;
  menu.onclick = (event) => {
    const button = event.target.closest("button");
    if (!button && event.target !== menu) return;
    if (!button) {
      const rect = menu.getBoundingClientRect();
      if (
        event.clientX >= rect.left &&
        event.clientX <= rect.right &&
        event.clientY >= rect.top &&
        event.clientY <= rect.bottom
      )
        return;
    }
    dismiss();
    if (button?.hasAttribute("data-rate")) onChoose(button.dataset.rate);
  };
  trigger.setAttribute("aria-expanded", "true");
  trigger.focus({ preventScroll: true });
  selected.autofocus = true;
  menu.showModal();
  place();
  focus(selected);
  window.addEventListener("resize", place);
}
