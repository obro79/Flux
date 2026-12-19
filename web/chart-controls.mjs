import { icon } from "./marks.mjs";

const captions = {
  price: "Prices in US dollars.",
  percent: "Change from the first visible raw close. Panning shifts the reference.",
  log: "Equal vertical distances show equal percentage moves.",
};
const styles = { candle: "market", area: "area", bar: "ohlc", line: "line", heikin: "heikin" };
export const chartTypes = Object.keys(styles);

export function displaySettings(params) {
  const requested = params.get("scale");
  return {
    scale: Object.hasOwn(captions, requested) ? requested : "price",
    grid: params.get("grid") !== "off",
    extremes: params.get("extremes") !== "off",
  };
}

export function writeDisplayParams(params, settings) {
  if (settings.scale !== "price") params.set("scale", settings.scale);
  for (const key of ["grid", "extremes"]) if (!settings[key]) params.set(key, "off");
}

// DOM focus stays with the menu until a selection, a click away, or Tab.
// Use the visual viewport so a menu still fits a small landscape window.
export function attachMenu(trigger, panel, { prepare, onClose } = {}) {
  const items = Array.from(panel.querySelectorAll("button"));
  let origin = null;
  let restoreTarget = trigger;
  function place() {
    if (panel.hidden) return;
    const area = window.visualViewport;
    const x = (area?.offsetLeft ?? 0) + 6;
    const y = (area?.offsetTop ?? 0) + 6;
    const width = (area?.width ?? innerWidth) - 12;
    const height = (area?.height ?? innerHeight) - 12;
    const box = origin ?? trigger.getBoundingClientRect();
    const below = y + height - box.bottom - 4;
    const above = box.top - y - 4;
    const up = above > below && below < panel.scrollHeight;
    const room = Math.max(below, above);
    panel.style.maxHeight = Math.min(height, room < 218 ? height : room) + "px";
    panel.style.maxWidth = width + "px";
    const alignEnd = panel.id === "chartMenu" || (panel.id === "candleMenu" && !origin);
    const left = alignEnd ? box.right - panel.offsetWidth : box.left;
    const top = up ? box.top - panel.offsetHeight - 4 : box.bottom + 4;
    panel.style.left = Math.max(x, Math.min(left, x + width - panel.offsetWidth)) + "px";
    panel.style.top = Math.max(y, Math.min(top, y + height - panel.offsetHeight)) + "px";
  }
  function close(restore = false) {
    if (panel.hidden) return;
    panel.hidden = true;
    trigger.setAttribute("aria-expanded", "false");
    if (restore) restoreTarget.focus({ preventScroll: true });
    onClose?.(restore ? restoreTarget : null);
  }
  function open(focus, anchor, target = trigger) {
    if (prepare?.(anchor) === false) return;
    origin = anchor;
    restoreTarget = target;
    trigger.setAttribute("aria-expanded", "true");
    panel.hidden = false;
    panel.scrollTop = 0;
    place();
    if (focus) {
      const target = panel.querySelector('button[aria-pressed="true"]') ?? items[0];
      target.focus({ preventScroll: true });
      // Short landscape menus can start with several rows of price data.
      // Reveal the focused action without scrolling the page behind it.
      const below = target.getBoundingClientRect().bottom - panel.getBoundingClientRect().bottom;
      if (below > 0) panel.scrollTop = below + 5;
    }
  }
  trigger.onclick = (event) => (panel.hidden ? open(!event.detail) : close(true));
  trigger.onkeydown = (event) => {
    if (!["ArrowDown", "ArrowUp"].includes(event.key)) return;
    event.preventDefault();
    open(true);
  };
  panel.onkeydown = (event) => {
    const i = items.indexOf(document.activeElement);
    const key = event.key;
    const n = items.length;
    if (!["ArrowUp", "ArrowDown", "ArrowRight", "ArrowLeft", "Home", "End"].includes(key)) return;
    event.preventDefault();
    const delta = key === "ArrowUp" || key === "ArrowLeft" ? -1 : 1;
    items[key === "Home" ? 0 : key === "End" ? n - 1 : (i + delta + n) % n].focus();
  };
  function outside(event) {
    if (!panel.hidden && !panel.contains(event.target) && !trigger.contains(event.target)) close();
  }
  document.addEventListener("pointerdown", outside);
  document.addEventListener("focusin", outside);
  window.addEventListener("resize", place);
  window.visualViewport?.addEventListener("resize", place);
  window.visualViewport?.addEventListener("scroll", place);
  document.addEventListener(
    "scroll",
    (event) => {
      if (panel.hidden || panel.contains(event.target)) return;
      // A phone can scroll its controls into view as a menu opens.
      const bounds = trigger.getBoundingClientRect();
      if (bounds.bottom <= 0 || bounds.top >= innerHeight) close();
      else place();
    },
    true,
  );
  return {
    close,
    show: open,
    get open() {
      return !panel.hidden;
    },
  };
}

export function attachChartControls({
  root,
  settings,
  changeStyle,
  onChange,
  download,
  zoom,
  reset,
  help,
  showRange,
}) {
  const get = (id) => root.querySelector("#" + id);
  const types = attachMenu(get("kindToggle"), get("kindMenu"));
  const options = attachMenu(get("chartOptions"), get("chartMenu"));
  function syncOptions() {
    for (const button of root.querySelectorAll("[data-scale]"))
      button.setAttribute("aria-pressed", settings.scale === button.dataset.scale);
    for (const button of root.querySelectorAll("[data-display]"))
      button.setAttribute("aria-pressed", settings[button.dataset.display]);
    get("scaleNote").textContent = captions[settings.scale];
    get("chartOptions").toggleAttribute(
      "data-active",
      !settings.grid || !settings.extremes || settings.scale !== "price",
    );
  }
  function syncStyle(kind) {
    for (const button of root.querySelectorAll("[data-kind]")) {
      const current = button.dataset.kind === kind;
      button.setAttribute("aria-pressed", current);
      if (current) {
        get("kindIcon").innerHTML = icon(styles[kind]);
        const name = "Chart type, " + button.textContent.trim();
        get("kindToggle").setAttribute("aria-label", name);
        get("kindToggle").title = name;
      }
    }
  }
  get("kindMenu").onclick = (event) => {
    const kind = event.target.closest("[data-kind]")?.dataset.kind;
    if (kind) {
      types.close(true);
      changeStyle(kind);
    }
  };
  get("chartMenu").onclick = (event) => {
    const button = event.target.closest("button");
    if (!button) return;
    const { scale, display } = button.dataset;
    if (scale || display) {
      if (scale) settings.scale = scale;
      if (display) settings[display] = !settings[display];
      syncOptions();
      onChange();
      return;
    }
    if (button.id === "chartOut" || button.id === "chartIn") {
      zoom(button.id === "chartIn" ? 0.8 : 1.25);
      return;
    }
    options.close(true);
    if (button.id === "chartReset") reset();
    if (button.id === "chartStats") showRange();
    if (button.id === "chartGuide") help();
    if (button.id === "chartCSV" || button.id === "chartImage") download(button.id === "chartCSV");
  };
  get("camera").onclick = () => download(false);
  syncOptions();
  return {
    syncStyle,
    close(restore) {
      const wasOpen = types.open || options.open;
      types.close(restore);
      options.close(restore);
      return wasOpen;
    },
  };
}
