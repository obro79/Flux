import { DEFAULT_PERIODS } from "./chart-studies.mjs";
import { chartMinutes } from "./chart-intervals.mjs";
import { icon } from "./marks.mjs";

const overlays = ["ema", "sma", "bands", "vwap", "volume"];
const panes = ["rsi", "macd", "atr", "spread"];
const fields = Object.keys(DEFAULT_PERIODS);

function problem(key, text, periods) {
  const n = Number(text);
  if (key === "deviation")
    return /^(?:\d{1,2}(?:\.\d)?|\.\d)$/.test(text) && n >= 0.1 && n <= 10
      ? ""
      : "Use 0.1–10 standard deviations, with up to one decimal.";
  const min = key === "macdSignal" ? 1 : 2;
  if (!/^\d{1,3}$/.test(text) || n < min || n > 200) return `Enter a whole number from ${min} to 200.`;
  if (!key.startsWith("macd")) return "";
  const { macdFast, macdSlow, macdSignal } = { ...periods, [key]: n };
  if (macdFast >= macdSlow) return "Fast must be shorter than slow.";
  if (macdSlow + macdSignal - 1 > 240) return "Slow and signal periods must total 241 or less.";
  return "";
}

const anchorHint = "Right-click a candle or use its ••• menu to anchor.";

function aligned(time, minutes) {
  return (
    Number.isSafeInteger(time) &&
    time >= 0 &&
    time < Date.UTC(10000, 0, 1) &&
    chartMinutes.includes(minutes) &&
    time % (minutes * 60_000) === 0
  );
}

export function indicatorSettings(params, getMinutes = () => Number(params.get("minutes") ?? 5)) {
  const requested = params.get("studies")?.split(",") ?? ["volume"];
  const enabled = new Set(overlays.filter((key) => requested.includes(key)));
  const pane = requested.find((key) => panes.includes(key));
  if (pane) enabled.add(pane);
  let vwapStart = null;
  function setVwapStart(time) {
    if (time !== null && !aligned(time, getMinutes())) return false;
    if (time === vwapStart && (time === null || enabled.has("vwap"))) return false;
    if (time !== null) enabled.add("vwap");
    vwapStart = time;
    return true;
  }
  const anchors = params.getAll("vwapStart");
  if (enabled.has("vwap") && anchors.length === 1 && /^\d{1,16}$/.test(anchors[0]))
    setVwapStart(Number(anchors[0]));

  const periods = { ...DEFAULT_PERIODS };
  for (const key of fields) {
    const values = params.getAll(key);
    if (values.length === 1) periods[key] = Number(values[0]);
  }
  // Validate the MACD triple together so custom values can exceed the default slow period.
  for (const key of fields) {
    const value = params.getAll(key);
    if (problem(key, value.length === 1 ? value[0] : String(DEFAULT_PERIODS[key]), periods)) {
      if (key.startsWith("macd")) {
        for (const k of ["macdFast", "macdSlow", "macdSignal"]) periods[k] = DEFAULT_PERIODS[k];
      } else periods[key] = DEFAULT_PERIODS[key];
    }
  }
  function writeParams(query) {
    query.set("studies", [...enabled].join(","));
    if (enabled.has("vwap") && aligned(vwapStart, getMinutes())) {
      query.set("vwapStart", vwapStart);
      if (!query.has("minutes") && getMinutes() !== 5) query.set("minutes", getMinutes());
    } else query.delete("vwapStart");
    for (const key of fields) {
      if (periods[key] === DEFAULT_PERIODS[key]) query.delete(key);
      else query.set(key, periods[key]);
    }
  }
  return {
    enabled,
    periods,
    writeParams,
    setVwapStart,
    get vwapStart() {
      return vwapStart;
    },
  };
}

function field(key, label, caption = "") {
  const mode = key === "deviation" ? "decimal" : "numeric";
  return `<label class="study-field">${caption}<input type="text" inputmode="${mode}" autocomplete="off"
    data-period="${key}" aria-label="${label}" title="${label}" aria-describedby="studyError"></label>`;
}

function row(key, name, color, controls, hint = "") {
  return `<div class="study-row">
    <label class="study-switch" style="--study-color:${color}">
      <input type="checkbox" value="${key}" ${hint ? `aria-describedby="study-${key}"` : ""}>
      <span>${name}</span>
    </label>${controls}
    ${hint ? `<small id="study-${key}">${hint}</small>` : ""}
  </div>`;
}

function markup() {
  return `<div class="study-head"><strong>Indicators</strong>
    <button type="button" data-reset>Reset defaults</button>
    <button type="button" data-dismiss aria-label="Close indicators"><i>${icon("close")}</i></button>
  </div>
  <div class="study-section">Price chart <span>Periods in bars</span></div>
  ${row("ema", "Exponential MA", "#62baff", field("ema", "EMA period"))}
  ${row("sma", "Simple MA", "#b79bfd", field("sma", "SMA period"))}
  ${row(
    "bands",
    "Bollinger bands",
    "#b1bacb",
    field("bands", "Bollinger period") + field("deviation", "Standard deviations", "σ"),
  )}
  ${row(
    "vwap",
    "VWAP",
    "#f4cb79",
    '<small data-vwap-range>All loaded bars</small><button type="button" data-vwap-clear hidden>All bars</button>',
    anchorHint,
  )}
  ${row("volume", "Volume", "var(--up)", '<small id="volumeUnit"></small>')}
  <div class="study-section">Lower pane <span>Choose up to one</span></div>
  ${row("rsi", "RSI", "#b79bfd", field("rsi", "RSI period"))}
  ${row(
    "macd",
    "MACD",
    "#62baff",
    field("macdFast", "MACD fast period", "Fast") +
      field("macdSlow", "MACD slow period", "Slow") +
      field("macdSignal", "MACD signal period", "Signal"),
  )}
  ${row("atr", "ATR", "#28c9b6", field("atr", "ATR period"))}
  ${row("spread", "Venue spread", "#e7ae62", "", "Other exchange closes vs. this one, in bps")}
  <div id="studyError" role="alert" hidden></div>`;
}

export function attachIndicators({ panel, trigger, params, asset, getMinutes, onChange }) {
  const settings = indicatorSettings(params, getMinutes);
  const { enabled, periods } = settings;
  panel.innerHTML = markup();
  panel.setAttribute("role", "group");
  panel.setAttribute("aria-label", "Chart indicators");
  const boxes = panel.querySelectorAll('input[type="checkbox"]');
  const inputs = panel.querySelectorAll("[data-period]");
  const error = panel.querySelector("#studyError");
  const viewport = window.visualViewport;

  function setAsset(symbol) {
    panel.querySelector("#volumeUnit").textContent = symbol;
  }
  const clearAnchor = panel.querySelector("[data-vwap-clear]");
  function syncAnchor() {
    const { vwapStart } = settings;
    clearAnchor.hidden = vwapStart === null;
    panel.querySelector("[data-vwap-range]").hidden = vwapStart !== null;
    panel.querySelector("#study-vwap").textContent =
      vwapStart === null
        ? anchorHint
        : "From " + new Date(vwapStart).toISOString().replace("T", " ").slice(0, -8) + " UTC";
  }
  function setVwapStart(time, notify = true) {
    if (!settings.setVwapStart(time)) return;
    sync();
    if (notify) onChange();
  }
  clearAnchor.onclick = () => {
    setVwapStart(null);
    panel.querySelector('input[value="vwap"]').focus({ preventScroll: true });
  };
  function sync() {
    syncAnchor();
    for (const box of boxes) box.checked = enabled.has(box.value);
    for (const input of inputs) {
      input.value = periods[input.dataset.period];
      input.removeAttribute("aria-invalid");
    }
    error.hidden = true;
  }
  function setPane(key) {
    if (key !== null && !panes.includes(key)) return;
    const current = panes.find((name) => enabled.has(name)) ?? null;
    if (current === key) return;
    if (current) enabled.delete(current);
    if (key) enabled.add(key);
    sync();
    onChange();
  }

  function close() {
    if (panel.contains(document.activeElement)) document.activeElement.blur();
    panel.hidden = true;
    trigger.setAttribute("aria-expanded", "false");
  }
  function position(event) {
    if (panel.hidden || event?.target === panel) return;
    const anchor = trigger.getBoundingClientRect();
    const x = (viewport?.offsetLeft ?? 0) + 6;
    const y = (viewport?.offsetTop ?? 0) + 6;
    const width = (viewport?.width ?? document.documentElement.clientWidth) - 12;
    const height = (viewport?.height ?? innerHeight) - 12;
    const below = y + height - anchor.bottom - 5;
    const above = anchor.top - 5 - y;
    const up = below < 300 && above > below;
    const space = Math.max(160, up ? above : below);
    panel.style.maxHeight = Math.min(height, space) + "px";
    panel.style.maxWidth = width + "px";
    const left = Math.min(anchor.left, x + width - panel.offsetWidth);
    const top = up ? anchor.top - 5 - panel.offsetHeight : anchor.bottom + 5;
    panel.style.left = Math.max(x, left) + "px";
    panel.style.top = Math.max(y, Math.min(top, y + height - panel.offsetHeight)) + "px";
    if (event?.type === "resize" && panel.contains(document.activeElement))
      document.activeElement.scrollIntoView({ block: "nearest" });
  }
  function toggle(open = panel.hidden) {
    if (!open) return close();
    sync();
    panel.hidden = false;
    trigger.setAttribute("aria-expanded", "true");
    panel.scrollTop = 0;
    position();
  }

  for (const box of boxes) {
    box.onchange = () => {
      if (panes.includes(box.value)) return setPane(box.checked ? box.value : null);
      if (box.checked) enabled.add(box.value);
      else {
        enabled.delete(box.value);
        if (box.value === "vwap") setVwapStart(null, false);
      }
      onChange();
    };
  }
  for (const input of inputs) {
    const key = input.dataset.period;
    input.onfocus = () => input.select();
    input.oninput = () => {
      const message = problem(key, input.value, periods);
      input.setAttribute("aria-invalid", Boolean(message));
      error.hidden = !message;
      error.textContent = message;
      position();
    };
    input.onchange = () => {
      if (problem(key, input.value, periods)) return;
      const value = Number(input.value);
      if (periods[key] === value) return;
      periods[key] = value;
      onChange();
    };
    input.onblur = () => {
      input.value = periods[key];
      input.removeAttribute("aria-invalid");
      error.hidden = true;
    };
    input.onkeydown = (event) => {
      if (event.key === "Escape" && input.value !== String(periods[key])) {
        event.stopPropagation();
        input.value = periods[key];
        input.oninput();
      } else if (event.key === "Enter") {
        event.preventDefault();
        if (!problem(key, input.value, periods)) input.blur();
      }
    };
  }
  panel.querySelector("[data-reset]").onclick = () => {
    const changed =
      enabled.size !== 1 ||
      !enabled.has("volume") ||
      fields.some((key) => periods[key] !== DEFAULT_PERIODS[key]);
    settings.setVwapStart(null);
    enabled.clear();
    enabled.add("volume");
    Object.assign(periods, DEFAULT_PERIODS);
    sync();
    if (changed) onChange();
  };
  panel.querySelector("[data-dismiss]").onclick = () => {
    close();
    trigger.focus();
  };
  trigger.onclick = (event) => {
    toggle();
    if (!panel.hidden && event.detail === 0) boxes[0].focus({ preventScroll: true });
  };
  function outside(event) {
    if (!panel.hidden && !panel.contains(event.target) && !trigger.contains(event.target)) close();
  }
  document.addEventListener("pointerdown", outside);
  document.addEventListener("focusin", outside);
  window.addEventListener("resize", position);
  window.addEventListener("scroll", position, true);
  viewport?.addEventListener("resize", position);
  viewport?.addEventListener("scroll", position);
  setAsset(asset);
  sync();
  return {
    enabled,
    periods,
    writeParams: settings.writeParams,
    get vwapStart() {
      return settings.vwapStart;
    },
    setVwapStart,
    setAsset,
    setPane,
    close,
    toggle,
    isOpen: () => !panel.hidden,
  };
}
