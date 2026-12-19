import { priceFormat } from "./catalog.mjs";

const clamp = (value, min, max) => Math.max(min, Math.min(max, value));
const steps = [1, 1.5, 2, 2.5, 3, 4, 5, 6, 8, 10];

function tickSize(target) {
  const exponent = Math.floor(Math.log10(target));
  const unit = 10 ** exponent;
  const multiple = steps.find((n) => n * unit >= target) ?? 10;
  return {
    step: multiple * unit,
    decimals: clamp((Number.isInteger(multiple) ? 0 : 1) - exponent, 0, 8),
  };
}

// Price is always the underlying coordinate, including for drawings. Only
// the grid, tag format and projection change when switching axis modes.
export function priceAxis({ mode, min, max, reference, top, floor, compact, decimals }) {
  const log = mode === "log";
  const percent = mode === "percent";
  const project = (price) => (log ? Math.log(price / reference) : price);
  const restore = (level) => (log ? Math.exp(level) * reference : level);
  const relative = (price) => ((price - reference) / reference) * 100;
  const mid = (project(min) + project(max)) / 2;
  const span = Math.max(project(max) - project(min), log ? 0.00025 : Math.max(max * 0.00025, 1e-8));
  // Log candles have symmetric multiplicative padding. A linear axis may
  // approach zero, but never let a pointer place a line at a negative price.
  const low = log ? mid - 0.58 * span : Math.max(0, mid - 0.58 * span);
  const high = mid + 0.58 * span;
  const y = (price) => top + ((floor - top) * (high - project(price))) / (high - low);
  const priceAt = (pixel) => restore(high - ((pixel - top) / (floor - top)) * (high - low));
  const first = restore(low);
  const last = restore(high);
  const minGrid = percent ? relative(first) : first;
  const maxGrid = percent ? relative(last) : last;
  const density = Math.max(2, (floor - top) / (compact ? 34 : 40));
  // Do not emit multiple grid lines with the same eight-decimal label.
  const grid = tickSize(Math.max(1e-8, (maxGrid - minGrid) / density));
  const ticks = [];
  const start = Math.ceil(minGrid / grid.step);
  for (let i = 0; i < 64; i++) {
    const value = (start + i) * grid.step;
    if (value > maxGrid) break;
    const price = percent ? reference * (1 + value / 100) : value;
    const pixel = y(price);
    if (!Number.isFinite(pixel) || (ticks.length && ticks.at(-1).y - pixel < 22)) continue;
    const label = priceFormat(grid.decimals).format(value) + (percent ? "%" : "");
    ticks.push({ price, label, y: pixel });
  }
  const percentDigits = Math.max(grid.decimals, 2);
  const format = (price, cursor = false) => {
    if (!percent) return priceFormat(cursor ? Math.max(decimals, grid.decimals) : decimals).format(price);
    const raw = relative(price);
    // Subtracting close quotes can push an exact half step just below
    // its rounding threshold. Only snap within floating-point error.
    const unit = 10 ** -percentDigits;
    const half = (Math.floor(Math.abs(raw) / unit) + 0.5) * unit;
    const epsilon = 2 * Number.EPSILON * Math.max(100, Math.abs(raw));
    const value = Math.abs(Math.abs(raw) - half) < epsilon ? Math.sign(raw) * (half + epsilon) : raw;
    if (value && Math.abs(value) < unit / 2)
      return (value < 0 ? "−" : "+") + "<" + priceFormat(percentDigits).format(unit) + "%";
    return (value > 0 ? "+" : "") + priceFormat(percentDigits).format(value) + "%";
  };
  return { ticks, y, priceAt, format, low: first, high: last };
}
