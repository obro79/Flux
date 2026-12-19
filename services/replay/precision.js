"use strict";

// Formatting is a view over parsed numbers. Never feed a label back into the
// replay, a reconciliation decision, or the downloaded CSV.
const FluxPrecision = (() => {
  const formats = new Map();
  function format(n, digits = 0) {
    if (!Number.isFinite(n)) return "—";
    if (!formats.has(digits)) {
      formats.set(
        digits,
        new Intl.NumberFormat("en-US", {
          minimumFractionDigits: digits,
          maximumFractionDigits: digits,
        }),
      );
    }
    return formats.get(digits).format(n);
  }

  // Carry forward only the precision seen up to this arrival. A finer tick
  // later in the recording must not change an earlier view after seeking.
  function priceDigits(value, previous = 0) {
    if (!(value > 0) || !Number.isFinite(value) || previous === 8) return previous;
    const minimum = value < 1 ? 6 : value < 500 ? 3 : 2;
    const [coefficient, exponent = 0] = String(value).split("e");
    const fraction = coefficient.split(".")[1]?.length ?? 0;
    return Math.min(8, Math.max(previous, minimum, fraction - Number(exponent)));
  }

  function price(value, digits) {
    if (!Number.isFinite(value)) return "—";
    if (value !== 0 && (Math.abs(value) < 1e-7 || Math.abs(value) >= 1e10)) return compact(value);
    return format(value, digits);
  }

  const significant = new Intl.NumberFormat("en-US", { maximumSignificantDigits: 8 });
  function compact(value) {
    if (!Number.isFinite(value)) return "—";
    if (value !== 0 && (Math.abs(value) < 1e-6 || Math.abs(value) >= 1e10)) {
      return Number(value.toPrecision(8)).toExponential();
    }
    return significant.format(value);
  }

  // Tape cells fit ten monospace characters on the narrowest layout.
  // Keep the readout, hover and selected trade independent of this limit.
  function tapeSize(value) {
    const text = compact(value);
    return text.length <= 10 ? text : Number(value.toPrecision(5)).toExponential();
  }

  // The chart can show a few grid lines inside a single price increment.
  // Choose decimals from the step, not a rounded pair straddling a boundary.
  function gridDigits(step, digits) {
    if (!(step > 0) || !Number.isFinite(step)) return digits;
    const [scaled, exponent] = step.toExponential(1).split("e");
    const extra = Number.isInteger(Number(scaled)) ? 0 : 1;
    return Math.min(14, Math.max(digits, extra - Number(exponent)));
  }

  function change(percent) {
    if (!Number.isFinite(percent)) return "";
    if (percent === 0) return "0.00%";
    const magnitude = Math.abs(percent);
    return (percent > 0 ? "+" : "−") + (magnitude < 0.005 ? "<0.01" : format(magnitude, 2)) + "%";
  }

  return { format, priceDigits, gridDigits, price, compact, tapeSize, change };
})();

if (typeof module !== "undefined") module.exports = FluxPrecision;
