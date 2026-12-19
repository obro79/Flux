// The live and recorded books include genuine sub-cent changes. Keep zero, missing
// evidence, and a nonzero value below the display threshold distinct.
const formatter = (digits) =>
  new Intl.NumberFormat("en-US", { style: "currency", currency: "USD", maximumFractionDigits: digits });
const standard = formatter(4);
const precise = formatter(5);

export function usd(value, detail = false) {
  if (!Number.isFinite(value)) return "—";
  if (value === 0) return "$0.00";
  const amount = Math.abs(value);
  const sign = value < 0 ? "−" : "";
  if (amount < 0.00001) return sign + "<$0.00001";
  return sign + (detail || amount < 0.0001 ? precise : standard).format(amount);
}

export function signed(value, detail = false) {
  return (value > 0 && Number.isFinite(value) ? "+" : "") + usd(value, detail);
}
