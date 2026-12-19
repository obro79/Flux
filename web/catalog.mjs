// Keep the display identity, price precision and REST aliases together.
// WebSocket feeds use standard asset names except Bitfinex's long tickers.
const products = [
  ["BTC", "Bitcoin", 2, "XBTUSD", "XXBTZUSD"],
  ["ETH", "Ethereum", 2, "ETHUSD", "XETHZUSD"],
  ["SOL", "Solana", 3],
  ["XRP", "XRP", 5, "XRPUSD", "XXRPZUSD"],
  ["DOGE", "Dogecoin", 6, "XDGUSD", "XDGUSD"],
  ["ADA", "Cardano", 5],
  ["LINK", "Chainlink", 4],
  ["AVAX", "Avalanche", 4],
  ["LTC", "Litecoin", 3, "LTCUSD", "XLTCZUSD"],
  ["SUI", "Sui", 5],
  ["XLM", "Stellar", 6, "XLMUSD", "XXLMZUSD"],
  ["DOT", "Polkadot", 5],
];

export const assets = Object.freeze(Object.fromEntries(products));
export const symbols = Object.freeze(Object.keys(assets));
export const venues = Object.freeze({
  coinbase: "Coinbase",
  kraken: "Kraken",
  bitstamp: "Bitstamp",
  bitfinex: "Bitfinex",
});
const venueIds = Object.keys(venues);
export function marketKey(venue, asset) {
  return venueIds.includes(venue) && symbols.includes(asset) ? venue + ":" + asset : null;
}

export const bitfinexSymbol = (asset) => "t" + asset + (asset.length > 3 ? ":" : "") + "USD";
const kraken = new Map(
  products.map(([asset, , , query = asset + "USD", key = query]) => [asset, { query, key }]),
);
export const krakenPair = (asset) => kraken.get(asset);
const precision = new Map(products.map(([asset, , decimals]) => [asset, decimals]));
export const priceDecimals = (asset) => precision.get(asset) ?? 2;

// The catalog is a display floor. Actual ticks vary by venue and some
// venues use significant figures, so observe prices instead of pinning a table.
const MAX_DIGITS = 8;
const scale = Array.from({ length: MAX_DIGITS + 1 }, (_, digits) => 10 ** digits);
const formats = scale.map(
  (_, digits) =>
    new Intl.NumberFormat("en-US", { minimumFractionDigits: digits, maximumFractionDigits: digits }),
);
export const priceFormat = (digits) => formats[digits];

export function priceDigits(value, minimum) {
  if (!Number.isFinite(value)) return minimum;
  for (let digits = minimum; digits < MAX_DIGITS; digits++) {
    const scaled = value * scale[digits];
    if (Math.abs(scaled - Math.round(scaled)) <= 2 * Number.EPSILON * Math.abs(scaled)) return digits;
  }
  return MAX_DIGITS;
}

// VWAP and other derived values inherit the precision of the underlying
// trades. Their arithmetic should never add digits to a market display.
export function candleDigits(bar, minimum) {
  let digits = priceDigits(bar.open, minimum);
  digits = priceDigits(bar.high, digits);
  digits = priceDigits(bar.low, digits);
  return priceDigits(bar.close, digits);
}

export function formatChange(change) {
  if (!Number.isFinite(change)) return "—";
  if (change === 0) return "0.00%";
  const magnitude = Math.abs(change);
  return (change < 0 ? "−" : "+") + (magnitude < 0.005 ? "<0.01" : magnitude.toFixed(2)) + "%";
}

export function formatPrice(value, asset, prefix = "", digits = priceDecimals(asset)) {
  return Number.isFinite(value) ? prefix + priceFormat(digits).format(value) : "—";
}

export function formatMarketPrice(value, asset, prefix = "") {
  return formatPrice(value, asset, prefix, priceDigits(value, priceDecimals(asset)));
}

// Infer precision from the two observed prices, never their floating-point
// difference. A positive gap below our display limit must not read as zero.
export function formatPriceGap(high, low, asset, prefix = "") {
  if (!Number.isFinite(high) || !Number.isFinite(low)) return "—";
  const digits = priceDigits(high, priceDigits(low, priceDecimals(asset)));
  const gap = high - low;
  const noise = 2 * Number.EPSILON * Math.max(Math.abs(high), Math.abs(low));
  if (Math.abs(gap) <= noise) return formatPrice(0, asset, prefix, digits);
  const unit = 1 / scale[MAX_DIGITS];
  if (gap > 0 && gap + noise < unit) return "<" + formatPrice(unit, asset, prefix, MAX_DIGITS);
  return formatPrice(gap, asset, prefix, digits);
}
