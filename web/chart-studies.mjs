export const DEFAULT_PERIODS = Object.freeze({
  ema: 12,
  sma: 20,
  bands: 20,
  deviation: 2,
  rsi: 14,
  macdFast: 12,
  macdSlow: 26,
  macdSignal: 9,
  atr: 14,
});

// Wilder and MACD both start with a full-window mean. After that Wilder
// weights a new observation by 1/n, while an EMA uses 2/(n + 1).
function smoother(period, weight = 1 / period) {
  let count = 0;
  let mean = 0;
  return (sample) => {
    if (count < period) {
      mean += (sample - mean) / ++count;
      if (count < period) return undefined;
    } else {
      mean += weight * (sample - mean);
    }
    return mean;
  };
}

function macdStudy({ macdFast, macdSlow, macdSignal }) {
  const ema = (period) => smoother(period, 2 / (period + 1));
  const fast = ema(macdFast);
  const slow = ema(macdSlow);
  const signal = ema(macdSignal);
  return (price, point) => {
    const short = fast(price);
    const long = slow(price);
    if (short === undefined || long === undefined) return;
    point.macd = short - long;
    const line = signal(point.macd);
    if (line === undefined) return;
    point.signal = line;
    point.histogram = point.macd - line;
  };
}

// Recenter each short window on an observed price. Keeping the deviations
// in those coordinates preserves tiny ticks even when the mean rounds.
function windowStats(prices, period, deviation) {
  const start = prices.length - period;
  if (start < 0) return;
  const origin = prices[start];
  let offset = 0;
  for (let i = start; i < prices.length; i++) offset += prices[i] - origin;
  offset /= period;
  const mean = origin + offset;
  if (deviation === undefined) return { mean };
  const deviations = [];
  for (let i = start; i < prices.length; i++) deviations.push(prices[i] - origin - offset);
  const width = deviation * (Math.hypot(...deviations) / Math.sqrt(period));
  return { mean, upper: origin + (offset + width), lower: origin + (offset - width) };
}

export function calculateStudies(bars, enabledSet, periods = DEFAULT_PERIODS, vwapStart = null) {
  const p = { ...DEFAULT_PERIODS, ...periods };
  const enabled = (key) => enabledSet?.has(key);
  const prices = [];
  const macd = enabled("macd") && macdStudy(p);
  const gains = smoother(p.rsi);
  const losses = smoother(p.rsi);
  const range = smoother(p.atr);
  let previous, origin, vwap;
  let emaOffset = 0;
  let volume = 0;
  let vwapStarted = vwapStart === null;

  // One output per input. Time gaps never insert prices or reset the window.
  return bars.map((bar) => {
    // A gap or an expired anchor must not silently rebase VWAP on a later candle.
    if (bar?.time === vwapStart) vwapStarted = true;
    const point = {};
    const { high, low, close } = bar ?? {};
    if (!Number.isFinite(close)) return point;
    origin ??= close;
    if (enabled("ema")) {
      // The chart's standalone EMA starts at the first close.
      emaOffset += (2 / (p.ema + 1)) * (close - origin - emaOffset);
      point.ema = origin + emaOffset;
    }
    if (enabled("sma") || enabled("bands")) {
      prices.push(close);
      const bands = enabled("bands") && windowStats(prices, p.bands, p.deviation);
      if (bands) {
        point.middle = bands.mean;
        point.upper = bands.upper;
        point.lower = bands.lower;
      }
      if (enabled("sma")) {
        const stats = bands && p.sma === p.bands ? bands : windowStats(prices, p.sma);
        if (stats) point.sma = stats.mean;
      }
    }
    if (macd) macd(close - origin, point);
    if (enabled("rsi") && previous !== undefined) {
      const change = close - previous;
      const gain = gains(Math.max(0, change));
      const loss = losses(Math.max(0, -change));
      // Match Flux's trade indicators, including 100 on a flat window.
      if (loss !== undefined) point.rsi = loss === 0 ? 100 : 100 - 100 / (1 + gain / loss);
    }
    if (Number.isFinite(high) && Number.isFinite(low) && high >= low) {
      if (enabled("atr")) {
        const prior = previous ?? close;
        const atr = range(Math.max(high, prior) - Math.min(low, prior));
        if (atr !== undefined) point.atr = atr;
      }
      if (vwapStarted && enabled("vwap") && Number.isFinite(bar.volume) && bar.volume >= 0) {
        if (bar.volume > 0) {
          const typical = close + (high - close + (low - close)) / 3;
          volume += bar.volume;
          vwap ??= typical;
          vwap += (bar.volume / volume) * (typical - vwap);
        }
        if (vwap !== undefined) point.vwap = vwap;
      }
    }
    previous = close;
    for (const key of Object.keys(point)) {
      if (!Number.isFinite(point[key])) delete point[key];
    }
    return point;
  });
}

// Display only. Transform OHLC from the raw bars without changing the
// timestamps, volume or other metadata used by the chart and its inspector.
export function heikinAshi(bars) {
  let previous;
  return bars.map((bar) => {
    const { open, high, low, close } = bar ?? {};
    if (![open, high, low, close].every(Number.isFinite)) return { ...bar };
    const nextOpen = previous ? (previous.open + previous.close) / 2 : (open + close) / 2;
    const nextClose = (open + high + low + close) / 4;
    previous = {
      ...bar,
      open: nextOpen,
      close: nextClose,
      high: Math.max(high, nextOpen, nextClose),
      low: Math.min(low, nextOpen, nextClose),
    };
    return previous;
  });
}
