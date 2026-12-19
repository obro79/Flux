"use strict";

// One instance per market. Keep output names and warm-up rules in sync with IndicatorSet.
class FluxIndicators {
  constructor() {
    this.prices = [];
    this.returns = [];
    this.changes = 0;
    this.gain = 0;
    this.loss = 0;
    this.fast = FluxIndicators.ema(12);
    this.slow = FluxIndicators.ema(26);
    this.signal = FluxIndicators.ema(9);
  }

  static ema(period) {
    const weight = 2 / (period + 1);
    let count = 0,
      value = 0;
    return (sample) => {
      if (count < period) {
        value += sample;
        if (++count < period) return null;
        value /= period;
      } else {
        value += weight * (sample - value);
      }
      return value;
    };
  }

  // Center before averaging to preserve sub-tick spreads on high-priced markets.
  static moments(window, value) {
    window.push(value);
    if (window.length < 20) return null;
    if (window.length > 20) window.shift();
    const origin = window[0];
    let offset = 0;
    for (const x of window) offset += x - origin;
    offset /= window.length;
    const deviations = window.map((x) => x - origin - offset);
    return { mean: origin + offset, sigma: Math.hypot(...deviations) / Math.sqrt(window.length) };
  }

  rsi(change) {
    const up = Math.max(change, 0);
    const down = Math.max(-change, 0);
    if (this.changes < 14) {
      this.gain += up;
      this.loss += down;
      if (++this.changes < 14) return null;
      this.gain /= 14;
      this.loss /= 14;
    } else {
      this.gain = (this.gain * 13 + up) / 14;
      this.loss = (this.loss * 13 + down) / 14;
    }
    return this.loss === 0 ? 100 : 100 - 100 / (1 + this.gain / this.loss);
  }

  add(price) {
    if (!Number.isFinite(price) || price <= 0) throw new RangeError("Expected a finite positive price");
    const previous = this.prices.at(-1);
    const bands = FluxIndicators.moments(this.prices, price);
    const recent = this.prices.slice(-5);
    const fast = this.fast(price) ?? price;
    const slow = this.slow(price);
    const macd = slow === null ? null : fast - slow;
    const signal = macd === null ? null : this.signal(macd);

    let rsi = null,
      volatility = null;
    if (previous !== undefined) {
      const change = price - previous;
      rsi = this.rsi(change);
      const relative = change / previous;
      const logReturn =
        Math.abs(relative) < 0.5 ? Math.log1p(relative) : Math.log(price) - Math.log(previous);
      volatility = FluxIndicators.moments(this.returns, logReturn)?.sigma ?? null;
    }

    return {
      sma_5: recent.reduce((a, b) => a + b) / recent.length,
      rsi_14: rsi,
      ema_12: fast,
      bb_lower_20: bands ? bands.mean - 2 * bands.sigma : null,
      bb_middle_20: bands?.mean ?? null,
      bb_upper_20: bands ? bands.mean + 2 * bands.sigma : null,
      macd,
      macd_signal: signal,
      macd_histogram: signal === null ? null : macd - signal,
      volatility_20: volatility,
    };
  }
}

// The complete tape fits inside the live consumer's 65,536-entry FIFO.
// FluxTape normalizes UTC timestamps, preserving microseconds for comparisons.
function addIndicators(markets) {
  if (markets.reduce((n, market) => n + market.events.length, 0) > 50000) {
    throw new RangeError("trace supports at most 50,000 events");
  }
  for (const market of markets) {
    const seen = new Map();
    const indicators = new FluxIndicators();
    let snapshot;
    for (const event of market.events) {
      if (event.status === "invalid") continue;
      const key = event.time.slice(0, 16) + ":" + event.id;
      const first = seen.get(key);
      if (first) {
        const same =
          first.time === event.time &&
          first.side === event.side &&
          first.price === event.price &&
          first.size === event.size;
        event.projection = same ? "duplicate" : "conflict";
      } else {
        seen.set(key, event);
        event.projection = "new";
        snapshot = indicators.add(event.price);
      }
      event.indicators = snapshot;
    }
  }
  return markets;
}

if (typeof module !== "undefined") {
  module.exports = FluxIndicators;
  module.exports.addIndicators = addIndicators;
}
