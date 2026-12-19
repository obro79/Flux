"use strict";
const test = require("node:test");
const assert = require("node:assert/strict");

let priceDigits, formatMarketPrice, formatPriceGap;
test.before(async () => {
  ({ priceDigits, formatMarketPrice, formatPriceGap } = await import("../../web/catalog.mjs"));
});

test("market labels and spreads preserve finer Kraken and Bitfinex ticks", () => {
  for (const [asset, low, high, gap] of [
    ["DOGE", "0.0459178", "0.0459179", "0.0000001"],
    ["ADA", "0.126211", "0.126212", "0.000001"],
    ["LINK", "7.55604", "7.55605", "0.00001"],
    ["DOGE", "0.00045917", "0.00045918", "0.00000001"],
  ]) {
    assert.equal(formatMarketPrice(Number(low), asset), low);
    assert.equal(formatMarketPrice(Number(high), asset, "$"), "$" + high);
    assert.equal(formatPriceGap(Number(high), Number(low), asset, "$"), "$" + gap);
  }
});

test("asset defaults remain the minimum and subtraction uses both endpoint precisions", () => {
  assert.equal(formatMarketPrice(42000, "BTC", "$"), "$42,000.00");
  assert.equal(formatMarketPrice(7.5, "LINK"), "7.5000");
  assert.equal(formatMarketPrice(0.04, "DOGE"), "0.040000");
  assert.equal(formatPriceGap(42000.01, 42000, "BTC"), "0.01");
  assert.equal(formatPriceGap(7.5561, 7.55609, "LINK"), "0.00001");
  assert.equal(formatPriceGap(7.55601, 7.556, "LINK"), "0.00001");
  assert.equal(formatPriceGap(7.55604, 7.45604, "LINK"), "0.10000");
});

test("binary arithmetic noise does not create finer ticks or exceed eight decimals", () => {
  assert.equal(priceDigits(0.1 + 0.2, 2), 2);
  assert.equal(priceDigits(7.55604 + Number.EPSILON * 4, 4), 5);
  assert.equal(priceDigits(1e-7, 6), 7);
  assert.equal(priceDigits(0.123456789, 2), 8);
  assert.equal(formatMarketPrice(0.1 + 0.2, "ADA"), "0.30000");
  assert.equal(formatMarketPrice(0.123456789, "DOGE"), "0.12345679");
});

test("a positive spread below eight decimal places remains distinct from zero", () => {
  assert.equal(formatPriceGap(0.00045917, 0.00045917, "DOGE"), "0.00000000");
  assert.equal(formatPriceGap(0.000459171, 0.00045917, "DOGE"), "<0.00000001");
});

test("missing and nonfinite endpoints are never coerced into price labels", () => {
  for (const invalid of [undefined, null, NaN, Infinity, -Infinity]) {
    assert.equal(formatMarketPrice(invalid, "BTC", "$"), "—");
    assert.equal(formatPriceGap(invalid, 1, "BTC", "$"), "—");
    assert.equal(formatPriceGap(1, invalid, "BTC", "$"), "—");
  }
});

test("adjacent integer ticks survive formatting across decimal boundaries", () => {
  for (let digits = 2; digits <= 8; digits++) {
    const scale = 10 ** digits;
    // Include carries such as 0.99999999 to 1.00000000, where one endpoint
    // has far fewer observed decimal places and subtraction is inexact.
    for (const whole of [1, 10, 100, 1000, 100000]) {
      for (let offset = -4; offset <= 4; offset++) {
        const ticks = whole * scale + offset;
        const low = ticks / scale;
        const high = (ticks + 1) / scale;
        const label = (price) => formatMarketPrice(price, "BTC").replaceAll(",", "");
        assert.equal(Number(label(low)), low);
        assert.equal(Number(label(high)), high);
        assert.equal(formatPriceGap(high, low, "BTC"), (1 / scale).toFixed(digits));
      }
    }
  }
});
