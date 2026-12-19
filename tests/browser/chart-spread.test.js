"use strict";
const assert = require("node:assert/strict");
const test = require("node:test");

let calculateSpreads, describeSpreads, drawSpreads, SPREAD_COLORS;
test.before(async () => {
  ({ calculateSpreads, describeSpreads, drawSpreads, SPREAD_COLORS } =
    await import("../../web/chart-spread.mjs"));
});

const bar = (minute, close = 100, partial = false) => ({ time: minute * 60000, close, partial });

test("spreads use only equal UTC buckets and divide by the selected close", () => {
  const bars = [bar(1), bar(2, 200), bar(4), bar(5)];
  const other = {
    coinbase: [bar(0), bar(2, 201), bar(3, 199), bar(5, 100)],
    bitstamp: [bar(1, 99), bar(4, 102)],
    kraken: bars,
  };
  assert.deepEqual(calculateSpreads(bars, "kraken", other), [
    { coinbase: null, bitstamp: -100, bitfinex: null },
    { coinbase: 50, bitstamp: null, bitfinex: null },
    { coinbase: null, bitstamp: 200, bitfinex: null },
    { coinbase: 0, bitstamp: null, bitfinex: null },
  ]);
});

test("invalid or partial closes on either side produce gaps", () => {
  const invalid = [bar(0, 99, true), bar(1, 0), bar(2, -1), bar(3, Infinity), bar(4, NaN)];
  const valid = invalid.map((_, i) => bar(i));
  for (const [a, b] of [
    [invalid, valid],
    [valid, invalid],
  ]) {
    const points = calculateSpreads(a, "coinbase", { kraken: b });
    assert.ok(points.every((point) => point.kraken === null));
  }
  assert.equal(calculateSpreads([bar(0, 1e-300)], "kraken", { coinbase: [bar(0, 1e300)] })[0].coinbase, null);
});

test("the spoken comparison names the base, sign and missing observations", () => {
  const label = describeSpreads("bitstamp", { coinbase: 0.5, kraken: -2, bitfinex: null });
  assert.match(label, /vs Bitstamp in basis points/);
  assert.match(label, /Coinbase \+0.50, Kraken −2.0, Bitfinex unavailable/);
});

function draw(width, bars, otherBars, status = {}) {
  const height = width < 400 ? 90 : 145;
  const scale = width - 70;
  const labels = [],
    paths = [],
    dots = [];
  let path;
  const ctx = {
    save() {},
    restore() {},
    setLineDash() {},
    clip() {},
    rect() {},
    fillRect() {},
    fill() {},
    measureText(s) {
      return { width: s.length * (width < 400 ? 6.4 : 7) };
    },
    fillText(s, x, y) {
      const w = this.measureText(s).width;
      const left = x - (this.textAlign === "right" ? w : this.textAlign === "center" ? w / 2 : 0);
      assert.ok(left >= 0 && left + w <= width && y >= 5 && y <= height - 5, s);
      for (const prev of labels) {
        if (Math.abs(y - prev.y) < 11) assert.ok(left >= prev.right || left + w <= prev.left, s);
      }
      labels.push({ s, left, right: left + w, y });
    },
    beginPath() {
      path = [];
    },
    moveTo(x, y) {
      path.push(["M", x, y]);
    },
    lineTo(x, y) {
      path.push(["L", x, y]);
    },
    stroke() {
      paths.push({ color: this.strokeStyle, path });
    },
    arc(x, y, r) {
      dots.push([x, y, r]);
    },
  };
  drawSpreads({
    ctx,
    width,
    scale,
    top: 0,
    bottom: height,
    compact: width < 400,
    venue: "coinbase",
    bars,
    interval: 60000,
    x: (time) => 5 + time / 6000,
    points: calculateSpreads(bars, "coinbase", otherBars),
    ...status,
  });
  return { labels: labels.map(({ s }) => s), paths, dots };
}

test("traces stop at missing peer and primary buckets and show isolated observations", () => {
  const bars = [0, 1, 2, 3, 5, 6].map((i) => bar(i));
  const { paths, dots } = draw(390, bars, { kraken: bars.filter((_, i) => i !== 2) });
  const { path } = paths.find((p) => p.color === SPREAD_COLORS.kraken);
  assert.deepEqual(
    path.map(([op, x]) => [op, x]),
    [
      ["M", 5],
      ["L", 15],
      ["M", 35],
      ["M", 55],
      ["L", 65],
    ],
  );
  assert.deepEqual(
    dots.map(([x]) => x),
    [35, 65],
  );
});

test("keys, values and status messages fit phone and desktop panels", () => {
  for (const width of [240, 320, 390, 480, 1500]) {
    const bars = [bar(1), bar(2)];
    const others = { kraken: [bar(2, 99.99999)], bitstamp: [bar(2, 102)], bitfinex: [bar(2, 99)] };
    const { labels } = draw(width, bars, others);
    assert.ok(labels.some((s) => s.includes("−0.001")));
    assert.ok(labels.some((s) => s.includes("+200.0")));
    assert.ok(draw(width, bars, {}).labels.includes("No matching closes"));
    const loading = ["kraken", "bitstamp", "bitfinex"];
    assert.ok(draw(width, bars, {}, { loading }).labels.includes("Loading closes…"));
    assert.ok(draw(width, bars, {}, { failed: loading }).labels.includes("Closes unavailable"));
  }
});

test("all three peers stay visible at a shared zero close", () => {
  const bars = [bar(1)];
  const { dots } = draw(240, bars, { kraken: bars, bitfinex: bars, bitstamp: bars });
  assert.deepEqual(
    dots.map(([, , radius]) => radius),
    [5.5, 4, 2.5],
  );
  assert.equal(new Set(dots.map(([, y]) => y)).size, 1);
});
