"use strict";
const assert = require("node:assert/strict");
const test = require("node:test");

const quote = new Intl.NumberFormat("en-US", { minimumFractionDigits: 2, maximumFractionDigits: 2 });
const periods = { rsi: 14, macdFast: 12, macdSlow: 26, macdSignal: 9, atr: 14 };
let drawOscillator, describeOscillator;
test.before(async () => {
  ({ drawOscillator, describeOscillator } = await import("../../web/chart-oscillator.mjs"));
});

function render(key, points, options = {}) {
  const labels = [],
    strokes = [],
    dots = [],
    fills = [],
    clips = [];
  let depth = 0,
    path,
    dash;
  const ctx = {
    save() {
      depth++;
    },
    restore() {
      depth--;
    },
    beginPath() {
      path = [];
    },
    moveTo(x, y) {
      path.push(["move", x, y]);
    },
    lineTo(x, y) {
      path.push(["line", x, y]);
    },
    stroke() {
      if (path.length) strokes.push({ path, dash, color: this.strokeStyle });
    },
    setLineDash(values) {
      dash = values;
    },
    rect(...rect) {
      path.push(rect);
    },
    clip() {
      clips.push(path[0]);
    },
    arc(x, y) {
      dots.push([x, y]);
    },
    fill() {},
    fillRect(...rect) {
      fills.push({ color: this.fillStyle, rect });
    },
    measureText(text) {
      return { width: text.length * 7 };
    },
    fillText(text, x, y) {
      const size = this.measureText(text).width;
      const left = this.textAlign === "right" ? x - size : x;
      labels.push({ text, left, right: left + size, y });
    },
  };
  drawOscillator({
    ctx,
    key,
    periods,
    points,
    bars: points.map((_, i) => ({ time: i * 1000 })),
    x: (ms) => 10 + ms / 100,
    step: 10,
    interval: 1000,
    scale: 264,
    width: 320,
    top: 100,
    bottom: 172,
    compact: true,
    quote,
    dpr: 2,
    ...options,
  });
  assert.equal(depth, 0);
  return { labels, strokes, dots, fills, clips };
}

test("RSI fixes the 0–100 domain, shades 30–70 and reads the focused bar", () => {
  const { labels, strokes, fills, clips } = render("rsi", [{ rsi: 0 }, { rsi: 44.237 }, { rsi: 100 }], {
    focusIndex: 1,
  });
  const [, first, last] = strokes.at(-1).path;
  const [low, high] = [strokes.at(-1).path[0][2], last[2]];
  assert.equal(first[1], 20);
  assert.ok(high > 100 && low < 172 && high < low);
  assert.deepEqual(
    labels.map((l) => l.text),
    ["RSI 14", "44.24", "70", "30"],
  );
  assert.equal(strokes.filter((s) => s.dash.length).length, 2);
  const [x, top, width, height] = fills[1].rect;
  assert.deepEqual([x, width], [0, 264]);
  assert.ok(Math.abs(top - (high + (low - high) * 0.3)) < 1e-9);
  assert.ok(Math.abs(height - (low - high) * 0.4) < 1e-9);
  assert.deepEqual(clips[0], [0, 100, 320, 72]);
  assert.equal(clips[1][2], 264);
});

test("MACD bars straddle zero, with separate traces and no fabricated signal during warmup", () => {
  const points = [{ macd: 1 }, { macd: 3, signal: 1, histogram: 2 }, { macd: -2, signal: 1, histogram: -3 }];
  const { strokes, fills, labels } = render("macd", points);
  const [positive, negative] = fills.slice(1);
  assert.equal(positive.rect[1], negative.rect[1]);
  assert.ok(positive.rect[3] < 0 && negative.rect[3] > 0);
  assert.notEqual(negative.color, positive.color);
  assert.deepEqual(
    strokes.slice(-2).map((s) => s.path.length),
    [3, 2],
  );
  assert.ok(labels.some((l) => l.text === "0"));
  assert.match(
    describeOscillator("macd", periods, points[2], quote),
    /-2\.00, signal 1\.00, histogram -3\.00/,
  );
  assert.match(describeOscillator("macd", periods, points[0], quote), /signal —, histogram —/);
});

test("ATR breaks on missing prices and missing time buckets, marking isolated samples", () => {
  const points = [1, 2, null, 3, 4, 5].map((atr) => ({ atr }));
  const bars = [0, 1, 2, 3, 5, 6].map((v) => ({ time: v * 1000 }));
  const { strokes, dots, labels } = render("atr", points, { bars });
  const trace = strokes.at(-1).path;
  assert.deepEqual(
    trace.map(([op, x]) => [op, x]),
    [
      ["move", 10],
      ["line", 20],
      ["move", 40],
      ["move", 60],
      ["line", 70],
    ],
  );
  assert.deepEqual(dots, [trace[2].slice(1), trace.at(-1).slice(1)]);
  assert.equal(labels[1].text, "5.00");
  assert.equal(describeOscillator("atr", periods, { atr: 0.000001 }, quote), "ATR 14, 0.000001");
});

test("empty, nonfinite and flat series stay legible at phone and desktop sizes", () => {
  for (const key of ["macd", "atr", "rsi"]) {
    const { strokes, labels } = render(key, [{}, { [key]: NaN }]);
    assert.equal(strokes.length, 0);
    assert.equal(labels[1].text, "Warming up");
    assert.equal(labels[2].text, `First value after ${{ macd: 26, atr: 14, rsi: 15 }[key]} bars`);
    assert.match(describeOscillator(key, periods, undefined, quote), /warming up/);
    assert.equal(render(key, []).dots.length, 0);
    const flat = render(key, [{ [key]: 0 }, { [key]: 0 }]);
    assert.ok(flat.strokes.every((s) => s.path.every(([, x, y]) => Number.isFinite(x + y))));
  }
  for (const width of [320, 1100]) {
    const scale = width - 60;
    const { labels } = render("macd", [{ macd: -0.000000126, signal: 0.00000002, histogram: -0.000000146 }], {
      width,
      scale,
      bottom: width === 320 ? 172 : 235,
      compact: width === 320,
    });
    const legend = labels.filter((l) => l.y < 120);
    assert.equal(legend.length, 4);
    assert.ok(labels.every((l) => l.left >= 0 && l.right <= width));
    assert.ok(legend.every((l, i) => !i || l.left > legend[i - 1].right));
    assert.ok(labels.filter((l) => l.y >= 120).every((l) => l.left >= scale));
  }
});
