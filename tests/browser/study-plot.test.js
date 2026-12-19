"use strict";
const test = require("node:test");
const assert = require("node:assert/strict");

let StudyPlot;
test.before(async () => {
  ({ StudyPlot } = await import("../../web/study-plot.mjs"));
});

function fixture(t, w = 286, h = 215) {
  const paths = [], labels = [], dots = [], events = [];
  let path, dash;
  const ctx = {
    beginPath() { path = []; },
    moveTo(x, y) { path.push(["move", x, y]); },
    lineTo(x, y) { path.push(["line", x, y]); },
    stroke() { if (path.length) paths.push({ color: this.strokeStyle, path, dash }); },
    arc(x, y) { dots.push([x, y]); },
    fillText(text, x, y) { labels.push({ text, x, y }); },
    measureText(text) { return { width: text.length * 7 }; },
    clearRect() { paths.length = labels.length = dots.length = 0; },
    setLineDash(value) { dash = value; }, setTransform() {}, fill() {},
  };
  const canvas = {
    clientWidth: w, clientHeight: h,
    getContext: () => ctx,
    setAttribute(k, v) { this[k] = String(v); },
  };
  globalThis.window = { devicePixelRatio: 2 };
  globalThis.document = { fonts: { ready: Promise.resolve() } };
  globalThis.ResizeObserver = class { observe() {} };
  t.after(() => {
    delete globalThis.window;
    delete globalThis.document;
    delete globalThis.ResizeObserver;
  });
  const plot = new StudyPlot(canvas, (i) => events.push(i));
  return { plot, canvas, dots, labels, paths, events };
}

const start = "2026-12-18T23:58:18.000Z";
const point = (i) => [i, 8, 2, 0, -1];
const empty = (i) => [i, 0, null, null, null];

test("each trace breaks on missing and unmatched minutes and marks isolated observations", (t) => {
  const { plot, paths, dots } = fixture(t);
  plot.update([point(0), point(1), empty(2), point(3), point(6), point(7)], start);
  for (const color of ["#a9b1c1", "#6496ff", "#28c9b6"]) {
    const { path } = paths.find((p) => p.color === color);
    assert.deepEqual(path.map(([op]) => op), ["move", "line", "move", "move", "line"]);
    assert.ok(dots.some(([x, y]) => x === path[2][1] && y === path[2][2]));
  }
});

for (const [w, h] of [[286, 215], [1000, 360]]) {
  test("UTC time ticks and signed USD labels fit a " + w + "px chart", (t) => {
    const { plot, canvas, labels, dots } = fixture(t, w, h);
    plot.update(Array.from({ length: 120 }, (_, i) => point(i)), start);
    assert.equal(canvas.width, 2 * w);
    const times = labels.filter(({ text }) => text.includes(":"));
    assert.ok(times.some(({ text }) => text === "00:00"));
    for (let i = 1; i < times.length; i++) assert.ok(times[i].x - times[i - 1].x >= 50);
    assert.ok(labels.some(({ text }) => text === "$0"));
    assert.ok(labels.some(({ text }) => text === "−$1"));
    assert.ok(dots[0][1] < dots[1][1] && dots[1][1] < dots[2][1]);
    assert.ok(dots.every(([x, y]) => x > 0 && x < w && y > 0 && y < h));
  });
}

test("flat, tiny, empty and single-bucket input have usable scales", (t) => {
  const { plot, labels, dots, canvas, paths } = fixture(t);
  for (const n of [0, -1e-9, 0.00004, 1e7]) {
    plot.update([[0, 1, n, n, n]], start);
    assert.equal(dots.length, 6);
    assert.ok(dots.every(([x, y]) => x > 0 && x < 286 && y > 0 && y < 215));
    const prices = labels.map(({ text }) => text).filter((s) => s.includes("$"));
    assert.equal(new Set(prices).size, prices.length);
    assert.ok(prices.includes("$0"));
  }
  plot.update([empty(0)], start);
  assert.equal(dots.length, 0);
  assert.match(canvas["aria-valuetext"], /No matched orders/);
  plot.update([], start);
  assert.equal(paths.length, 0);
  assert.equal(canvas["aria-disabled"], "true");
});

test("pointer and keyboard inspect the actual bucket, including gaps, without duplicate events", (t) => {
  const { plot, canvas, events, dots, paths } = fixture(t);
  plot.update([point(0), empty(1), point(2), empty(3)], start);
  assert.deepEqual(events, [2]);
  canvas.onpointerdown({ offsetX: 0 });
  canvas.onpointermove({ offsetX: 1 });
  assert.deepEqual(events, [2, 0]);
  const key = (key) => canvas.onkeydown({ key, preventDefault() {} });
  key("ArrowRight");
  assert.match(canvas["aria-valuetext"], /23:59 UTC, No matched orders/);
  const cursor = paths.at(-1).path[0][1];
  assert.equal(dots.length, 6); // Only the two isolated matched minutes.
  assert.ok(dots.every(([x]) => Math.abs(x - cursor) > 1));
  key("End");
  key("ArrowLeft");
  assert.match(canvas["aria-valuetext"], /00:00 UTC, Quoted/);
  key("Home");
  canvas.onpointermove({ offsetX: 286 });
  assert.deepEqual(events, [2, 0, 1, 3, 2, 0, 3]);
});

test("forced colors keep the three legend patterns distinct on light and dark backgrounds", (t) => {
  const { plot, paths } = fixture(t);
  plot.contrast = { matches: true };
  document.querySelector = () => ({});
  t.after(() => { delete globalThis.getComputedStyle; });
  for (const [color, backgroundColor] of [["black", "white"], ["white", "black"]]) {
    globalThis.getComputedStyle = () => ({ color, backgroundColor, borderTopColor: "link" });
    plot.update([point(0), point(1)], start);
    assert.deepEqual(paths.slice(-4, -1).map(p => [p.color, p.dash]), [
      [color, [5, 3]], ["link", []], [color, [2, 3]],
    ]);
  }
});
