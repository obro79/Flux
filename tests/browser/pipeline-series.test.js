"use strict";
const test = require("node:test");
const assert = require("node:assert/strict");
let createSeries, drawSeries;
test.before(async () => {
  ({ createSeries, drawSeries } = await import("../../web/pipeline-series.mjs"));
});

function sample(sampledAt, published = [0, 0, 0, 0], lag = [0, 0, 0]) {
  return {
    sampledAt,
    ingestionUp: true,
    feeds: ["coinbase", "kraken", "bitstamp", "bitfinex"].map((venue, i) => ({
      venue,
      published: published[i],
    })),
    workers: ["candles", "quotes", "indicators"].map((role, i) => ({ role, lag: lag[i], up: true })),
  };
}

test("first sample has lag but no rate, then elapsed time determines batches/s", () => {
  const series = createSeries();
  const first = series.add(sample(0));
  assert.deepEqual(first, { rate: null, lag: 0, rates: [null], lags: [0], times: [0] });
  const second = sample(1500, [2, 3, 4, 0], [2, 8, 1]);
  second.feeds.reverse();
  assert.deepEqual(series.add(second), { rate: 6, lag: 11, rates: [null, 6], lags: [0, 11], times: [0, 1500] });
  assert.equal(series.add({ ...second, sampledAt: 2500 }).rate, 0);
  assert.deepEqual(first.rates, [null]);
});

test("down ingestion, bad counters, changes to venue set and masked resets invalidate deltas", () => {
  const series = createSeries();
  series.add(sample(0, [10, 0, 0, 0]));
  assert.equal(series.add(sample(1000, [1, 100, 0, 0])).rate, null);
  assert.equal(series.add(sample(2000, [2, 101, 0, 0])).rate, 2);
  assert.equal(series.add({ ...sample(3000), ingestionUp: false }).rate, null);
  assert.equal(series.add(sample(4000)).rate, null);
  assert.equal(series.add(sample(5000, [0, null, 0, 0])).rate, null);
  assert.equal(series.add(sample(6000)).rate, null);
  const partial = sample(7000);
  partial.feeds.pop();
  assert.equal(series.add(partial).rate, null);
  assert.equal(series.add(sample(8000)).rate, null);
});

test("lag requires all three distinct, healthy workers", () => {
  const series = createSeries();
  const bad = [
    (workers) => workers.pop(),
    (workers) => {
      workers[1].role = "quotes";
      workers[0].role = "quotes";
    },
    (workers) => {
      workers[2].up = false;
    },
    ...[null, -1, NaN, "0", Infinity].map((value) => (workers) => {
      workers[0].lag = value;
    }),
  ];
  for (const [i, mutate] of bad.entries()) {
    const data = sample(i * 1000);
    mutate(data.workers);
    assert.equal(series.add(data).lag, null);
  }
  assert.equal(series.add(sample(9000)).lag, 0);
});

test("ignore stale samples and break the chart over a long pause", () => {
  const series = createSeries();
  const first = series.add(sample(1000));
  for (const time of [0, 1000, null, NaN]) assert.deepEqual(series.add(sample(time, [99, 0, 0, 0])), first);
  assert.equal(series.add(sample(2000, [2, 0, 0, 0])).rate, 2);
  assert.deepEqual(series.add(sample(30000, [8, 0, 0, 0], [0, 0, 2])), {
    rate: null,
    lag: 2,
    rates: [null, 2, null, null],
    lags: [0, 0, null, 2],
    times: [1000, 2000, null, 30000],
  });
  assert.equal(series.add(sample(31000, [9, 0, 0, 0])).rate, 1);
});

test("bounded histories contain only observations from this run", () => {
  const series = createSeries();
  let result;
  for (let i = 0; i < 150; i++) result = series.add(sample(2000 * i, [i, 0, 0, 0], [i, 0, 0]));
  assert.deepEqual(result.times, Array.from({ length: 90 }, (_, i) => (60 + i) * 2000));
  assert.deepEqual(result.rates, Array(90).fill(0.5));
  assert.deepEqual(
    result.lags,
    Array.from({ length: 90 }, (_, i) => 60 + i),
  );
  assert.deepEqual(createSeries().add(sample(0)).rates, [null]);
});

test("narrow plot scales, gaps, pointer and keyboard inspection follow actual sample times", (t) => {
  class Node {
    attrs = {};
    children = [];
    setAttribute(name, value) { this.attrs[name] = String(value); }
    removeAttribute(name) { delete this.attrs[name]; }
    replaceChildren(...nodes) { this.children = nodes; }
    getBoundingClientRect() { return { left: 12 }; }
  }
  let resize;
  global.document = { createElementNS: () => new Node() };
  global.ResizeObserver = class {
    constructor(fn) { resize = fn; }
    observe() {}
  };
  t.after(() => {
    delete global.document;
    delete global.ResizeObserver;
  });
  const svg = Object.assign(new Node(), { clientWidth: 284, clientHeight: 94, id: "lagChart" });
  const key = key => svg.onkeydown({ key, preventDefault() {} });
  drawSeries(svg, [0, 3, null, 5], [0, 1000, null, 10000]);
  assert.equal(svg.attrs.viewBox, "0 0 284 94");
  const labels = svg.children.map(node => node.textContent);
  assert.ok(labels.includes("00:00:00") && labels.includes("00:00:10 UTC"));
  assert.ok(labels.includes("0") && labels.includes("6"));
  assert.equal(svg.children.filter(node => node.attrs.stroke === "currentColor").length, 2);
  svg.onfocus();
  assert.equal(svg.attrs["aria-valuetext"], "00:00:10 UTC · 5 records");
  key("ArrowLeft");
  assert.equal(svg.attrs["aria-valuetext"], "00:00:01 UTC · 3 records");
  drawSeries(svg, [3, null, 5, 6], [1000, null, 10000, 11000]);
  assert.equal(svg.attrs["aria-valuetext"], "00:00:01 UTC · 3 records");
  key("End");
  assert.equal(svg.attrs["aria-valuetext"], "00:00:11 UTC · 6 records");
  key("Escape");
  assert.equal(svg.children.at(-1).children.length, 0);
  svg.onpointermove({ clientX: 12 });
  assert.equal(svg.attrs["aria-valuetext"], "00:00:01 UTC · 3 records");
  svg.clientWidth = 640;
  resize();
  assert.equal(svg.attrs.viewBox, "0 0 640 94");
  drawSeries(svg, [null, 0], [11000, 12000]);
  assert.equal(svg.attrs["aria-valuetext"], "00:00:12 UTC · 0 records");
  drawSeries(svg, [], []);
  resize();
  assert.equal(svg.children.length, 0);
  assert.equal(svg.attrs.tabindex, undefined);
});
