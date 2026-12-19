const { test, before } = require("node:test");
const assert = require("node:assert/strict");

let attachChartNavigation, zoomChart, PricePlot;
before(async () => {
  ({ attachChartNavigation, zoomChart } = await import("../../web/chart-navigation.mjs"));
  ({ PricePlot } = await import("../../web/plot.mjs"));
});

function chart(times = Array.from({ length: 100 }, (_, i) => i)) {
  const canvas = new EventTarget();
  canvas.setPointerCapture = (id) => {
    canvas.captured = id;
  };
  canvas.focus = (options) => {
    canvas.focused = options;
  };
  const plot = {
    canvas,
    bars: times.map((time) => ({ time: time * 60_000 })),
    count: 20,
    end: null,
    cursor: null,
    candleAt: PricePlot.prototype.candleAt,
    inspectCandle: PricePlot.prototype.inspectCandle,
    manual: 0,
    defaultCount: () => 20,
    ui: { onManual: () => plot.manual++ },
    reset() {
      this.count = this.end = this.cursor = null;
      this.redraw();
    },
    redraw() {
      const count = this.count ?? this.defaultCount();
      const lastIndex = this.bars.findLastIndex((b) => b.time <= (this.end ?? Infinity));
      const scale = this.width ?? 500;
      const step = scale / (count + 5);
      const right = step * (count - 0.5);
      const end = this.bars[lastIndex].time;
      const x = (time) => right - ((end - time) / 60_000) * step;
      const first = this.bars.findIndex((bar) => bar.time >= end - (count - 1) * 60_000);
      const rawBars = this.bars;
      this.rawBars = rawBars;
      this.view = { left: step / 2, right, scale, step, interval: 60_000, first, lastIndex, x, rawBars };
      this.inspected = this.inspectCandle(this.bars.slice(first, lastIndex + 1), x);
    },
  };
  const fire = (type, props = {}) => {
    const event = new Event(type, { cancelable: true });
    Object.assign(event, {
      pointerType: "mouse",
      isPrimary: true,
      button: 0,
      pointerId: 1,
      clientX: 200,
      clientY: 50,
      offsetX: 200,
      offsetY: 50,
      ...props,
    });
    canvas.dispatchEvent(event);
    return event.defaultPrevented;
  };
  plot.redraw();
  attachChartNavigation(plot);
  return { plot, fire, key: (key) => fire("keydown", { key }) };
}

test("arrow keys follow observed bars across gaps, Home reveals the start and End resumes live", () => {
  const { plot, key } = chart([0, 2, 3, 9, 19, 44, 50, 60]);
  const check = (time) => assert.equal(plot.cursor.x, plot.view.x(time * 60_000));
  assert.ok(key("ArrowLeft"));
  check(50);
  key("ArrowLeft");
  check(44);
  key("ArrowLeft");
  check(19);
  assert.equal(plot.end, 19 * 60_000);
  key("Home");
  check(0);
  key("ArrowLeft");
  check(0);
  for (const time of [2, 3, 9, 19, 44, 50, 60]) {
    key("ArrowRight");
    check(time);
  }
  assert.equal(plot.end, null);
  key("Home");
  key("End");
  assert.equal(plot.end, null);
  assert.equal(plot.cursor, null);
  assert.equal(plot.count, 20);
});

test("Shift-wheel anchors time to the pointer and leaves browser shortcuts alone", () => {
  const { plot, fire } = chart();
  const wheel = { shiftKey: true, deltaY: -100, offsetX: 125 };
  for (const modifier of ["ctrlKey", "metaKey", "altKey"]) {
    assert.equal(fire("wheel", { ...wheel, [modifier]: true }), false);
    assert.equal(fire("keydown", { key: "=", [modifier]: true }), false);
  }
  assert.equal(fire("wheel", { deltaY: -1 }), false);
  assert.equal(plot.manual, 0);
  const anchor = 99 - (plot.view.right - wheel.offsetX) / plot.view.step;
  assert.ok(fire("wheel", wheel));
  assert.equal(plot.count, 17);
  assert.ok(Math.abs(plot.view.x(anchor * 60_000) - wheel.offsetX) <= plot.view.step / 2);
  assert.equal(plot.manual, 1);
  assert.ok(fire("wheel", { shiftKey: true, deltaX: 100, offsetX: 125 }));
  assert.equal(plot.end, null);
});

test("zoom across a gap keeps the candle under the pointer visible", () => {
  const { plot } = chart([0, 2, 80, 99]);
  zoomChart(plot, 0.8, plot.view.left);
  assert.equal(plot.end, 80 * 60_000);
  assert.equal(plot.view.x(80 * 60_000), plot.view.right);
});

test("zoom controls stay bounded and both reset gestures clear manual state", () => {
  const { plot, key, fire } = chart();
  key("+");
  assert.equal(plot.count, 16);
  key("-");
  assert.equal(plot.count, 20);
  zoomChart(plot, 0.01);
  assert.equal(plot.count, 12);
  zoomChart(plot, 100);
  assert.equal(plot.count, 240);
  key("Escape");
  assert.equal(plot.count, null);
  key("=");
  assert.equal(plot.count, 16);
  fire("dblclick");
  assert.equal(plot.count, null);
  assert.equal(plot.manual, 7);
});

test("touch inspection survives pointerleave, vertical scroll, pinch and lost capture cancel drags", () => {
  const { plot, fire } = chart();
  const touch = { pointerType: "touch" };
  fire("pointerdown", touch);
  fire("pointerup", touch);
  fire("lostpointercapture", touch);
  fire("pointerleave", touch);
  assert.deepEqual(plot.cursor, { x: 210, time: 90 * 60_000 });
  assert.deepEqual(plot.canvas.focused, { preventScroll: true });
  fire("blur");
  assert.equal(plot.cursor, null);
  for (const cancel of ["pointercancel", "lostpointercapture", "pointerdown"]) {
    fire("pointerdown", touch);
    assert.equal(fire("pointermove", { ...touch, clientX: 220, clientY: 120 }), false);
    fire(cancel, cancel === "pointerdown" ? { ...touch, pointerId: 2, isPrimary: false } : touch);
    fire("pointermove", { ...touch, clientX: 330 });
    assert.equal(plot.end, null);
    assert.equal(plot.cursor, null);
  }
});

test("keyboard and tap selections stay on one UTC candle across ticks, resize, zoom and pan", () => {
  for (const input of ["keyboard", "touch"]) {
    const { plot, key, fire } = chart();
    const time = 98 * 60_000;
    if (input === "keyboard") key("ArrowLeft");
    else {
      fire("pointerdown", { pointerType: "touch", offsetX: plot.view.x(time) });
      fire("pointerup", { pointerType: "touch" });
    }
    const check = () => {
      assert.equal(plot.inspected.time, time);
      assert.equal(plot.cursor.x, plot.view.x(time));
      assert.equal(plot.candleAt(plot.cursor.x, plot.cursor.time).time, time);
    };
    check();
    plot.bars = [...plot.bars.slice(1), { time: 100 * 60_000 }];
    plot.redraw();
    check();
    plot.width = 320;
    plot.redraw();
    check();
    fire("blur", { relatedTarget: { closest: (selector) => selector.includes("#chartOptions") } });
    check();
    key("+");
    check();
    fire("pointerdown", { pointerType: "touch" });
    fire("pointermove", { pointerType: "touch", clientX: 215 });
    fire("pointerup", { pointerType: "touch" });
    check();
    key("ArrowLeft");
    assert.equal(plot.inspected.time, time - 60_000);
  }
});

test("a tap before repaint uses the displayed bars, and a candle leaving the window expires", () => {
  const { plot, fire } = chart();
  const time = plot.bars[plot.view.first].time;
  plot.bars = [...plot.bars.slice(1), { time: 100 * 60_000 }];
  plot.rawBars = plot.bars;
  assert.equal(plot.candleAt(plot.view.left).time, time);
  fire("pointerdown", { pointerType: "touch", offsetX: plot.view.left });
  assert.equal(plot.inspected, null);
  assert.ok(plot.cursor.expired);
  assert.equal(plot.candleAt(plot.view.left, time), null);
});

test("a missing selection expires without choosing its neighbor, mouse hover still follows pixels", () => {
  const { plot, fire, key } = chart();
  key("ArrowLeft");
  const { x, time } = plot.cursor;
  plot.bars = plot.bars.filter((bar) => bar.time !== time);
  plot.rawBars = plot.bars;
  assert.equal(plot.candleAt(x, time), null);
  plot.redraw();
  assert.ok(plot.cursor.expired);
  assert.equal(plot.inspected, null);
  fire("pointermove", { offsetX: plot.view.right });
  assert.equal(plot.inspected.time, 99 * 60_000);
  plot.bars.push({ time: 100 * 60_000 });
  plot.redraw();
  assert.equal(plot.inspected.time, 100 * 60_000);
});

test("drag pans to both boundaries and drawing tools own their input", () => {
  const { plot, fire, key } = chart();
  plot.drawing = true;
  fire("pointerdown");
  assert.equal(plot.canvas.captured, undefined);
  assert.equal(key("Home"), false);
  assert.equal(fire("wheel", { shiftKey: true, deltaY: 1 }), false);
  fire("dblclick");
  assert.equal(plot.manual, 0);
  plot.drawing = false;
  fire("pointerdown");
  assert.equal(plot.canvas.captured, 1);
  fire("pointermove", { clientX: 2200 });
  assert.equal(plot.end, 19 * 60_000);
  assert.equal(plot.cursor, null);
  fire("pointermove", { clientX: 180 });
  assert.equal(plot.end, null);
  fire("pointerup");
});
