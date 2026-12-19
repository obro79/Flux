"use strict";
const test = require("node:test");
const assert = require("node:assert/strict");

function fire(target, type, props) {
  const event = Object.assign(new Event(type, { cancelable: true }), props);
  target.dispatchEvent(event);
  return event.defaultPrevented;
}

function storage(t) {
  const original = Object.getOwnPropertyDescriptor(globalThis, "localStorage");
  const data = new Map();
  const store = {
    getItem: (key) => data.get(key),
    setItem: (key, value) => data.set(key, value),
    removeItem: (key) => data.delete(key),
  };
  Object.defineProperty(globalThis, "localStorage", { configurable: true, value: store });
  t.after(() => {
    if (original) Object.defineProperty(globalThis, "localStorage", original);
    else delete globalThis.localStorage;
  });
  return { data, store, saved: () => JSON.parse(data.get("flux:drawings:v1:kraken:BTC") ?? "[]") };
}

async function chart() {
  const { attachDrawing } = await import("../../web/drawing.mjs");
  const doc = new EventTarget();
  const canvas = Object.assign(new EventTarget(), { ownerDocument: doc, style: { cursor: "crosshair" } });
  canvas.focus = () => {
    doc.activeElement = canvas;
  };
  const messages = [];
  const buttons = {};
  for (const tool of "cursor trend level measure rect fib magnet undo redo remove clear".split(" ")) {
    buttons[tool] = Object.assign(new EventTarget(), {
      dataset: { tool },
      setAttribute(key, value) {
        this[key] = value;
      },
    });
  }
  const plot = { canvas, redraw() {} };
  const market = attachDrawing(
    plot,
    { dataset: {}, querySelectorAll: () => Object.values(buttons) },
    (message) => messages.push(message),
  );
  const labels = [];
  const frame = {
    ctx: new Proxy(
      {
        measureText: () => ({ width: 80 }),
        fillText: (text) => labels.push(text),
      },
      { get: (obj, key) => obj[key] ?? (() => {}) },
    ),
    x: (time) => time,
    timeAt: (x) => x,
    y: (price) => 300 - price,
    priceAt: (y) => 300 - y,
    left: 0,
    right: 400,
    top: 0,
    floor: 300,
  };
  market("kraken", "BTC");
  plot.onDraw(frame);
  const tool = (name) => fire(buttons[name], "click");
  const pointer = (type, offsetX, offsetY, pointerType = "mouse") =>
    fire(canvas, type, { offsetX, offsetY, pointerType, pointerId: 1, button: 0, isPrimary: true });
  const key = (key, props) => fire(doc, "keydown", { key, ...props });
  return { plot, doc, canvas, market, buttons, tool, pointer, key, frame, labels, messages };
}

test("keyboard placement crosses candle gaps, announces points and releases Enter back to the chart", async (t) => {
  const { saved } = storage(t);
  const { canvas, doc, plot, buttons, messages, key } = await chart();
  plot.bars = [10, 30, 100, 150, 200].map((time) => ({ time, close: 120 }));
  plot.view = { first: 1, lastIndex: 3 };
  const press = (key, modifiers) => fire(canvas, "keydown", { key, ...modifiers });
  assert(!press("Enter"));
  fire(buttons.trend, "click", { detail: 0 });
  assert.equal(doc.activeElement, canvas);
  assert.match(messages.at(-1), /Arrow keys.*Enter.*Esc/);
  assert.equal(plot.cursor.x, 150);
  assert(!press("ArrowLeft", { altKey: true }));
  assert(!press("Enter", { metaKey: true }));
  assert(press("ArrowLeft"));
  assert.equal(plot.cursor.x, 100);
  press("ArrowLeft");
  press("ArrowLeft");
  assert.equal(plot.cursor.x, 30);
  assert(press("Enter"));
  assert(press("Enter", { repeat: true }));
  assert.deepEqual(saved(), []);
  press("ArrowRight");
  press("ArrowUp");
  assert.match(messages.at(-1), /UTC.*123\.00/);
  assert(press("Enter"));
  assert.deepEqual(saved(), [{ tool: "trend", a: { time: 30, price: 120 }, b: { time: 100, price: 123 } }]);
  assert(!plot.drawing);
  assert(!press("Enter"));
  assert(!press("ArrowRight"));
  fire(buttons.rect, "click", { detail: 0 });
  press("Enter");
  assert(key("Escape"));
  assert.equal(plot.cursor, null);
  assert.equal(saved().length, 1);
});

test("keyboard levels can step through snapped prices without changing pointer placement", async (t) => {
  const { saved } = storage(t);
  const { plot, buttons, tool, pointer, frame, canvas } = await chart();
  plot.bars = [{ time: 100, open: 70, close: 100, low: 50, high: 180 }];
  plot.view = { first: 0, lastIndex: 0 };
  frame.snap = (time, y) => ({ time, price: frame.priceAt(y) });
  tool("magnet");
  fire(buttons.level, "click", { detail: 0 });
  for (const key of ["ArrowDown", "ArrowDown", "ArrowUp", "Enter"]) fire(canvas, "keydown", { key });
  assert.deepEqual(saved()[0], { tool: "level", a: { time: 100, price: 70 }, b: null });
  tool("level");
  pointer("click", 230, 140, "touch");
  assert.deepEqual(saved()[1].a, { time: 230, price: 160 });
});

test("touch edits a zone's opposite corner and translates it as one undoable move", async (t) => {
  const { saved } = storage(t);
  const { tool, pointer, key, canvas, plot, buttons } = await chart();
  tool("rect");
  pointer("click", 50, 80);
  assert.deepEqual(saved(), []);
  pointer("click", 180, 220);
  assert.equal(plot.selectedAnnotation, true);
  assert(pointer("pointerdown", 50, 220, "touch"));
  assert(fire(canvas, "touchstart"));
  pointer("pointermove", 30, 230, "touch");
  pointer("pointerup", 30, 230, "touch");
  const corner = { tool: "rect", a: { time: 30, price: 220 }, b: { time: 180, price: 70 } };
  assert.deepEqual(saved(), [corner]);
  pointer("pointerdown", 100, 120);
  pointer("pointermove", 110, 130);
  pointer("pointerup", 120, 140);
  assert.deepEqual(saved()[0], { tool: "rect", a: { time: 50, price: 200 }, b: { time: 200, price: 50 } });
  assert.equal(canvas.style.cursor, "crosshair");
  assert(key("z", { ctrlKey: true }));
  assert.deepEqual(saved(), [corner]);
  assert(key("Z", { shiftKey: true, metaKey: true }));
  assert.equal(saved()[0].a.time, 50);
  pointer("pointerdown", 120, 140);
  pointer("pointerup", 120, 140);
  assert(key("Delete"));
  assert.equal(plot.hasAnnotations, false);
  tool("undo");
  assert.equal(plot.hasAnnotations, true);
  assert.equal(buttons.redo.disabled, false);
  tool("level");
  pointer("click", 100, 20);
  assert.equal(buttons.redo.disabled, true);
  tool("remove");
  assert.equal(saved().length, 1);
});

test("Fibonacci labels follow direction and magnet snaps only available anchors", async (t) => {
  const { saved } = storage(t);
  const { plot, tool, pointer, labels, frame } = await chart();
  frame.snap = (x) => (x < 80 ? { time: 40, price: 100 } : null);
  tool("fib");
  tool("magnet");
  pointer("click", 42, 206);
  pointer("click", 240, 50);
  assert.deepEqual(saved()[0].a, { time: 40, price: 100 });
  assert.deepEqual(saved()[0].b, { time: 240, price: 250 });
  plot.onDraw(frame);
  assert(labels.includes("61.8%  157.30"));
  assert(labels.includes("0%  250.00"));
  pointer("pointerdown", 150, 125);
  pointer("pointerup", 170, 145);
  assert.deepEqual(saved()[0].a, { time: 60, price: 80 });
  assert.deepEqual(saved()[0].b, { time: 260, price: 230 });
  pointer("pointerdown", 260, 70);
  pointer("pointerup", 42, 125);
  assert.deepEqual(saved()[0].b, { time: 40, price: 100 });
});

test("canceled drags, dialogs and market switches never commit a draft or steal a blank pan", async (t) => {
  const { saved } = storage(t);
  const { canvas, doc, tool, pointer, key, market, plot, frame } = await chart();
  tool("trend");
  pointer("click", 10, 110);
  pointer("click", 100, 200);
  const original = saved();
  assert(!pointer("pointerdown", 240, 100, "touch"));
  assert(!fire(canvas, "touchstart"));
  assert(!plot.selectedAnnotation);
  assert(pointer("pointerdown", 55, 155));
  pointer("pointermove", 80, 130);
  pointer("pointercancel", 80, 130);
  assert.deepEqual(saved(), original);
  doc.querySelector = () => true;
  assert(!key("z", { ctrlKey: true }));
  assert(!pointer("pointerdown", 55, 155));
  doc.querySelector = () => null;
  pointer("pointerdown", 10, 110);
  pointer("pointermove", 40, 190);
  market("coinbase", "BTC");
  plot.onDraw(frame);
  pointer("pointerup", 40, 190);
  assert(!plot.hasAnnotations);
  market("kraken", "BTC");
  assert.deepEqual(saved(), original);
  assert((await chart()).plot.hasAnnotations);
});

test("storage bounds, malformed records and disabled persistence leave editing usable", async (t) => {
  const { store, data } = storage(t);
  const { annotations } = await import("../../web/chart-annotations.mjs");
  const key = "flux:drawings:v1:kraken:BTC";
  const level = { tool: "level", a: { time: 0, price: 10 }, b: null };
  const load = () => annotations("kraken:BTC").items;
  data.set(key, "not JSON");
  assert.deepEqual(load(), []);
  data.set(
    key,
    JSON.stringify([
      level,
      null,
      { ...level, tool: "trend" },
      { ...level, tool: "invalid" },
      { tool: "level", a: { time: "1", price: 5 } },
    ]),
  );
  assert.deepEqual(load(), [level]);
  data.set(key, JSON.stringify(Array(101).fill(level)));
  assert.equal(load().length, 100);
  store.getItem =
    store.setItem =
    store.removeItem =
      () => {
        throw new Error("blocked");
      };
  const { plot, tool, pointer, labels, frame } = await chart();
  tool("level");
  pointer("click", 45, 45);
  pointer("pointerdown", 90, 45);
  pointer("pointerup", 90, 120);
  plot.onDraw(frame);
  assert.deepEqual(labels, ["180.00"]);
  tool("clear");
  assert(!plot.hasAnnotations);
});

test("a measure inside a price zone stays editable without moving the zone", async (t) => {
  const { saved } = storage(t);
  const { pointer, tool, plot, key, doc, canvas } = await chart();
  tool("measure");
  pointer("click", 70, 100);
  pointer("click", 170, 200);
  tool("rect");
  pointer("click", 20, 50);
  pointer("click", 210, 240);
  const zone = saved()[1];
  pointer("pointerdown", 120, 100);
  pointer("pointerup", 130, 110);
  pointer("pointerdown", 180, 210);
  pointer("pointerup", 190, 225);
  assert.deepEqual(saved(), [
    { tool: "measure", a: { time: 80, price: 190 }, b: { time: 190, price: 75 } },
    zone,
  ]);
  doc.closest = () => true;
  assert(!key("z", { metaKey: true }));
  assert(!key("Backspace"));
  doc.closest = () => null;
  canvas.hidden = true;
  assert(!key("Delete"));
  assert(!pointer("pointerdown", 130, 110));
  canvas.hidden = false;
  assert(key("Escape"));
  assert(!plot.selectedAnnotation);
  assert.equal(saved().length, 2);
});

test("log Fibonacci labels, strokes, and hit tests use actual retracement prices", async (t) => {
  const { saved } = storage(t);
  const { plot, frame, tool, pointer } = await chart();
  const { priceAxis } = await import("../../web/chart-scales.mjs");
  const axis = priceAxis({
    mode: "log",
    min: 100,
    max: 400,
    reference: 100,
    top: 0,
    floor: 300,
    decimals: 2,
  });
  Object.assign(frame, axis);
  plot.settings = { scale: "log" };
  const strokes = [],
    labels = new Map();
  frame.ctx.lineTo = (x, y) => strokes.push(y);
  frame.ctx.fillText = (text, x, y) => labels.set(text, y);
  tool("fib");
  pointer("click", 30, axis.y(100));
  pointer("click", 270, axis.y(400));
  plot.onDraw(frame);
  const mid = axis.y(250);
  assert(Math.abs(labels.get("50%  250.00") - mid) < 1e-8);
  assert(strokes.some((y) => Math.abs(y - mid) < 1e-8));
  assert(!pointer("pointerdown", 140, axis.y(200)));
  assert(pointer("pointerdown", 140, mid));
  pointer("pointerup", 140, axis.y(125));
  const [{ a, b }] = saved();
  assert(Math.abs(a.price - 50) < 1e-8);
  assert(Math.abs(b.price - 200) < 1e-8);
});

test("invalid prices never reach a log projection or enter storage through a drag", async (t) => {
  const { saved } = storage(t);
  const { geometry, pick } = await import("../../web/chart-annotations.mjs");
  const { frame, tool, pointer } = await chart();
  tool("trend");
  pointer("click", 20, 50);
  pointer("click", 120, 280);
  const original = saved();
  pointer("pointerdown", 70, 165);
  pointer("pointerup", 70, 200);
  assert.deepEqual(saved(), original);
  frame.y = (price) => {
    assert(price > 0);
    return Math.log(price);
  };
  for (const price of [0, -1]) {
    const item = { tool: "fib", a: { time: 1, price }, b: { time: 20, price: 100 } };
    assert.equal(geometry(frame, item), null);
    assert.equal(pick(frame, [item], 10, 5, false, item), undefined);
  }
});

test("Escape and undo cancel drafts first, and redo stays with its own market", async (t) => {
  const { saved } = storage(t);
  const { frame, plot, doc, market, tool, pointer, key } = await chart();
  tool("level");
  pointer("click", 100, 60);
  const original = saved();
  pointer("pointerdown", 50, 60);
  pointer("pointermove", 50, 160);
  assert(key("Escape"));
  pointer("pointerup", 50, 160);
  assert.deepEqual(saved(), original);
  assert(!key("Escape"));
  tool("rect");
  pointer("click", 100, 120);
  doc.querySelector = (selector) => selector.includes("chart-menu");
  assert(!key("Escape"));
  doc.querySelector = () => null;
  assert(key("z", { ctrlKey: true }));
  assert.deepEqual(saved(), original);
  assert(key("z", { ctrlKey: true }));
  market("coinbase", "BTC");
  plot.onDraw(frame);
  assert(!key("z", { metaKey: true, shiftKey: true }));
  market("kraken", "BTC");
  plot.onDraw(frame);
  assert(key("z", { metaKey: true, shiftKey: true }));
  assert.deepEqual(saved(), original);
});

test("rewinding hides future levels and measurements and protects them from edits and history", async (t) => {
  const { saved } = storage(t);
  const { plot, frame, pointer, tool, key, buttons, labels } = await chart();
  tool("level");
  pointer("click", 40, 60);
  tool("level");
  pointer("click", 290, 90);
  tool("measure");
  pointer("click", 260, 120);
  pointer("click", 50, 220);
  const original = saved();
  pointer("pointerdown", 130, 120);
  pointer("pointermove", 130, 160);
  plot.replay = true;
  plot.bars = [{ time: 150 }];
  plot.onDraw(frame);
  pointer("pointerup", 130, 160);
  assert.deepEqual(labels, ["240.00"]);
  assert(!plot.selectedAnnotation);
  assert(!pointer("pointerdown", 70, 90));
  assert(!pointer("pointerdown", 130, 120));
  assert(buttons.clear.disabled);
  assert(buttons.undo.disabled);
  tool("clear");
  assert(!key("z", { ctrlKey: true }));
  assert.deepEqual(saved(), original);
  pointer("pointerdown", 50, 60);
  pointer("pointerup", 50, 70);
  assert.equal(saved()[0].a.price, 230);
  assert(key("z", { ctrlKey: true }));
  assert.deepEqual(saved(), original);
  plot.replay = false;
  labels.length = 0;
  plot.onDraw(frame);
  assert.equal(labels.length, 3);
  assert(!buttons.clear.disabled);
  assert(pointer("pointerdown", 70, 90));
});

test("replay cannot evict the oldest saved level when its anchor is in the future", async (t) => {
  const { data, saved } = storage(t);
  const future = Array.from({ length: 100 }, (_, i) => ({
    tool: "level",
    a: { time: 200 + i, price: 10 + i },
    b: null,
  }));
  data.set("flux:drawings:v1:kraken:BTC", JSON.stringify(future));
  const { plot, frame, buttons, tool, pointer } = await chart();
  plot.replay = true;
  plot.bars = [{ time: 150 }];
  plot.onDraw(frame);
  assert(!plot.hasAnnotations);
  tool("level");
  pointer("click", 100, 120);
  assert.deepEqual(saved(), future);
  assert(buttons.clear.disabled);
  plot.bars.push({ time: 200 });
  plot.onDraw(frame);
  assert(plot.hasAnnotations);
  assert(pointer("pointerdown", 100, 290));
  plot.bars.pop();
  plot.onDraw(frame);
  assert(!plot.selectedAnnotation);
  assert(!plot.hasAnnotations);
});
