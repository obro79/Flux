"use strict";
const test = require("node:test");
const assert = require("node:assert/strict");

function fire(target, type, fields = {}) {
  const event = Object.assign(new Event(type, { cancelable: true }), fields);
  target.dispatchEvent(event);
  return event;
}

async function setup() {
  const { attachDrawing } = await import("../../web/drawing.mjs");
  const canvas = Object.assign(new EventTarget(), { ownerDocument: new EventTarget(), style: {} });
  const buttons = {};
  for (const tool of ["cursor", "trend", "level", "measure", "undo", "clear"]) {
    buttons[tool] = Object.assign(new EventTarget(), {
      dataset: { tool },
      setAttribute(key, value) {
        this[key] = value;
      },
    });
  }
  const plot = { canvas, redraw() {} };
  const select = attachDrawing(plot, { querySelectorAll: () => Object.values(buttons) }, () => {});
  select("kraken", "BTC");
  const frame = (scale = 1, digits) => {
    const calls = [];
    const ctx = new Proxy(
      { measureText: () => ({ width: 100 }) },
      {
        get: (target, key) => target[key] ?? ((...args) => calls.push([key, ...args])),
      },
    );
    plot.onDraw({
      ctx,
      digits,
      left: 0,
      right: 400,
      top: 10,
      floor: 300,
      x: (t) => (t / 60000) * scale,
      y: (p) => 300 - p,
      timeAt: (x) => (x * 60000) / scale,
      priceAt: (y) => 300 - y,
    });
    return calls;
  };
  frame();
  const click = (name) => fire(buttons[name], "click");
  const tap = (offsetX, offsetY) => fire(canvas, "click", { offsetX, offsetY, pointerType: "touch" });
  return { plot, buttons, select, frame, click, tap };
}

test("trend previews, reprojects and stays scoped to one market", async () => {
  const { plot, buttons, select, frame, click, tap } = await setup();
  assert.equal(buttons.undo.disabled, true);
  click("trend");
  assert.equal(plot.drawing, true);
  assert.equal(buttons.trend["aria-pressed"], "true");
  tap(10, 200);
  fire(plot.canvas, "pointermove", { offsetX: 40, offsetY: 90 });
  assert.deepEqual(
    frame().find(([key]) => key === "lineTo"),
    ["lineTo", 40, 90],
  );
  tap(50, 100);
  assert.equal(plot.drawing, false);
  assert.equal(buttons.cursor["aria-pressed"], "true");
  select("kraken", "BTC");
  assert.deepEqual(
    frame(2).find(([key]) => key === "lineTo"),
    ["lineTo", 100, 100],
  );
  select("coinbase", "BTC");
  assert.equal(buttons.clear.disabled, true);
  assert.ok(!frame().some(([key]) => key === "lineTo"));
  select("kraken", "BTC");
  assert.equal(buttons.undo.disabled, false);
  click("undo");
  assert.equal(buttons.undo.disabled, true);
});

test("levels, signed measurement, cancellation and clearing", async () => {
  const { plot, buttons, frame, click, tap } = await setup();
  const labels = () =>
    frame()
      .filter(([key]) => key === "fillText")
      .map(([, text]) => text);
  click("level");
  tap(100, 301);
  assert.equal(buttons.clear.disabled, true);
  tap(100, 200);
  assert.deepEqual(labels(), ["100.00"]);
  click("measure");
  tap(30, 200);
  assert.equal(fire(plot.canvas.ownerDocument, "keydown", { key: "Escape" }).defaultPrevented, true);
  tap(50, 230);
  assert.deepEqual(labels(), ["100.00"]);
  click("measure");
  tap(30, 200);
  tap(50, 230);
  assert.match(labels()[1], /-30.00 \(-30.00%\)\s+20m/);
  click("clear");
  assert.deepEqual(labels(), []);
  assert.equal(buttons.undo.disabled, true);
  assert.equal(fire(plot.canvas.ownerDocument, "keydown", { key: "Escape" }).defaultPrevented, false);
});

test("sub-dollar levels and one-tick changes retain the selected asset precision", async () => {
  const { select, frame, click, tap } = await setup();
  select("kraken", "DOGE");
  frame();
  click("level");
  tap(30, 300 - 0.045704);
  click("measure");
  tap(30, 300 - 0.045704);
  tap(31, 300 - 0.045705);
  const labels = frame()
    .filter(([key]) => key === "fillText")
    .map(([, text]) => text);
  assert.equal(labels[0], "0.045704");
  assert.match(labels[1], /^\+0\.000001 \(\+0\.0022%\)/);
  select("kraken", "XRP");
  frame();
  click("level");
  tap(30, 300 - 0.76466);
  assert.equal(frame().find(([key]) => key === "fillText")[1], "0.76466");
});

test("drawing labels use observed quote digits without expanding to arbitrary pointer precision", async () => {
  const { select, frame, click, tap } = await setup();
  select("kraken", "DOGE");
  frame(1, 7);
  click("level");
  tap(30, 300 - 0.04591781234);
  click("measure");
  tap(30, 300 - 0.0459177);
  tap(31, 300 - 0.0459178);
  const labels = frame(1, 7)
    .filter(([key]) => key === "fillText")
    .map(([, text]) => text);
  assert.equal(labels[0], "0.0459178");
  assert.match(labels[1], /^\+0\.0000001 \(\+0\.0002%\)/);
});
