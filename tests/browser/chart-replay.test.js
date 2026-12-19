"use strict";
const { test, before } = require("node:test");
const assert = require("node:assert/strict");

let attachBarReplay, barTimeline;
before(async () => {
  ({ attachBarReplay, barTimeline } = await import("../../web/chart-replay.mjs"));
});

const bars = (minutes) => minutes.map((n) => ({ time: n * 60000, close: 100 + n }));
const snapshot = () => ({
  venue: "kraken",
  asset: "ETH",
  minutes: 1,
  bars: bars([0, 1, 4, 8, 9, 10, 11, 12, 13, 14]),
  otherBars: { coinbase: bars([0, 3, 4, 6, 8, 12, 16]), bitstamp: bars([7, 8]) },
});

test("replay freezes the loaded candles and aligns comparison venues by time across gaps", () => {
  const input = snapshot();
  const history = barTimeline(input);
  input.bars[2].close = 900;
  input.otherBars.coinbase[2].time = 0;
  input.otherBars.bitstamp.length = 0;
  const frame = history.through(3);
  assert.deepEqual(frame.bars, bars([0, 1, 4]));
  assert.deepEqual(frame.otherBars, { coinbase: bars([0, 3, 4]), bitstamp: [] });
  assert.throws(() => frame.bars[0].close++, TypeError);
  assert.throws(() => frame.otherBars.coinbase.pop(), TypeError);
  assert.deepEqual(history.through(4).otherBars.bitstamp, bars([7, 8]));
  assert.equal(history.through(10).otherBars.coinbase.at(-1).time, 12 * 60000);
  for (const count of [0, 11, 1.5]) assert.throws(() => history.through(count), RangeError);
});

// Exercise the control handlers and clock without a browser or public feeds.
function controls(input) {
  const page = new EventTarget();
  const element = () => ({
    style: {
      setProperty(key, value) {
        this[key] = value;
      },
    },
    setAttribute(key, value) {
      this[key] = String(value);
    },
    focus() {
      page.activeElement = this;
    },
    click() {
      this.onclick();
    },
  });
  const nodes = {};
  const trigger = element();
  const root = {
    ...element(),
    ownerDocument: page,
    id: "replayStrip",
    querySelector(selector) {
      return (nodes[selector] ??= element());
    },
    contains(target) {
      return Object.values(nodes).includes(target);
    },
  };
  const changes = [];
  const messages = [];
  const api = attachBarReplay({
    root,
    trigger,
    getSnapshot: () => (typeof input === "function" ? input() : input),
    message: (text) => messages.push(text),
    onChange: () => changes.push(api.current()?.bars.length ?? null),
  });
  return { page, api, root, trigger, changes, messages, get: (name) => nodes["#replay" + name] };
}

test("entry starts paused, stepping and scrubbing stop playback, and the final candle stays frozen", (t) => {
  t.mock.timers.enable({ apis: ["setInterval"] });
  const input = snapshot();
  const { api, trigger, get, changes } = controls(input);
  trigger.click();
  assert.equal(api.playing, false);
  assert.equal(api.current().bars.length, 7);
  input.bars.at(-1).close = 1000;
  get("Play").click();
  t.mock.timers.tick(1000);
  assert.equal(api.current().bars.length, 8);
  get("Prev").click();
  assert(!api.playing);
  get("Play").click();
  get("Range").valueAsNumber = 9;
  get("Range").oninput();
  assert(!api.playing);
  get("Speed").click();
  get("Play").click();
  t.mock.timers.tick(499);
  assert.equal(api.current().bars.length, 9);
  t.mock.timers.tick(1);
  assert.equal(api.current().bars.at(-1).close, 114);
  assert(api.active && !api.playing);
  assert.equal(changes.at(-1), 10);
  get("Play").click();
  assert.equal(api.current().bars.length, 1);
  api.close();
  t.mock.timers.tick(5000);
  assert.equal(api.current(), null);
  assert.equal(changes.at(-1), null);
  api.toggle();
  get("Next").click();
  assert.equal(api.current().bars.length, 8);
});

test("hiding pauses the clock until explicit play and Escape returns focus to the trigger", (t) => {
  t.mock.timers.enable({ apis: ["setInterval"] });
  const { api, root, get, trigger, page } = controls(snapshot());
  api.toggle();
  get("Play").click();
  page.hidden = true;
  page.dispatchEvent(new Event("visibilitychange"));
  page.hidden = false;
  page.dispatchEvent(new Event("visibilitychange"));
  t.mock.timers.tick(2000);
  assert(!api.playing);
  assert.equal(api.current().bars.length, 7);
  const key = (key) => {
    const event = Object.assign(new Event("keydown", { cancelable: true }), { key });
    root.onkeydown(event);
    assert(event.defaultPrevented && event.cancelBubble);
  };
  key("Home");
  key("ArrowLeft");
  assert.equal(api.current().bars.length, 1);
  key("End");
  key("ArrowRight");
  assert.equal(api.current().bars.length, 10);
  key("Escape");
  assert.equal(page.activeElement, trigger);
  assert(!api.active && root.hidden);
});

test("a single candle cannot start a replay", () => {
  const { api, messages, changes } = controls({ ...snapshot(), bars: bars([1]) });
  api.toggle();
  assert(!api.active);
  assert.equal(messages.length, 1);
  assert.deepEqual(changes, []);
});

test("a range action uses the selected snapshot even if a live price has changed", () => {
  const captured = snapshot();
  const latest = snapshot();
  latest.bars[1].close = 999;
  latest.otherBars.coinbase[2].close = 1001;
  const { api, get } = controls(latest);
  api.fromTime(60000, captured);
  assert.equal(api.current().bars.at(-1).close, 101);
  get("Next").click();
  assert.equal(api.current().otherBars.coinbase.at(-1).close, 104);
  api.fromTime(60000, latest);
  assert.equal(api.current().bars.at(-1).close, 101);
  api.close();
  api.fromTime(60000);
  assert.equal(api.current().bars.at(-1).close, 999);
});

test("trigger uses the panned candle if available and otherwise starts near 70%", () => {
  const input = { ...snapshot(), startTime: 0 };
  const { trigger, api, get } = controls(input);
  trigger.click();
  assert.equal(api.current().bars.length, 1);
  assert.equal(get("Range").style["--played"], "0%");
  api.close();
  input.startTime = 3 * 60000;
  trigger.click();
  assert.equal(api.current().bars.length, 7);
});

test("exact jumps pause and reuse one frozen timeline, including peer candles and the last bar", (t) => {
  t.mock.timers.enable({ apis: ["setInterval"] });
  const input = { ...snapshot(), startTime: 0 };
  const read = t.mock.fn(() => input);
  const { api, get } = controls(read);
  api.fromTime(4 * 60000);
  assert.equal(api.playing, false);
  assert.deepEqual(api.current().bars, bars([0, 1, 4]));
  input.bars.at(-1).close = 999;
  input.otherBars.coinbase.at(-2).close = 888;
  get("Play").click();
  api.fromTime(14 * 60000);
  assert.equal(api.playing, false);
  assert.equal(api.current().bars.at(-1).close, 114);
  assert.equal(api.current().otherBars.coinbase.at(-1).close, 112);
  assert.equal(get("Range").style["--played"], "100%");
  api.fromTime(0);
  t.mock.timers.tick(2000);
  assert.deepEqual(api.current().bars, bars([0]));
  assert.deepEqual(api.current().otherBars.coinbase, bars([0]));
  assert.equal(read.mock.callCount(), 1);
});

test("invalid requests never snap across gaps, open the strip or replace an active frame", () => {
  const input = snapshot();
  const { api, messages, changes, root } = controls(input);
  for (const time of [undefined, null, NaN, "0", 3 * 60000]) api.fromTime(time);
  assert.equal(messages.length, 5);
  assert(root.hidden && !api.active);
  assert.deepEqual(changes, []);
  api.fromTime(60000);
  const frame = api.current();
  input.bars.push(...bars([15]));
  api.fromTime(15 * 60000);
  assert.equal(messages.length, 6);
  assert.equal(api.current(), frame);
  assert.deepEqual(changes, [2]);
});
