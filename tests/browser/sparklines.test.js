"use strict";
const test = require("node:test");
const assert = require("node:assert/strict");

let drawMini;
test.before(async () => {
  ({ drawMini } = await import("../../web/sparklines.mjs"));
});

const now = Date.UTC(2026, 0, 2);
const edge = now - 86400000;
const bar = (quarter, close) => ({ time: edge + quarter * 900000, close });

function svg() {
  const attrs = new Map([["class", "mini"]]);
  let markup = "";
  return {
    dataset: {},
    writes: 0,
    setAttribute: (key, value) => attrs.set(key, value),
    getAttribute: (key) => attrs.get(key) ?? null,
    classList: { contains: (name) => attrs.get("class").split(" ").includes(name) },
    get innerHTML() {
      return markup;
    },
    set innerHTML(value) {
      this.writes++;
      markup = value;
    },
    get childElementCount() {
      return (markup.match(/<path\b/g) || []).length;
    },
    replaceChildren() {
      this.innerHTML = "";
    },
  };
}

test("quote direction updates reuse the same history and SVG paths", () => {
  const el = svg();
  let reads = 0;
  const bars = [bar(1, 10), bar(50, 13), bar(95, 12)];
  const snapshot = {
    get bars() {
      reads++;
      return bars;
    },
  };
  drawMini(el, snapshot, 1, now + 1);
  assert.ok(el.childElementCount > 0);
  assert.ok(reads > 0);
  assert.equal(el.getAttribute("class"), "mini up");
  const initial = { reads, writes: el.writes };
  drawMini(el, snapshot, -1, now + 1000);
  assert.equal(el.getAttribute("class"), "mini down");
  drawMini(el, snapshot, 0, now + 2000);
  assert.equal(el.getAttribute("class"), "mini flat");
  drawMini(el, snapshot, null, now + 3000);
  assert.equal(el.getAttribute("class"), "mini up");
  assert.deepEqual({ reads, writes: el.writes }, initial);
});

test("sparse history includes the exact 24h edge and expires one millisecond later", () => {
  const el = svg();
  const snapshot = { bars: [bar(-1, 1), bar(0, 15), bar(90, 10)] };
  drawMini(el, snapshot, null, now);
  assert.ok(el.childElementCount > 0);
  assert.equal(el.getAttribute("class"), "mini down");
  drawMini(el, snapshot, null, now + 1);
  assert.equal(el.innerHTML, "");
});

test("a reused watchlist slot follows the new symbol and clears missing or short history", () => {
  const el = svg();
  const peak = { bars: [bar(2, 10), bar(40, 12), bar(94, 10)] };
  const dip = { bars: [bar(2, 10), bar(40, 8), bar(94, 10)] };
  drawMini(el, peak, null, now);
  assert.equal(el.getAttribute("class"), "mini flat");
  const first = el.innerHTML;
  drawMini(el, dip, null, now);
  assert.ok(el.childElementCount > 0);
  assert.notEqual(el.innerHTML, first);
  for (const missing of [undefined, { bars: [] }, { bars: [bar(95, 12)] }]) {
    drawMini(el, missing, 2, now);
    assert.equal(el.innerHTML, "");
    drawMini(el, peak, null, now);
    assert.equal(el.innerHTML, first);
  }
});
