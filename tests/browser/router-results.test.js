"use strict";
const test = require("node:test");
const assert = require("node:assert/strict");

test("same-millisecond evidence distinguishes changed depth from a replayed held book", async () => {
  const { feedUpdated } = await import("../../web/router-results.mjs");
  const before = {
    seen: 100,
    book: {
      received: 99,
      bids: [[9, 2]],
      asks: [
        [10, 1],
        [11, 3],
      ],
    },
  };
  const arrival = structuredClone(before);
  assert.equal(feedUpdated(before, arrival), false);
  arrival.book.asks[1][1] = 1;
  assert.equal(feedUpdated(before, arrival), true);
  assert.equal(feedUpdated(before, { ...before, seen: 101 }), true);
  assert.equal(feedUpdated(before, { seen: 101, book: null }), false);
});
