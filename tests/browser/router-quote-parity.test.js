const { test } = require("node:test");
const assert = require("node:assert/strict");

const venues = ["coinbase", "kraken", "bitstamp", "bitfinex"];
const fees = Object.freeze({ coinbase: 0, kraken: 4, bitstamp: 11, bitfinex: 0 });

function frame(side, asOf = 1000) {
  const snapshot = Object.fromEntries(
    venues.map((id, i) => {
      const bids = [
        [99 - i, 1],
        [93 - i, 3],
      ];
      const asks = [
        [101 + i, 1],
        [107 + i, 3],
      ];
      return [id, { state: "open", seen: asOf, book: { bids, asks, received: asOf } }];
    }),
  );
  return { asset: "BTC", side, asOf, quantity: 2, fees, snapshot };
}

for (const side of ["buy", "sell"]) {
  test(`${side} reuses opposite-only updates until they invalidate the venue`, async () => {
    const { priceBooks } = await import("../../web/router-quote.mjs");
    const opposite = side === "buy" ? "bids" : "asks";
    const initial = priceBooks(frame(side));
    const fresh = frame(side, 2000);
    fresh.snapshot.coinbase.book[opposite][0][0] = 100;
    const hit = priceBooks(fresh, initial.quoted, initial.curve);
    assert.deepEqual(hit, priceBooks(fresh));
    assert.equal(hit.quoted.result, initial.quoted.result);
    assert.equal(hit.curve, initial.curve);

    const crossed = frame(side, 3000);
    crossed.snapshot.coinbase.book[opposite][0][0] = side === "buy" ? 102 : 98;
    const miss = priceBooks(crossed, hit.quoted, hit.curve);
    assert.deepEqual(miss, priceBooks(crossed));
    assert.notEqual(miss.quoted.result, hit.quoted.result);
    assert.notEqual(miss.curve, hit.curve);
    assert.equal(miss.quoted.result.singles.coinbase, undefined);

    const restored = frame(side, 4000);
    assert.deepEqual(priceBooks(restored, miss.quoted, miss.curve), priceBooks(restored));
  });
}

test("seeded quote transitions match fresh pricing, including gross savings and curve", async () => {
  const { priceBooks } = await import("../../web/router-quote.mjs");
  let seed = 0xa42e6301;
  const pick = (n) => ((seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0) >>> 8) % n;
  for (let i = 0; i < 96; i++) {
    const side = pick(2) ? "buy" : "sell";
    const traded = side === "buy" ? "asks" : "bids";
    const opposite = side === "buy" ? "bids" : "asks";
    const id = venues[pick(venues.length)];
    const before = frame(side);
    const after = frame(side, 2000);
    const book = after.snapshot[id].book;
    const size = (2 + pick(95)) / 100;
    before.quantity = after.quantity = (1 + pick(1800)) / 100;
    const changes = [
      () => {}, // receipts only
      () => {
        book[traded][pick(2)][1] = size;
      },
      () => {
        book[opposite][pick(2)][1] = size;
      },
      () => {
        book[opposite][1][1] = 0;
      },
      () => {
        book[opposite][0][0] = book[traded][0][0];
      },
      () => {
        after.side = side === "buy" ? "sell" : "buy";
      },
      () => {
        after.fees = Object.freeze({ ...fees, [id]: 25 + pick(50) });
      },
      () => {
        after.snapshot[id] = { state: "excluded", book: null };
      },
      () => {
        after.quantity = size;
      },
      () => {
        book[traded][1][0] += size;
      },
      () => {
        book[opposite].pop();
      },
      () => {
        book[traded].pop();
      },
    ];
    changes[i % changes.length]();
    const { quoted, curve } = priceBooks(before);
    const cached = priceBooks(after, quoted, curve);
    assert.deepEqual(cached, priceBooks(after), `step ${i} ${side} ${id}`);
  }
});
