import { venues } from "./catalog.mjs";

// Lower bounds are prior rolling USD spot volume on this venue alone.
// The simulation does not know the user's jurisdiction, discounts or account tier.
export const checkedOn = "2026-12-18";
export const schedules = {
  coinbase: {
    product: "Coinbase Exchange",
    source: "https://help.coinbase.com/en/exchange/trading-and-funding/exchange-fees",
    tiers: [
      [0, 60],
      [10000, 40],
      [50000, 25],
      [100000, 20],
      [1e6, 18],
      [15e6, 16],
      [75e6, 10],
      [250e6, 6],
      [400e6, 4],
    ],
  },
  kraken: {
    product: "Kraken Pro",
    source: "https://www.kraken.com/pro/fees",
    tiers: [
      [0, 80],
      [2500, 60],
      [10000, 38],
      [25000, 35],
      [50000, 30],
      [100000, 25],
      [250000, 22],
      [500000, 20],
      [1e6, 18],
      [2.5e6, 15],
      [5e6, 12],
      [10e6, 10],
      [50e6, 9],
      [100e6, 8],
      [250e6, 7],
      [400e6, 6],
      [500e6, 5],
    ],
  },
  bitstamp: {
    product: "Bitstamp Pro",
    source: "https://www.bitstamp.net/fee-schedule/#all-trading-pairs",
    tiers: [
      [0, 40],
      [10000, 30],
      [100000, 20],
      [500000, 18],
      [1.5e6, 16],
      [5e6, 12],
      [20e6, 10],
      [50e6, 8],
      [100e6, 6],
      [250e6, 5],
      [1e9, 3],
    ],
  },
  bitfinex: {
    product: "Bitfinex spot",
    source: "https://www.bitfinex.com/fees/",
    tiers: [[0, 0]],
  },
};
export function takerBps(venue, usd) {
  if (!Object.hasOwn(schedules, venue) || !Number.isFinite(usd) || usd < 0) return null;
  return schedules[venue].tiers.findLast(([start]) => usd >= start)[1];
}
export const referenceFees = Object.freeze(
  Object.fromEntries(Object.keys(venues).map((id) => [id, takerBps(id, 0)])),
);
