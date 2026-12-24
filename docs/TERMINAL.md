# The Markets site

[Markets](https://flux-markets.vercel.app/) shows 48 markets: BTC, ETH, SOL, XRP, DOGE, ADA, LINK, AVAX, LTC, SUI, XLM and DOT against USD on Coinbase, Kraken, Bitstamp and Bitfinex. The browser connects directly to the four exchanges' WebSockets. Quotes and candle history come through two Vercel functions, with direct public REST calls as a fallback. It is separate from the [Kafka pipeline](ARCHITECTURE.md), needs no exchange account and sends no orders.

## What counts as savings

The router prices one simulated order across all four books. For a buy it multiplies each ask by `1 + fee_bps / 10000`. For a sale it multiplies each bid by `1 − fee_bps / 10000`. It takes the best remaining level until the size fills or the visible liquidity runs out, using scaled integer prices, fees and sizes. Equal effective prices use catalog order. A latency-aware option can decline a split after comparing the quoted saving with recently observed downside ([timing model](EXECUTION.md#timing-model)).

For a buy, savings equal the lowest complete single-venue cost minus the routed cost. For a sale, they equal the routed proceeds minus the highest complete single-venue proceeds. Basis points are that difference divided by the single-venue total, times 10,000. A partial single-venue estimate cannot be the benchmark. A tie shows $0.00. A dash means there is no second eligible venue or no full single-venue fill.

**Worked example** from the [offline browser test](../tests/browser/terminal-router.cjs). Coinbase offers 1 BTC at $10,000, with the next level at $10,030. Kraken offers 4 BTC at $10,003. To buy 3 BTC, Kraken alone costs $30,009. Taking 1 BTC from Coinbase and 2 from Kraken costs $30,006. A 10 bps fee on Coinbase raises its first ask to $10,010, so all 3 BTC go to Kraken and the $3 advantage disappears.

## Reproduce a live snapshot

A signed-out browser froze [four BTC/USD books](results/router-books.json) on the public site at 2026-12-18 15:58:03.202 UTC. These simulations use 25 asks and 25 bids per exchange, with fees set to zero.

| Simulated order and CSV | Best complete single | Routed total | Venues used | Difference |
|---|---:|---:|---:|---:|
| [Buy 1 BTC](results/router-small.csv) | Bitstamp · $45,197.27 | $45,197.27 | 1 | $0.00 |
| [Buy 21.15623353 BTC](results/router-buy.csv) | Kraken · $956,963.53 | $956,505.32 | 3 | $458.21 less paid |
| [Sell 20.09842185 BTC](results/router-sell.csv) | Bitstamp · $908,051.78 | $908,289.56 | 4 | $237.78 more received |

Run `node --test tests/browser/router-csv.test.js` to recompute the three orders and check every exported row offline.

The [savings curve](router.png) jumps just above 14.57816642 BTC, where Bitstamp runs out of visible asks and Kraken becomes the only venue that can fill alone. The result depends on the 25-level limit and the fee assumptions.

## Simulate a fill

Market impact walks one venue's ungrouped book: asks from lowest for a purchase, bids from highest for a sale. Suppose the offers are 1 BTC at $10,001 and 3 BTC at $10,004. Buying 3 BTC takes 1 at the first price and 2 at the second. $30,009 / 3 is a $10,003 average price. Impact is `10,000 × |average − best ask| / best ask`, 2.00 bps rounded. A sale uses the best bid. The [browser test](../tests/browser/terminal-impact.cjs) checks this example and a [separate integer model](../tests/browser/impact.test.js) checks 300 seeded cases.

A curve stops where its side runs out, and a partial fill uses only the visible quantity. The [calculator](../web/impact.mjs) scales decimals to integers before summing.

On December 18, 2026, a signed-out Chrome session froze one book per exchange on the deployed site and downloaded the fills. Each side was recalculated from its prices and quantities. The books were sampled at different times, and all eight simulated fills reached their requested size.

| Snapshot CSV | Received UTC | Size | Buy levels / bps | Sell levels / bps |
| --- | --- | ---: | ---: | ---: |
| [Coinbase BTC/USD](results/impact-coinbase-btc.csv) | 15:44:23.320 | 1 BTC | 13 / 0.67 | 15 / 1.00 |
| [Kraken DOGE/USD](results/impact-kraken-doge.csv) | 15:44:25.371 | 10,000 DOGE | 3 / 2.33 | 1 / 0.00 |
| [Bitstamp ETH/USD](results/impact-bitstamp-eth.csv) | 15:44:27.858 | 10 ETH | 1 / 0.00 | 1 / 0.00 |
| [Bitfinex SOL/USD](results/impact-bitfinex-sol.csv) | 15:44:32.441 | 100 SOL | 4 / 0.76 | 6 / 2.60 |

The [offline test](../tests/browser/impact-csv.test.js) rebuilds each saved calculation. A later [screenshot](impact.png) at 15:44:51 UTC shows the limit: the first 25 asks covered only 0.62429993 BTC of a 1 BTC order.

## Limits of the simulation

The books are independent public samples from different times, with at most 25 levels per side. The model assumes divisible sizes and funds at every venue. The static quote assumes immediate arrival. The latency test uses adjustable delays on the public feed, not private order latency. Minimums, size increments, inventory, queue position, hidden liquidity, transfer costs and depth beyond the visible levels are left out. Results are estimates.

[Routing tests](../tests/browser/router.test.js) compare 200 seeded cases with an exhaustive search over allocations.

## How the chart handles bursts

Live trades are identified by venue, product, UTC minute and trade ID. The first arrival wins, and a changed repeat counts as a conflict. The tab keeps the latest 65,536 identities across markets and 4,096 trades per market ([store](../web/live-store.mjs)).

History and live feeds share no sequence boundary, so the cutoff between them is an estimate. If the newest candle's time, prices and volume are unchanged, the old cutoff stays. A changed or newer candle advances it to the new collection time. Only trades after the cutoff are added. **Partial candle · history gap** means retained data cannot rebuild every trade after the cutoff, so volume and extremes may be incomplete.

A [seeded stress test](../tests/browser/overlap-stress.test.js) compares 48 markets and five intervals against a calculation that keeps all 200,000 accepted trades. Every fourth trade hits one market and event times span two minutes. Of 4,800 comparisons, 4,730 matched exactly and 70 showed a partial candle with missing volume. All 70 kept the correct close. These conditions are deliberately extreme and do not estimate how often gaps occur live.

## Order book safety

Each depth connection starts empty and waits for a snapshot. Coinbase and Bitfinex are checked by sequence number, Kraken by a checksum over its first ten levels, and Bitstamp sends replacement snapshots. An invalid update, crossed book, sequence gap or failed checksum clears the depth and resubscribes. A book without a validated depth update for 10 seconds is left out of routing.

## Checks

### Rendering work

In an [offline Chrome test](../tests/browser/terminal-tape.cjs) with a full 80-row tape, one new trade used to detach and insert 80 rows. It now removes one and inserts one. A [depth test](../tests/browser/live-depth.test.js) cut callbacks from 102 to 1, counting the initial snapshot, for a 30-level book with 100 changes below the visible 25 levels and one burst that reverts within a sampling interval. Both use synthetic input and do not measure exchange latency.

### Paused trades during an outage

In [one signed-out check](results/terminal-outage.json), a Chrome tab paused the BTC tape, downloaded eight trades and was taken offline for 66 seconds. The order book cleared. After reconnecting, all four feeds reopened and history refreshed, and a second download had the same SHA-256 digest. Reconnecting cannot recover every missed trade. The [offline regression](../tests/browser/terminal-rejoin.cjs) uses simulated Bitfinex traffic.

## Router endurance

A [local Chrome test](../tests/browser/router-endurance.cjs) repeatedly prices a 3 BTC buy against four simulated exchanges. Every 90 seconds it exercises the Router and silences Bitfinex for 14 seconds, and the venue must expire and return.

| Build loaded at start | Minutes | Depth messages | UI samples | Recoveries | Long tasks (50 ms+) |
| --- | ---: | ---: | ---: | ---: | ---: |
| [Fee editor release](results/router-endurance/release.jsonl.gz) | 18 | 12,003 | 54 | 12 of 12 | 0 |
| [Before the last layout fix](results/router-endurance/candidate.jsonl.gz) | 30 | 20,004 | 88 | 20 of 20 | 0 |
| [Earlier development build](results/router-endurance/development.jsonl.gz) | 147 | 97,979 | 424 | 98 of 98 | 0 |

All sampled allocations summed to 3 BTC. The [summary](results/router-endurance.json) has the heap and listener counts. These are separate, overlapping runs in headless Chrome on one Apple M4 machine, and later changes are not covered. They cannot show absence of leaks, real exchange availability or production capacity. Check a log with `node scripts/router_endurance.mjs docs/results/router-endurance/release.jsonl.gz`.

## Daily history check

The [December 18 check](results/chart-history.json) returned 240 UTC daily bars for each of 12 pairs at four exchanges, 11,520 bars with no missing intervals in that sample. Future responses can differ. To repeat it against the local preview, run `node scripts/verify_chart_history.mjs http://127.0.0.1:4173`.

## Studies and spread

The [studies](../web/chart-studies.mjs) use the loaded candles, including bars before the visible range. Periods count observed bars and skip gaps.

| Study | Default calculation |
| --- | --- |
| EMA / SMA | EMA starts at the first close, weight `2 / (n + 1)`, n = 12. SMA averages 20 closes. |
| Bollinger bands | Mean of 20 closes ± twice their population standard deviation. |
| VWAP | Volume-weighted mean of `(high + low + close) / 3` from the first loaded bar or a chosen anchor. |
| RSI | Wilder averages over 14 changes, `100 − 100 / (1 + gain / loss)`. Zero average loss gives 100. |
| MACD | 12-bar EMA minus 26-bar EMA, with a 9-bar EMA signal. |
| ATR | Wilder average over 14 bars of `max(high, previous close) − min(low, previous close)`. |

The [exchange spread](../web/chart-spread.mjs) is `10,000 × (other close − selected close) / selected close` in basis points. It compares closes of the same UTC interval, which can come from trades at different instants, and excludes fees and depth.

## Build and test

Use Python 3.12, Node 22 or newer and Chrome, from the repository root. The builder needs a dedicated output directory.

```sh
uv sync --dev --frozen
uv run python -m scripts.build_site --output /tmp/flux-public
node scripts/serve_site.mjs /tmp/flux-public 4173
```

In a second shell:

```sh
node --test tests/browser/*.test.js
npm install --prefix /tmp/flux-ui --ignore-scripts --no-save playwright-core@1.56.1
export NODE_PATH=/tmp/flux-ui/node_modules
for page in replay-precision replay-deadline replay-responsive; do
  node "tests/browser/$page.cjs" http://127.0.0.1:4173/lab.html
done
for file in tests/browser/terminal-*.cjs tests/browser/{markets-search,market-layout,pipeline-offline,evidence-links}.cjs; do
  node "$file" http://127.0.0.1:4173/
done
node tests/browser/terminal.cjs http://127.0.0.1:4173/
```

The `terminal-*.cjs` tests use local fixtures. The last command, `terminal.cjs`, needs real exchange connections.

Publish only the generated directory. Keep local traces, the source tree, environment files and deployment credentials out of it.
