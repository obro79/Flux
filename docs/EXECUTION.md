# How long does a quoted saving last?

A separate study from the [comparison of two routing rules](ROUTING-BENCHMARK.md). It takes one order, a buy of 5 BTC, and asks how much of the saving from splitting it is left after 250 ms and after one second. No orders were sent.

Each time, two choices are fixed at the quote: the split, and the best single exchange that can fill the whole order. Both are then priced on later order books. If prices move, nothing is moved to another exchange.

## Results from the 115-minute run

On 18 December 2026, 16:13 to 18:08 UTC, a local Chrome session recorded 6,659 moments on BTC/USD. The table uses the 5,147 moments at which both choices could be filled completely, at both delays and all three fee levels.

| Fees assumed | Average saving at the quote | After 250 ms | After 1 s | Wins / ties / losses after 1 s |
| --- | ---: | ---: | ---: | ---: |
| Entry level | $4.89 | $5.00 | $5.00 | 55 / 5,092 / 0 |
| $1M earlier volume on each exchange | $18.39 | $18.06 | $17.78 | 5,018 / 0 / 129 |
| None | $6.50 | $4.96 | $3.95 | 4,009 / 89 / 1,049 |

- **At entry fees there was mostly nothing to gain.** Bitfinex is modelled with no fee, so it was nearly always cheapest alone. The median saving was zero. The whole average comes from 55 moments, about $468 each, at which the best single exchange was Bitstamp and not Bitfinex. The likely reason is that Bitfinex's 25 visible price levels could not fill 5 BTC just then. That would make it an effect of the data limit and not of prices. The CSV does not hold the books, so it cannot settle this.
- **Moments near each other are alike.** 6,659 moments from one session are far fewer independent observations, and this page gives no range for the averages.
- **Orders that could not be filled are left out.** At the $1M fee level alone, 738 of 6,659 moments drop out for that reason. That can favour calm and deep markets.
- **Fees decide the result.** A higher saving over the best single exchange does not mean a lower total cost.

## Pricing assumptions

Fees for taking liquidity, in hundredths of a percent, checked on 18 December 2026. The [table in the code](../web/router-fees.mjs) has all levels.

| Exchange | Entry | $1M earlier volume | Source |
| --- | ---: | ---: | --- |
| Coinbase Exchange | 60 | 18 | [Fees](https://help.coinbase.com/en/exchange/trading-and-funding/exchange-fees) |
| Kraken Pro | 80 | 18 | [Fees](https://www.kraken.com/pro/fees) |
| Bitstamp Pro | 40 | 18 | [Fees](https://www.bitstamp.net/fee-schedule/#all-trading-pairs) |
| Bitfinex | 0 | 0 | [Fees](https://www.bitfinex.com/fees/), [not open to US persons](https://support.bitfinex.com/hc/en-us/articles/115003461254-U-S-Person-Frequently-Asked-Questions-FAQ) |

## Timing model

- At the deadline, each part of the order is priced on the last valid book received by then. A book that arrives later cannot change the result.
- An exchange that disconnects, or sends no update for ten seconds, is out for the rest of that trial.
- A saving is given only if both choices fill completely. A partial fill is reported as partial.
- Left out: hidden orders, the queue, minimum sizes, the order's own effect on the market, moving funds between exchanges, and the real time to send an order. The study assumes money ready on every exchange.

## Two recorded examples

Each was picked because it shows something. Neither counts in any average.

**[A saving that turns into a loss](https://flux-markets.vercel.app/study.html#replay).** 5 BTC, $1M fee level, 16:30:03 UTC:

| Delay | 0 | 50 ms | 100 ms | 250 ms | 500 ms | 1 s | 2 s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Split against Bitfinex alone | $22.80 | $22.80 | $24.28 | $4.52 | $7.85 | −$4.02 | $6.75 |

**[Two rules that disagree](https://flux-markets.vercel.app/study.html#decision).** The split looked 16¢ cheaper than Bitfinex alone. The script searched live books for a moment at which the careful rule would reject a split that looked cheaper.

| Delay | Estimated risk | Split | Careful rule |
| --- | ---: | ---: | ---: |
| 250 ms | $0.005 | −$0.96 | −$0.96 |
| 1 s | $0.218 | −$0.86 | $0.00 |
| 2 s | $0.356 | −$1.55 | $0.00 |

At 250 ms the estimate was far too low, and the careful rule lost as much as the other.

![The estimated risk first passed the 16¢ saving at a delay of one second](routing-decision.svg)

## Check it

Offline, from the repository root:

```sh
node scripts/verify_execution.mjs web/router-example.json            # the 5 BTC example
node scripts/verify_execution.mjs web/router-decision-example.json   # the disagreement
```

Both recompute the fills from the recorded books. They cannot prove where the books came from.

The 115-minute run needs the project's Python packages:

```sh
run_dir=$(mktemp -d)
gzip -dc web/router-study.csv.gz > "$run_dir/observations.csv"
cp docs/results/router-study-summary.json "$run_dir/summary.json"
uv run python -m scripts.analyze_router_study "$run_dir" --output "$run_dir/report.json"
uv run python -m scripts.router_risk "$run_dir" --output "$run_dir/risk.json"
```

The CSV holds outcomes, not full books, so its single fills cannot be priced again.
