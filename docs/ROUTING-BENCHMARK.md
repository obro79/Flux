# When should a router give up a split order?

A large order can be cheaper if it is split over several exchanges. But prices move while the order is on its way, and the saving can be gone when it arrives.

This study compares two rules on recorded order books. No orders were sent.

- **Quote only** always takes the split that looks cheapest now.
- **Latency aware** looks at how much that saving moved over the last 25 seconds. If a bad case, the worst fifth of those moves, would use up the saving, it sends the whole order to the best single exchange instead.

Both rules decide before the later books are known, and both are compared with that single exchange.

## Result

The careful rule lost to the single exchange less often, but it also saved slightly less on average, in both runs.

| 18 December 2026 | First run, 18:20 UTC | Repeat, 21:51 UTC |
| --- | ---: | ---: |
| Moments recorded | 2,120 | 2,124 |
| Simulated orders, 16 for each moment | 33,920 | 33,984 |
| Of those, filled completely and compared | 33,583 | 32,909 |
| Orders that did worse than the single exchange | 677 → 504 | 1,744 → 981 |
| Change in the average saving per order | −0.15¢ | −1.43¢ |
| 95% range of that change | −0.29¢ to −0.02¢ | −9.8¢ to +7.7¢ |
| Orders for which the best route was one exchange anyway, so the rules could not differ | 16,705 | 13,577 |
| Times the rule gave up the split: loss avoided / gain missed / no difference | 173 / 443 / 6 | 763 / 1,384 / 3 |
| Average of each rule's worst 5% | −$0.46 → −$0.41 | −$15.10 → −$11.96 |

For scale, the quote-only rule saved $10.50 an order on average in the first run and $14.79 in the repeat, before anything that the simulation leaves out. Most of that comes from the smaller markets: in the first run half a cent on BTC and $43.75 on XLM.

**Fewer losses was the only possible direction.** A rule that falls back to the single exchange cannot lose to it. Only the size of the drop says something.

**Neither fall in savings is firm.** The first run's range only just leaves out zero, and without ETH the change is −0.04¢ and not −0.15¢. The repeat's range includes zero easily.

Both averages are over all compared orders, most of which the rule did not touch. For each split that it gave up, it gave away 8¢ on average in the first run and 22¢ in the repeat.

## How far to trust it

- **Not 33,000 separate tests.** Sixteen orders share each moment, and moments one second apart look alike. The 95% range therefore draws whole 30-second blocks, six for each market. With so few blocks it is still a little narrow: a t range on the same blocks gave −0.30¢ to 0.00¢ and −12¢ to +9¢.
- **Three minutes for each market, on one day.** Twelve markets, both runs on 18 December. It says nothing about other days.
- **Single markets decide both runs.** The first depends on ETH. The repeat's −1.43¢ becomes +0.28¢ without DOT, and −6.23¢ without ADA.
- **Buys and sells went opposite ways in the repeat:** −15.5¢ on buys and +12.4¢ on sells (`awareSavings` minus `currentSavings`, by `side`, in the [CSV](../web/policy-repeat.csv.gz)). A price drift in those three minutes could do that.
- **No comparison with a simpler rule.** Any rule that gives up splits will lose less often. The study does not show that this one is better than, say, giving up the smallest quoted savings.
- **Orders that did not fill completely are left out** of the averages: 337 and 1,075. That can favour calm and deep markets.
- **The plan came first only by its own clock.** The [plan for the repeat](results/policy-repeat-plan.json) fixes the rules, the measures and the hashes of 16 source files, and is stamped 21:50:37 UTC, 40 seconds before the recording. It went into Git together with the results, so Git cannot confirm the order.

## Method

1. **Record.** A [script](../tests/browser/policy-study.cjs) in Chrome kept the order books of Coinbase, Kraken, Bitstamp and Bitfinex, up to 25 price levels a side. A moment counts only if all four are fresh, with an update in the last 10 seconds.
2. **Sixteen orders.** Buy and sell, $10,000 and $50,000, two [fee levels](EXECUTION.md#pricing-assumptions), arriving after 250 ms and after one second.
3. **Decide.** The [risk estimate](../web/router-risk.mjs) prices the same split on the books of the last 25 seconds, over windows as long as the delay. The risk is the 20th percentile of the change in its saving. It needs at least 16 windows and 60% coverage, or the split is kept. The windows overlap, so this is a rule of thumb and not a calibrated probability.
4. **Compare.** Both choices are priced on the last book received by the deadline. Nothing is moved to another exchange after the decision.

The recorder and the rules are JavaScript, because they are the ones the site uses. The checks and the ranges are Python. The study uses order books from the browser, not trades from the Kafka pipeline.

Left out: hidden orders, the queue, minimum sizes, the effect of the order on the market, and the exchanges' own delays.

## Check it

This needs Python 3.12 and Node 22, and nothing to install:

```sh
make verify-routing                  # recomputes both runs from their CSVs
python3 -m scripts.policy_range      # the 95% ranges
```

`make verify-routing` recomputes the counts, the totals and every switch, and compares the CSVs with their recorded hashes. It proves that the numbers follow from the files. It cannot prove that the files are what the exchanges sent. The CSVs hold decisions and outcomes, not the full books.

One file changed after the recordings: the [book adapter](../web/depth.mjs) used to reconnect a quiet Bitfinex feed after 45 seconds. The [version used then](results/policy-repeat-sources/web/depth.mjs) is kept, and the check uses it.

Raw data: [first run](../web/policy-study.csv.gz), [repeat](../web/policy-repeat.csv.gz), [its timings](results/policy-repeat-collection.json). On the site: [both runs](https://flux-markets.vercel.app/policy.html?view=all), [other risk weights](https://flux-markets.vercel.app/policy.html?view=risk), [leaving one market out](https://flux-markets.vercel.app/policy.html?view=risk&run=repeat&leave=1). Trying other weights on these same data and choosing the best would prove nothing about new data.

To record a new sample, build and serve the site (see [Build and test](TERMINAL.md#build-and-test)), then run the script above with the address, `180` seconds and an output directory. It takes about 14 minutes. `scripts.pack_policy_study` and `scripts.verify_policy_study` turn the result into a report.

## Calculation times

Reading the history and planning all 16 orders took 3.9 ms in the middle and 11.1 ms at most, in Chrome, over the repeat's [2,124 moments](results/policy-repeat-collection.json). That is well inside the first deadline of 250 ms. The first run did not record this.

The site keeps a quote when nothing that it depends on has changed. On made-up books this [saved 36.1%](results/router-quote-cache.json) of the time for a mix of changes, and cost 0.3% when both sides moved. On [public books](results/router-quote-live.json), read every 280 ms, 373 of 7,480 quotes could be kept.
