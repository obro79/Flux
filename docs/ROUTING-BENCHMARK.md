# Routing policy benchmark

The benchmark asks when a router should give up a quoted split and use a single venue. Both policies see the same four USD order books. Flux commits to both choices before observing later depth. It submits no orders.

## Recorded results

[Compare the recordings](https://flux-markets.vercel.app/policy.html?view=all&run=repeat). Keep the runs separate. They took place on the same day, and 16 scenarios share each starting snapshot. A loss means a complete route did worse on the arrival books than the single exchange selected at quote time. The fallback earns zero against itself. Fewer such losses are expected when the router gives up a split. The cost is the gain it can miss.

### First run at 18:20 UTC

[Open the heatmap](https://flux-markets.vercel.app/policy.html?view=matrix) · [Download the compressed CSV](../web/policy-study.csv.gz) · [Inspect collection metadata](results/policy-collection.json)

On 2026-12-18 Flux recorded 2,120 decision times from 18:20:56 to 18:34:15 UTC. Each market ran for three minutes after warmup. The 33,920 rows cover 16 simulated orders per decision. 337 rows lacked a comparable full fill and were excluded from dollar averages.

In **33,583 complete comparisons**, the latency-aware router underperformed the best single exchange 504 times, down from 677 with the original router. Of 622 switches, 173 avoided a loss, 443 missed a gain and six tied. Mean savings fell by $0.00150 per paired order. In the worst 5% of each strategy’s outcomes (1,680 pairs per strategy), average savings went from -0.4603 to -0.4118 USD. This describes one short capture with overlapping scenarios. It does not establish a repeatable advantage.

All money columns below show USD per matched order, weighted equally across scenarios. Switch counts include every decision to abandon a split. Avoided and missed counts require a strict improvement or deterioration on matched orders.

| Market | Matched | Quote only | Latency aware | Change | Switches | Avoided | Missed |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| BTC | 2,832 | 0.00483 | 0.01046 | +0.00563 | 152 | 65 | 87 |
| ETH | 2,832 | 0.12976 | 0.11654 | -0.01322 | 74 | 17 | 57 |
| SOL | 2,832 | 0.40645 | 0.40461 | -0.00184 | 26 | 9 | 17 |
| XRP | 2,801 | 1.59241 | 1.59230 | -0.00010 | 12 | 4 | 8 |
| DOGE | 2,809 | 9.60337 | 9.60204 | -0.00133 | 206 | 45 | 156 |
| ADA | 2,790 | 10.47603 | 10.47655 | +0.00052 | 20 | 5 | 15 |
| LINK | 2,811 | 6.83748 | 6.83451 | -0.00296 | 83 | 23 | 60 |
| AVAX | 2,781 | 13.54274 | 13.54224 | -0.00051 | 10 | 1 | 8 |
| LTC | 2,821 | 5.29363 | 5.29332 | -0.00031 | 11 | 1 | 10 |
| SUI | 2,765 | 14.16798 | 14.16469 | -0.00328 | 13 | 1 | 12 |
| XLM | 2,694 | 43.75313 | 43.75256 | -0.00057 | 3 | 0 | 3 |
| DOT | 2,815 | 21.91236 | 21.91236 | -0.00000235 | 12 | 2 | 10 |
| All | 33,583 | 10.50356 | 10.50206 | -0.00150 | 622 | 173 | 443 |

Of 16,573 splits with comparable quotes and sufficient history, the rule declined 622 (3.8%). Another 627 cases lacked enough historical coverage. The experiment used observed public depth and hypothetical arrival delays. No orders were submitted.

### Repeat at 21:51 UTC

[Inspect the repeat](https://flux-markets.vercel.app/policy.html?run=repeat) · [Download its CSV](../web/policy-repeat.csv.gz) · [Check the plan](results/policy-repeat-plan.json) · [Inspect timings and coverage](results/policy-repeat-collection.json)

Before collecting more data, we fixed the market order, both policies, the 1× weight, the measured outcomes and the hashes of 16 source files. The first complete pass ran from 21:51:17 to 22:04:36 UTC on December 18. The collector kept 2,124 decision times with no skips or interruptions. Of 33,984 simulations, 32,909 had complete outcomes for the comparison. The other 1,075 include 1,062 partial outcomes and 13 without a baseline.

The router switched 2,152 times. Two switches lacked a complete comparison. Of the remaining 2,150, **763 avoided a loss**, **1,384 missed a gain** and **three tied**. Losses fell from **1,744 to 981**. Mean savings fell **1.434¢ per pair**. The average of each strategy’s worst 1,646 outcomes improved from −$15.0968 to −$11.9554. Each strategy filled 33,160 orders overall.

| Market | Matched | Quote only | Latency aware | Change | Switches | Avoided | Missed |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| BTC | 2,847 | 0.03005 | 0.02413 | -0.00592 | 156 | 42 | 114 |
| ETH | 2,848 | 0.17898 | 0.17046 | -0.00851 | 52 | 10 | 42 |
| SOL | 2,848 | 0.71812 | 0.71630 | -0.00182 | 90 | 29 | 61 |
| XRP | 2,572 | 12.95446 | 12.73809 | -0.21637 | 305 | 91 | 211 |
| DOGE | 2,829 | 8.87562 | 8.65912 | -0.21651 | 695 | 342 | 352 |
| ADA | 2,732 | 17.53976 | 18.05482 | +0.51506 | 371 | 99 | 272 |
| LINK | 2,766 | 11.92745 | 11.90307 | -0.02438 | 100 | 19 | 81 |
| AVAX | 2,707 | 20.28674 | 20.25306 | -0.03368 | 55 | 4 | 51 |
| LTC | 2,825 | 9.70707 | 9.70372 | -0.00336 | 84 | 38 | 46 |
| SUI | 2,652 | 23.49668 | 23.52693 | +0.03025 | 122 | 47 | 74 |
| XLM | 2,467 | 51.89673 | 51.88833 | -0.00841 | 28 | 9 | 19 |
| DOT | 2,816 | 25.57760 | 25.38046 | -0.19714 | 94 | 33 | 61 |
| All | 32,909 | 14.78884 | 14.77450 | -0.01434 | 2,152 | 763 | 1,384 |

**How much does delay matter?** Of the repeat’s cases, 16,154 filled on both policies and the baseline at both horizons. On that fixed subset, mean savings rose by $0.00180 per order at 250 ms and fell by $0.02858 at one second. The [Overview](https://flux-markets.vercel.app/policy.html?run=repeat&view=all) separates this calculation from the larger per-delay samples.

**How fast was the calculation?** Across the repeat’s 2,124 retained batches, reading the history and planning 16 orders in Chrome took 3.9 ms at the median, 8.2 ms at p95, 9.2 ms at p99 and 11.1 ms at the maximum. No retained batch consumed the first 250 ms deadline. These are wall times for the computation. Network delays and later browser stalls can still affect the books observed at arrival.

**Could it be chance?** Orders close together in time are related: 16 share each snapshot, and a switch is often followed by another one a second later. So `python3 -m scripts.policy_range` draws whole 30-second blocks within each market.

| | First run | Repeat |
| --- | ---: | ---: |
| Change in mean savings per order | −0.15¢ | −1.43¢ |
| 95% range | −0.29¢ to −0.02¢ | −9.8¢ to +7.7¢ |
| Losses avoided per 1,000 orders | 5.2 | 23.2 |
| 95% range | 4.3 to 6.1 | 20.2 to 26.3 |

The first run's fall in savings is only just outside what chance could do. The repeat cannot tell its change from zero, and most of its spread comes from ADA alone. Losses could not have risen, because the fallback cannot lose to itself, so only the size of that drop says something. With six blocks for each market the ranges are still a little narrow: a t range on the same blocks gave −0.30¢ to 0.00¢ and −12¢ to +9¢. They cover these 12 markets in these three minutes each, not other markets or another day.

## Verify the published study

The [single-order replay](https://flux-markets.vercel.app/study.html#decision) is a separate example. Run `node scripts/decision_figure.mjs` to verify its [recorded books](../web/router-decision-example.json) and regenerate both charts of the [tour](TOUR.md#would-splitting-an-order-help). The estimate uses history available at the decision. Only the two savings columns use the later books.

Run `make verify-routing` from this source snapshot with Python 3.12+ and Node 22+. It works offline without a package install. The output distinguishes incomplete comparisons, orders worse than the single venue, missed gains and the change in mean savings for each run. It also checks both recorded orders, the tour's figures, quote reuse, fill arithmetic and the [browser endurance logs](TERMINAL.md#router-endurance).

To run the study checks individually, or to inspect the complete timing breakdown, use the following commands.

```sh
python3 -m scripts.verify_policy_study web --repeat
python3 -m scripts.policy_timing docs/results/policy-repeat-collection.json --plan docs/results/policy-repeat-plan.json --recorded-sources
node --test tests/browser/policy-recordings.test.js
```

The [verifier](../scripts/verify_policy_study.py) checks each decompressed CSV against the SHA-256 in its summary, validates that the windows do not overlap and recomputes counts, dollar totals and switch records for 192 combinations per run. The [timing audit](../scripts/policy_timing.py) checks batch counts, nearest-rank percentiles and whether the plan predates the capture.

**Which code produced these results?** The original study could reconnect a quiet Bitfinex book after 45 seconds despite valid heartbeats. That could interrupt its routing history. The [live adapter](../web/depth.mjs) now keeps the connection open while the quote still expires after 10 seconds. The published observations and hashes are unchanged.

`make verify-routing` uses `--recorded-sources` to verify the [original depth adapter](results/policy-repeat-sources/web/depth.mjs) and the 15 unchanged files against the locked plan. The audit names every archived file it reads. Omit `--recorded-sources` to compare the current checkout directly. That strict check reports the expected mismatch for `web/depth.mjs`. Omit both flags to inspect timings alone.

Both archives preserve decisions and outcomes. They omit the full order books and rolling history. To reproduce one quote and the downside estimate from the books themselves, use the [separate BTC example](EXECUTION.md#when-the-routers-disagree). Its selection rule looked for a disagreement between the policies, and it contributes no rows to either benchmark.

## Collect a new sample

Use Node 22 or newer and Google Chrome. In one shell, build and serve the local modules.

```sh
site=$(mktemp -d)
.venv/bin/python -m scripts.build_site --output "$site"
node scripts/serve_site.mjs "$site" 4184
```

In a second shell at the repository root, run the [collector](../tests/browser/policy-study.cjs) with public WebSocket access. The commands keep the new artifacts separate from the published study.

```sh
run=$(mktemp -d)
echo "$run"
npm install --prefix "$run/ui" --ignore-scripts --no-save playwright-core@1.56.1
NODE_PATH="$run/ui/node_modules" node tests/browser/policy-study.cjs http://127.0.0.1:4184/ 180 "$run/raw"
.venv/bin/python -m scripts.pack_policy_study "$run/raw" --output "$run/report"
.venv/bin/python -m scripts.verify_policy_study "$run/report"
```

The collector runs up to three assets concurrently with staggered starts. Each has a 25-second warmup and a 180-second measurement window. Allow about 14 minutes for all [12 assets](../web/catalog.mjs). Appending `BTC,ETH` to the collector command limits a diagnostic run to two assets. The [packer](../scripts/pack_policy_study.py) requires all 12.

The collector checkpoints `observations.ndjson` and `summary.json` roughly every 15 seconds. Check `final`, per-asset decision counts, skips and interruptions before interpreting results. A finished asset can have zero eligible decisions. The packer validates scenario coverage, timestamps, quotes and accounting, then writes `policy-data.mjs` and `policy-study.csv.gz`. Each new live run observes a different market window.

## One decision, 16 scenarios

1. **Capture depth.** Require fresh books from Coinbase, Kraken, Bitstamp and Bitfinex at decision time. Flux uses up to 25 levels per side and expires a feed after 10 seconds without a validated sample. Missing starting books count as skips. A timing interruption discards the observation window.
2. **Size the orders.** The [experiment](../web/policy-experiment.mjs) takes the median of the four bid–ask midpoints. It divides $10,000 and $50,000 by that price and rounds each quantity to eight decimal places. The same base quantities apply to buys and sells, both fee profiles and both delays.
3. **Price the alternatives.** The [router](TERMINAL.md#what-counts-as-savings) ranks displayed units after proportional taker fees. The baseline is the best single venue able to fill the whole quantity at decision time. [Entry and active fees](EXECUTION.md#pricing-assumptions) assume $0 and $1 million in prior volume on each venue respectively.
4. **Choose before arrival.** For each delay, the [policy](../web/router-policy.mjs) compares the quoted split advantage with a dollar risk estimate. It switches to the original baseline when the advantage is at most the estimated risk. It keeps partial plans, single-venue routes, splits without a complete baseline and splits with insufficient history.
5. **Grade both choices.** At 250 and 1,000 ms, [use the last book validated by each cutoff](../web/router-timing.mjs). Reprice the fixed allocations and the original single venue independently. No leg moves to another venue after a price change. A missing or partial arrival stays in the data.

### Risk estimate

[Book history](../web/router-motion.mjs) samples about every 125 ms over the preceding 25 seconds. The [estimator](../web/router-risk.mjs) reprices the current allocation and baseline over earlier windows of the requested length. It uses the nearest historical endpoint within 125 ms and excludes windows lacking required depth. At least 16 usable windows and 60% coverage are required. Risk is the greater of zero and the negative 20th percentile of changes in the split's dollar advantage. The overlapping windows make this a heuristic with no calibrated loss probability.

For positive delays below 125 ms, the interactive tool approximates historical moves by scaling a longer sample by the square root of the requested delay divided by the observed interval. Both benchmark delays exceed that threshold.

### Reading the comparison

A matched row requires both the original route and the baseline to fill completely at arrival. Savings equal single cost minus routed cost for buys, or routed proceeds minus single proceeds for sells. A switch earns zero relative to that same baseline. On unmatched rows both savings fields remain blank. Compare fill counts over **all** rows alongside savings over **matched** rows. The matched subset can change across delays and fee profiles.

The delays model browser observation cutoffs. A busy browser UI thread can delay validation and miss updates around a deadline. Actual exchange latency, queue priority, order-size rules, balances, market impact from the simulated orders and subsequent hedging costs are outside the model. Nearby decisions share history, and all 16 scenarios share a starting snapshot. Dollar totals describe repeated hypothetical alternatives and cannot be treated as realized trading profit.

## Change the risk weight

Open the [risk test](https://flux-markets.vercel.app/policy.html?view=risk). Move the slider with the arrow keys or select a point on either plot. The two traces show how many losses a switch would avoid and how many profitable splits it would give up. The cost trace shows the corresponding change in mean savings. Select an asset, delay or half of the recording. The link preserves these settings. **CSV** in the report header downloads the full recording. The download beside the chart exports the 41 points for the current slice.

At **0×**, always keep the original quote. For positive weights, a split with a valid risk estimate switches when its quoted advantage is no greater than the weight times the estimated downside. **1×** reconstructs the fixed rule. [The calculation](../web/policy-sensitivity.mjs) compares decimal values at 0.05× steps through 2×, including exact ties. Only complete pairs contribute to this chart. **Per pair** shows the dollars saved by avoiding losses, or sacrificed by missing gains, divided by all complete pairs and displayed in cents. In the repeat, +15.714¢ and −17.148¢ account for the net −1.434¢. **Largest changes** links each extreme to its recorded order at 1×, even when the chart is set to another weight. Flux splits each scenario chronologically at the midpoint before removing incomplete rows.

The risk estimate is available at decision time. Changing its weight after looking at arrivals is a retrospective exercise. A setting that scores well on these data needs testing on new books before drawing any conclusion about future behavior.

### Does one market dominate?

[Leave one market out](https://flux-markets.vercel.app/policy.html?view=risk&run=repeat&leave=1). The table recalculates the change in mean savings on the remaining complete pairs. Each horizontal bar starts at zero. The small vertical tick marks the result before removal. All orders that share the excluded market disappear together.

At 1×, the [first recording](https://flux-markets.vercel.app/policy.html?view=risk&leave=1) stayed negative after every single-market omission. The repeat’s −1.434¢ became **+0.467¢ without DOGE**, **+0.279¢ without XRP** or **+0.277¢ without DOT**. Omitting ADA dropped it to **−6.227¢**. These checks expose how much a short sample depends on the assets present.

Choose a market to repeat the calculation within that asset. For example, [DOGE](https://flux-markets.vercel.app/policy.html?view=risk&run=repeat&leave=1&asset=DOGE) has six consecutive 30-second blocks anchored to its own start time. Each row removes every decision in one block, including all of its selected order variations. The remaining rows still describe DOGE alone. The half-period filter can cut a block short. These rows are descriptive. For a range from the same kind of blocks, see [Could it be chance?](#repeat-at-2151-utc)

## Risk and timing checks

The **Worst 5%** columns sort each strategy’s matched savings independently. They average the lowest `ceil(matched / 20)` signed values. Those two tails can contain different orders. The report also counts every head-to-head loss against the original single venue. Looking at both metrics alongside mean savings helps distinguish downside control from better average execution.

The [runtime check](../scripts/benchmark_policy.mjs) uses deterministic synthetic BTC/USD books with 25 levels per side on each of four venues, 201 history samples and 25 warmup runs. Run `node scripts/benchmark_policy.mjs --runs 500` to repeat it. The [recorded Node 24 run on an Apple M4](results/router-policy-runtime.json) measured p95 of 0.130 ms for a quote, 0.346 ms for a quote and decision, and 2.781 ms for all 16 scenarios. These are local computation times. They exclude exchange, network, browser rendering and arrival waits.

The first recording ran from a frozen build. The scoring rule, history and fee assumptions stayed fixed. Subsequent changes reject duplicate sample deadlines and abort trials when decision computation consumes the earliest positive delay. The first run did not log individual decision runtimes, so it cannot independently rule out browser stalls at the earlier cutoff. The synthetic timing benchmark above is a separate workload.

## Quote calculation and reuse

[System tests](https://flux-markets.vercel.app/lab.html#results) shows where reusing the previous quote or price curve saves work. The [measurement script](../scripts/benchmark_router_quotes.mjs) first checks that both paths give identical results for all 600 synthetic frames, including fee changes and venue exclusions. Each workload uses 12 assets, four venues, 25 levels per side and ten frames per asset. Each asset starts cold.

| Workload | Fresh, µs per quote | With reuse, µs per quote | Time saved |
| --- | ---: | ---: | ---: |
| Mixed changes | 290.63 | 185.83 | 36.1% |
| Same depth, new receipt | 346.19 | 36.94 | 89.3% |
| Bids only on a buy | 312.80 | 34.70 | 88.9% |
| New size | 318.18 | 192.46 | 39.5% |
| New prices on both sides | 322.23 | 323.25 | −0.3% |

Run `node scripts/benchmark_router_quotes.mjs --runs 15`. The [raw measurements](results/router-quote-cache.json) record each path’s average microseconds per quote for each run. The table uses the median of those 15 averages on an Apple M4 with Node 24.18.0. After a warmup on each path, the measurement order alternates. Timing covers the pricing loop only. Feed validation, network I/O, policy decisions, drawing and the simulated wait are excluded. The [reuse check](../web/router-quote.mjs) compares the side the order would consume. If only the other side changes, both books still need to be valid and uncrossed. The latest receipt and complete book go into every result. Repricing a changed ask on a buy or bid on a sell costs slightly more in this run with the check enabled.

## Quote reuse on public books

[Check all 12 markets](https://flux-markets.vercel.app/lab.html#reuse). The public sample asks how often an order can keep the quote and savings curve from the previous snapshot. It compares the cached result with a fresh call to the same pricing functions. The synthetic benchmark above is a separate test of CPU time.

| Start on 18 Dec 2026 (UTC) | Interval | Full snapshots | Skipped | Quotes checked | Reused | Of those, only the opposite side changed |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| [22:25](results/router-quote-live.json) | 280 ms | 3,740 | 112 | 7,480 | 373 (5.0%) | 213 |
| [22:16](results/router-quote-fast.json) | 125 ms | 8,347 | 281 | 16,694 | 2,840 (17.0%) | 1,080 |

**At 280 ms**, 80 snapshots had unchanged bids and asks. Both directions reused the previous result on those snapshots, accounting for 160 reuses. Recognizing an unchanged ask ladder for a buy or an unchanged bid ladder for a sell added 213 more. The improvement varied from zero additional reuses on BTC and ETH to 52 on DOT. Every quote and curve matched a fresh calculation in both runs.

The [collector](../tests/browser/router-quote-study.cjs) watches four venues for 90 seconds per asset, two assets at a time. The first valid snapshot fixes the base size near $10,000 using the median of four midpoint prices. Fees use $1M of assumed prior volume per venue. Each full snapshot prices one buy and one sell. A missing or invalid book skips that snapshot and clears both prior results. The first full snapshot after a gap always counts as a miss.

The 280 ms interval matches the visible router's scheduled refresh. Actual interactions, tab visibility, one-sided viewing and partial venue availability can all change the reuse rate. Quiet snapshots count even if no new packet arrived. The 125 ms diagnostic sampled a different market window. The two rows cannot isolate the effect of refresh frequency. These aggregate counters measure opportunities to avoid a calculation. They do not establish trading performance, end-to-end speed or a production user metric.

With Chrome, Playwright Core and the [local preview](TERMINAL.md#build-and-test) running, choose new filenames and run

```sh
node tests/browser/router-quote-study.cjs http://127.0.0.1:4173/ 90 sample-280.json
FLUX_SAMPLE_MS=125 node tests/browser/router-quote-study.cjs http://127.0.0.1:4173/ 90 sample-125.json
uv run pytest -q tests/test_router_quote_evidence.py
```

The collector stops at the first pricing mismatch. The offline test checks the committed counts and accounting identities. Repeating the network sample will produce different counts.
