# How much of a quoted saving survives?

[Replay a routing decision](https://flux-markets.vercel.app/study.html#decision) · [Replay the 5 BTC reversal](https://flux-markets.vercel.app/study.html#replay) · [Compare fee tiers](https://flux-markets.vercel.app/study.html?order=buy-5&profile=active&compare=fees) · [Run a new test](https://flux-markets.vercel.app/?view=router&asset=BTC&side=buy&size=5&fees=18,18,18,0)

Flux compares two hypothetical ways to trade the same quantity. One routes across displayed depth. The other uses the single exchange with the best complete quote after fees. Flux commits to **both choices at quote time**. If a book moves, the original allocation and benchmark stay fixed. No orders, account credentials or funds are involved.

## Testing the decision to split

The [12-asset benchmark](https://flux-markets.vercel.app/policy.html) is a separate experiment from the longer BTC study below. The live router now has a latency-aware mode. It holds the current allocation fixed and estimates the adverse change in its advantage over recent book movements. If the estimated downside covers the quoted saving, the simulation can choose the best single venue at decision time.

The two policies always use the same arrival books. If the latency-aware policy switches, its net saving against the single-venue baseline is zero when both fill. The change versus the original route equals the negative of the split’s realized advantage in that simulation. A switch can miss a gain or avoid a loss. See the [protocol and offline checks](ROUTING-BENCHMARK.md).

## When the routers disagree

[Open the one-second replay](https://flux-markets.vercel.app/study.html#decision). At 21:22:39.075 UTC on December 18, 2026, Flux priced a **1.09718714 BTC buy** at the $1M fee tier per venue. The quote-only router allocated 0.90345870 BTC to Bitfinex and 0.19372844 BTC to Bitstamp, saving an estimated $0.16185 versus Bitfinex alone. At one second the estimated downside was $0.21832, so the latency-aware router chose Bitfinex for the whole order.

Select a delay to see both simulations on the same arrival books. Negative savings mean the split cost more than Bitfinex alone. Choosing Bitfinex matches that baseline exactly.

| Delay | Estimated downside at quote | Quote-only savings | Latency-aware savings |
| --- | ---: | ---: | ---: |
| [250 ms](https://flux-markets.vercel.app/study.html#decision?delay=250) | $0.00495 | −$0.96 | −$0.96 |
| [1 s](https://flux-markets.vercel.app/study.html#decision) | $0.21832 | −$0.86 | $0.00 |
| [2 s](https://flux-markets.vercel.app/study.html#decision?delay=2000) | $0.35604 | −$1.55 | $0.00 |

At 250 ms the estimate was too low to trigger a switch. Reprice the same books at [entry fees](https://flux-markets.vercel.app/study.html#decision?fees=60,80,40,0) and both routers choose Bitfinex. With [zero fees](https://flux-markets.vercel.app/study.html#decision?fees=0,0,0,0) both choose Bitstamp.

The [collector](../tests/browser/router-paired-example.cjs) scanned live BTC books for a split quoting at least one cent of savings that the latency-aware router would reject at 250 ms or 1 s. It rechecked those conditions at quote time without filtering on subsequent fills. The seven delays share one decision. This separate example illustrates a disagreement and contributes no observations to either benchmark.

The [v2 recording](../web/router-decision-example.json) includes pre-decision book history so the verifier can recompute both choices and check both CSVs byte for byte. Run these commands offline from the project root.

```sh
node scripts/verify_execution.mjs web/router-decision-example.json
node scripts/verify_execution.mjs web/router-decision-example.json --policy-csv
```

Use `--csv` for the quote-only results in either format. The v1 recording below lacks the history needed for `--policy-csv`. Verification checks internal consistency. It cannot authenticate the feeds or timestamps.

## One recorded reversal

At 16:30:03.530 UTC on December 18, 2026, a separate browser run quoted a 5 BTC buy. The assumed prior 30-day volume was $1 million **on each venue**. The route assigned 1.61972074 BTC to Bitfinex, 2.84177409 to Bitstamp, 0.53716161 to Kraken and 0.00134356 to Coinbase. The single-venue alternative was Bitfinex.

| Simulated arrival delay | 0 ms | 50 ms | 100 ms | 250 ms | 500 ms | 1 s | 2 s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Advantage over Bitfinex alone | $22.80 | $22.80 | $24.28 | $4.52 | $7.85 | −$4.02 | $6.75 |

At one second, the routed cost increased by $122.62 and the single-venue cost increased by $95.80. The split lost $26.82 of relative value, enough to erase the original $22.80 advantage. Positive slippage means a worse price. Later observations can improve again.

In [Set venue delays](https://flux-markets.vercel.app/study.html#replay?delays=250,500,1000,100), try Coinbase 250 ms, Kraken 500 ms, Bitstamp 1,000 ms and Bitfinex 100 ms. This combination produces a **$53.77 disadvantage** on these same books. Each leg uses a real observation from its selected cutoff. Excluding a venue or changing the fee schedule recomputes both strategies from the original quote. These are illustrative settings chosen to show a reversal. They do not measure a venue’s speed or typical performance.

The [seven rows](results/execution-sweep.csv) and [full books](../web/router-example.json) can be checked offline from the project root.

```sh
node scripts/verify_execution.mjs web/router-example.json
node scripts/verify_execution.mjs web/router-example.json --csv | cmp - docs/results/execution-sweep.csv
```

A live latency test also exports CSV and JSON. Open the JSON with **Open local JSON** on the study page or pass its path to the same CLI. The browser validates locally. It checks shape, book freshness, timing, an input checksum and a byte-for-byte recomputation of the CSV. It accepts at most 30 observations and 2 MiB. This checks internal consistency. Anyone can regenerate the checksum, so the file cannot prove where the prices came from.

## Pricing assumptions

Standard crypto spot taker scenarios checked December 18, 2026. One basis point is 0.01%. The [tier table](../web/router-fees.mjs) uses each exchange's own prior trading volume. The simulated order itself cannot move an account up a tier.

| Product | Entry, bps | $1M prior volume, bps | Source and limitations |
| --- | ---: | ---: | --- |
| Coinbase Exchange | 60 | 18 | [Exchange fees](https://help.coinbase.com/en/exchange/trading-and-funding/exchange-fees). Coinbase Advanced has separate pricing. |
| Kraken Pro | 80 | 18 | [Pro spot fees](https://www.kraken.com/pro/fees). Asset holdings, futures activity and discounted pairs can change rates. |
| Bitstamp Pro | 40 | 18 | [Unified fee schedule](https://www.bitstamp.net/fee-schedule/#all-trading-pairs), effective December 1, 2026. Standard order book pairs use different tiers from stablecoins, Basic Trading and Robinhood app orders. |
| Bitfinex spot | 0 | 0 | [Trading fees](https://www.bitfinex.com/fees/). [Access restrictions](https://support.bitfinex.com/hc/en-us/articles/115003461254-U-S-Person-Frequently-Asked-Questions-FAQ) apply, including to US persons. |

Choose **Fees** to exclude venues and set prior volume or a custom rate in basis points per venue. Regional access, account discounts, fee currency, rounding rules and special pairs can differ. The browser cannot discover a visitor's account tier. Links include the fee, venue and delay settings. The `fees` and `delays` lists use Coinbase, Kraken, Bitstamp, Bitfinex order. Omitting fees loads the entry assumptions. Explicit `fees=0,0,0,0` preserves the no-fee case.

The router [ranks each level by its net unit price](TERMINAL.md#what-counts-as-savings). A zero-fee quote optimizes both alternatives separately. Applying fees can change which single exchange wins and how much goes to each venue. The gap between the two estimates is therefore not a fee bill.

## Timing model

```mermaid
flowchart LR
    A[Four public depth feeds] --> B[Validate books in the browser]
    B --> C[Lock quote and settings]
    C --> D[Plan per-venue quantities]
    C --> E[Choose full single-venue quote]
    B --> F[Last book validated by each deadline]
    D --> G[Fill the original split]
    F --> G
    E --> H[Fill the original single order]
    F --> H
    G --> I{Both complete?}
    H --> I
    I -->|Yes| J[Compare net dollars and slippage]
    I -->|No| K[Report missing depth or feed]
```

- **Per venue** runs 1, 10 or 30 successive decisions with independently adjustable delays from 0 to 5,000 ms. Each starts from fresh feeds even when the visible curve is frozen.
- **Delay sweep** commits once and evaluates seven deadlines on the same stream. Each cutoff is independent of the UI render cadence. A packet that finishes validation too late cannot alter an earlier result. The zero-delay point always uses the decision books.
- **Book age** measures the last local confirmation. A feed can update without changing its top 25 levels. A quiet feed may carry its original book to a deadline. A disconnect or a ten-second freshness gap makes the venue unavailable for the rest of the trial. Local clock jumps, backgrounding the tab or an excessively late timer interrupt a run.
- **Fills** consume visible depth with scaled integer arithmetic. Comparisons are independent alternatives. No hypothetical fill changes the next book. A missing leg leaves aggregate route totals unknown. Visible partial fills keep their known amounts. A savings figure requires two complete fills of the same size.
- **Limits** include asynchronous snapshots, market data transit, hidden liquidity, minimums, size increments, queue effects and the market’s response to real orders. Order transmission and matching-engine latencies are unknown. The exercise assumes funded accounts, proportional fees and divisible quantities. No inventory or transfer costs are modeled.

## Results from the 115-minute run

From 16:13:10 to 18:08:09 UTC on December 18, 2026, a local Chrome session recorded **6,659 paired BTC/USD decisions**. Five orders, three fee schedules and two delays produced **199,770 simulated outcomes**. The collector skipped one timing interruption. It waited through 76 readiness polls while feeds recovered. The two decision times were identical in 6,234 pairs and at most 1 ms apart in every pair. All 6,659 starting quote comparisons matched across delays.

For a 5 BTC buy, **5,147 decisions** supported full fills under both strategies, both delays and all three fee profiles. The [Fee tiers table](https://flux-markets.vercel.app/study.html?order=buy-5&profile=active&compare=fees) uses this intersection, so every row below starts from exactly the same books.

| Assumed fee schedule | Mean advantage at quote | At 250 ms | At 1 s | Wins at 1 s | Ties | Losses |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Entry | $4.89 | $5.00 | $5.00 | 55 | 5,092 | 0 |
| $1M per venue | $18.39 | $18.06 | $17.78 | 5,018 | 0 | 129 |
| Zero fees | $6.50 | $4.96 | $3.95 | 4,009 | 89 | 1,049 |

At entry fees the median advantage was zero. A small number of large savings drove the average. At higher volume, smaller fee differences allowed more venues to compete. A higher advantage over the best single venue does not mean lower absolute trading costs than in the zero-fee case.

**What the main chart shows.** Restricting the comparison to the $1M-per-venue profile alone gives 5,921 comparable 5 BTC buys out of 6,659. The mean advantage was $18.48 at the quote, $17.98 at 250 ms and $17.62 at one second. The 5,920 positive quotes retained 95.4% of their total advantage at one second. Among those split orders, 152 wins at 250 ms became losses at one second and 119 losses became wins. At one second the 10th and 90th percentiles of savings were $6.29 and $28.66. There were 166 losses.

**Coverage matters.** In the same profile, 363 orders had a partial comparison at 250 ms and 470 at one second. A required book was unavailable in 3 and 9 comparisons respectively. These counts overlap across delays. Requiring two complete comparisons excluded 738 decisions. The observed retention only describes the remaining sample.

## Reading the BTC/USD study

[Open the recorded study](https://flux-markets.vercel.app/study.html?order=buy-5&profile=active). A local Chrome session subscribed directly to four public WebSockets. Each decision starts with four eligible books. Two observers register in the same browser task and must see identical starting books. Their clocks can differ by a few milliseconds. Both observers evaluate buys of 1, 5, 10 and 15 BTC and a 5 BTC sale under entry fees, the $1M tier and zero fees. Each pair produces 30 rows across two delays. These rows reuse market states. Nearby decisions are correlated.

- **Savings** measures dollars saved on buys or additional proceeds on sales versus the original single venue. **Change vs quote** equals single-venue slippage minus split slippage. A negative arrival advantage is a loss even if the initial quote favored routing.
- **Retention** divides total arrival savings by total quoted savings across matched decisions with positive quoted savings. It includes losses. It can be negative or exceed 100%. A zero denominator has no percentage.
- **Order sizes** uses the complete pairs for each order and fee profile. Both strategies must fill at both delays. Partial fills, missing books and orders without a full single-venue quote appear in coverage. Excluding them can favor quiet or liquid markets.
- **Fee tiers** restricts the selected order to decisions with complete results at both delays under all three fee assumptions. The smaller sample keeps market conditions fixed across the rows.
- **Split risk** conditions on decisions that used multiple exchanges. It shows the arrival distribution, reversals and how often all four feeds updated at both horizons. The chart uses one-minute bins anchored to the first observation. A gap means no comparable samples.

## Reproduce the analysis

To reproduce the published numbers offline, start at the repository root with the project Python environment. The [summary](results/router-study-summary.json) omits the collector's local host address. The [compressed observations](../web/router-study.csv.gz) are the same file served by the study page.

```sh
run_dir=$(mktemp -d)
gzip -dc web/router-study.csv.gz > "$run_dir/observations.csv"
cp docs/results/router-study-summary.json "$run_dir/summary.json"
python -m scripts.analyze_router_study "$run_dir" --output "$run_dir/report.json"
python -m scripts.router_risk "$run_dir" --output "$run_dir/risk.json"
python -m scripts.pack_router_study "$run_dir" --output "$run_dir/site"
cmp web/study-data.mjs "$run_dir/site/study-data.mjs"
```

The uncompressed CSV has SHA-256 digest `0dec938421afa22709d4a8d8fecba427c3a48336dffb1ee48171251955a86db2`.

### Collect a new sample

The [collector](../tests/browser/router-study.cjs) requires Chrome and Playwright Core. Follow [local setup](TERMINAL.md) and use a new output directory. This example observes public depth for two minutes. The study page can also run from the published site.

```sh
node tests/browser/router-study.cjs http://127.0.0.1:4173/ 120 ./my-study
uv run python -m scripts.analyze_router_study ./my-study --output ./study-report.json
uv run python -m scripts.router_risk ./my-study --output ./study-risk.json
uv run python -m scripts.pack_router_study ./my-study --output ./study-assets
```

The collector independently checks the cost of each observed allocation against displayed levels. It saves a CSV, an aggregate summary and selected examples. The analyzer checks timestamps, sample identity, fee profiles, quotes, slippage accounting, outcome counts and collector aggregates. The study page links to the compressed observations and lists the SHA-256 digest of the decompressed CSV. Aggregate rows support recalculation of the statistics. Only a saved full-book example supports independent repricing of individual fills.
