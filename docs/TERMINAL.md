# Public market terminal

[Open Markets](https://flux-markets.vercel.app/) to inspect BTC, ETH, SOL, XRP, DOGE, ADA, LINK, AVAX, LTC, SUI, XLM and DOT against USD. Coinbase, Kraken, Bitstamp and Bitfinex each have 12 configured pairs, for 48 markets.

Press **/** to search by name or ticker. Page through the watchlist or select **Feed health** to inspect trade counts for all 48 markets. Select a count to switch markets. A dash means the tab has received no trades for that pair. A rejected subscription shows **N/A** and marks the affected exchange as partial. Pick a venue in **Exchanges** to change the chart. The tape combines venues by default. Its filter controls which trades go to Replay and CSV.

Markets requires no exchange account and has no order entry. It operates independently of the [Kafka pipeline](ARCHITECTURE.md).

## Compare all four exchanges

[Open the smart order router](https://flux-markets.vercel.app/?view=router&asset=BTC&side=buy&size=5) to price one simulated buy or sale in base units across Coinbase, Kraken, Bitstamp and Bitfinex. Choose an asset with **/**. The quote strip and ladder follow the selected exchange. The Router tab compares all four.

- **Latency aware** compares the quoted saving with the downside observed over the last 25 seconds for this size, venue mix and delay. It can decline a split when a single exchange has sufficient depth. Open the decision to see how much history was usable. **Quote only** keeps the best fee-adjusted quote. Use `policy=aware` or `policy=price` in a shared Router URL.
- **Freeze** holds the current books. **Max** selects the largest size any single venue can cover, up to the input limit, freezing the books if needed. The curve shows the quote-only advantage by size. Click or drag on it, or use the arrow keys. A jump can occur when one venue runs out of depth and a different venue becomes the benchmark. Switching strategies on a frozen quote reuses the same history.
- **Inspect route** (**Inspect** on small screens) lists the selected strategy’s fills in price order after fees, quantities and book ages. **CSV** saves one route total, single-venue estimates with allocations and one row per routed price level. Sum `level_net_usd` over the fill rows to reproduce the routed total. This file is separate from Replay trade captures.
- **Resume** returns to live data. Switching assets or leaving Router releases the snapshot. Changing the selected exchange keeps the same four books.

### Set fees and venues

Open [**Fees & venues**](https://flux-markets.vercel.app/?view=router#fees) from **Fees**. Keep at least two exchanges checked. The **Entry**, **$100K**, **$1M** and **Zero fees** presets apply across venues.

1. Select an exchange’s **30-day volume** button to open its volume tier menu, for example **Kraken Pro volume tier**. Each row pairs the exchange’s volume threshold with its **Taker fee**. Use your prior volume on that exchange alone.
2. On a phone, scroll the tiers and tap a row. **Custom rate** stays below the list and selects the fee field for editing. Enter 0–1,000 basis points with up to two decimals. Both `9.35` and `9,35` work. Leave out thousands separators.
3. With a keyboard, press ↑ or ↓ on the volume button. Move by row or use Page Up and Page Down. Home goes to the first tier and End goes to **Custom rate**. Type `500m` to jump to Kraken’s $500M tier. Enter selects the visible option. Escape cancels.
   The editor keeps your last custom rate for each venue while you try other tiers. Select **Custom rate** to restore it. Closing the editor discards unapplied changes.
4. Select **Apply fees**. Shared Router links include the applied rates, venues, asset, side and size. They open fresh books. Append `#fees` to open the editor directly.

### Test and reprice an order

Open **Test latency** or select the delay beside **Latency aware**. Choose **Per venue** and **Run test** for separate delays, or **Delay sweep** and **Run sweep** for seven cutoffs from 0 ms to 2 seconds. Keep the tab visible. The test uses fresh books even if the Router is frozen. Both strategies are scored against the single venue chosen at quote time. See the [timing model](EXECUTION.md#timing-model) for incomplete fills and interruptions.

Select **Reprice run** to try different rates on the same books. Choose **Custom**, edit the rates, then select **Reprice**. **Run fees** restores the original rates. On a sweep, **Set venue delays** lets you combine recorded cutoffs or exclude an exchange. **Back** or Escape returns one step without changing the live Router.

**Compare CSV** includes both strategies and their decision inputs. **CSV** covers Quote only. **JSON** preserves the quote, arrival books and history needed to replay both strategies. If the file exceeds 2 MiB, **Quote-only JSON** omits the history. To reopen a file, choose **BTC execution → Open local JSON**. Flux checks the calculations on your device. Share the JSON itself for a local run.

### Explore recorded benchmarks

**Benchmarks** opens [Routing](https://flux-markets.vercel.app/policy.html). On a phone, tap the current report name to switch reports. The Router’s **Benchmark** link starts at $10,000 for your market and side and flags any substitutions for fees, delay or venues.

- **Recordings.** Choose either UTC start time to switch between the [first run](https://flux-markets.vercel.app/policy.html) and the [repeat](https://flux-markets.vercel.app/policy.html?run=repeat). Filters and sorting carry over. Order and switch numbers restart at one because the books differ. **Overview** compares both runs side by side.
- **Markets and Heatmap.** Sort by a column heading or pick a heatmap cell. Select **Orders** to inspect every decision or **Switches** to see when the latency-aware router chose one venue. Use **Copy link to this decision** to share an [exact order](https://flux-markets.vercel.app/policy.html?asset=BTC&side=buy&usd=10000&profile=active&delay=250&order=43&detail=1). **Live router** carries its base quantity into fresh books, so the dollar value can change.
- **[Risk test](https://flux-markets.vercel.app/policy.html?view=risk).** Pick a market, delay and recording period. Move **Risk weight** from 0× (keep every quote) through 1× (the recorded rule) to 2× (double the estimated downside). Check the change in mean savings, losses avoided and gains missed. **Export curve** saves all weights for the selection. The test reuses the same complete pairs at each weight and leaves the live Router unchanged. See the [routing protocol and measurement details](ROUTING-BENCHMARK.md).

### Replay a recorded BTC order

In [BTC execution](https://flux-markets.vercel.app/study.html), choose [**Replay example**](https://flux-markets.vercel.app/study.html#decision). This separate recording shows one decision at seven delays. Tap a delay or use the arrow keys. The bar shows **Quote only** and the dot shows **Latency aware**, both relative to the same single venue. At [250 ms](https://flux-markets.vercel.app/study.html#decision?delay=250) both lost $0.96. At [1 s](https://flux-markets.vercel.app/study.html#decision) choosing Bitfinex alone avoided a $0.86 loss.

Try [entry fees](https://flux-markets.vercel.app/study.html#decision?fees=60,80,40,0) to reprice the same books. The [5 BTC example](https://flux-markets.vercel.app/study.html#replay) has quote-only results and supports [different delays by venue](https://flux-markets.vercel.app/study.html#replay?delays=250,500,1000,100). In either recording, choose **Copy link with these fees and delays** to preserve the selected scenario. The `fees` and `delays` lists follow Coinbase, Kraken, Bitstamp and Bitfinex order. [Verify the recordings offline](EXECUTION.md#when-the-routers-disagree).

### Compare local quote times

On [System tests](https://flux-markets.vercel.app/lab.html#results), select **Mixed**, **Same depth**, **Bids only**, **New size** or **New prices**. Use ↑ and ↓ to change workloads, or Home and End to jump to the first and last. **Fresh** recalculates the quote and savings curve every time. **Reuse** checks which results are still valid. Changing only the size preserves the curve. A buy can reuse both results when only the bids move and the book remains valid. Changing the asks requires both calculations.

The detail shows microseconds per quote and counts of reused quotes and curves. Open **How the timing was measured** for the local command and sample size. These recorded synthetic tests exclude network delays, risk calculations and rendering. **System tests (JSON)** downloads the measurements.

### What counts as savings

The router ranks prices by cost per unit for buys or proceeds per unit for sells. For a buy, multiply each ask by `1 + fee_bps / 10000`. For a sale, multiply each bid by `1 − fee_bps / 10000`. Take the best remaining level until the requested size fills or the visible liquidity runs out. The calculation uses scaled integer prices, fees and sizes. Equal effective prices use the catalog order shown in the table. With proportional fees and divisible quantities, moving any fill from a worse level to an available better level can only improve the result.

The route summary shows the average unit price after fees. **Alone** shows how much each venue could fill independently. **Impact** measures its average price movement from its best quote, before fees. **Allocated** shows the base quantity assigned to each venue. A partial single-venue estimate uses only its visible fill. It cannot win the benchmark.

For a buy, savings equal the lowest complete single-venue cost minus the routed cost. For a sale, subtract the highest complete single-venue proceeds from the routed proceeds. The basis-point figure divides that difference by the single-venue total and multiplies by 10,000. A tie shows $0.00. A dash means the comparison lacks a second eligible venue or a full single-venue fill. Combined liquidity can still complete the order.

**Worked example.** In the [offline browser test](../tests/browser/terminal-router.cjs), Coinbase offers 1 BTC at $10,000, with the next level at $10,030. Kraken offers 4 BTC at $10,003. For a 3 BTC purchase, Kraken alone costs $30,009. Taking 1 BTC from Coinbase and 2 from Kraken costs $30,006. A 10 bps fee on Coinbase raises its effective first ask to $10,010, so the router takes all 3 BTC from Kraken and the $3 advantage disappears.

### Reproduce a live snapshot

A signed-out browser froze [four BTC/USD books](results/router-books.json) on the public site at 2026-12-18 15:58:03.202 UTC. These simulations use the same 25 asks and 25 bids per exchange, with fees set to zero.

| Simulated order and CSV | Best complete single | Routed total | Venues used | Difference |
|---|---:|---:|---:|---:|
| [Buy 1 BTC](results/router-small.csv) | Bitstamp · $45,197.27 | $45,197.27 | 1 | $0.00 |
| [Buy 21.15623353 BTC](results/router-buy.csv) | Kraken · $956,963.53 | $956,505.32 | 3 | $458.21 less paid |
| [Sell 20.09842185 BTC](results/router-sell.csv) | Bitstamp · $908,051.78 | $908,289.56 | 4 | $237.78 more received |

The [savings curve](router.png) jumps just above 14.57816642 BTC. That is where Bitstamp runs out of visible asks. Kraken becomes the only single venue with enough depth. The router can still use all of Bitstamp’s cheaper liquidity, plus 6.33769111 BTC from Kraken and 0.240376 BTC from Coinbase. The resulting advantage depends on the 25-level cutoff and the fee assumptions.

To preserve every visible level, the browser simulated a 100,000 BTC order in each direction on the frozen books. Both requests exceeded the available depth. The fixture uses the price, available size and timestamps from those exports. Run `node --test tests/browser/router-csv.test.js` to recompute the three smaller orders and check every exported row offline.

### Limits of the simulation

The browser samples independent public books at different times. Each contributes at most 25 ungrouped price levels per side. A disconnect drops that venue from live calculations. A sampled valid depth update at least ten seconds old is stale. An unchanged top can stay eligible when a newer valid depth message confirms it. Freezing preserves the individual sample ages at capture.

This model assumes divisible sizes and funds at each venue. The static quote assumes immediate arrival. The latency test uses adjustable delays on the public feed. Neither measures private order latency. Both omit minimums, size increments, inventory constraints, queue changes, transfer costs and liquidity beyond the visible levels. Results are estimates. Flux never sends orders.

[Routing tests](../tests/browser/router.test.js) compare 200 seeded cases with an exhaustive search over possible allocations. [Curve tests](../tests/browser/router-curve.test.js) check the plotted savings against individual simulations. The [live check](../tests/browser/router-live.cjs) independently totals the CSV levels and compares the inspector export with the frozen terminal.

## Simulate a fill

[Open 1 BTC on Coinbase](https://flux-markets.vercel.app/?venue=coinbase&asset=BTC&view=impact&size=1). **Market impact** uses the same ungrouped book as the depth chart. A simulated sale walks the bids from highest to lowest. A simulated purchase walks the asks from lowest to highest. Green and red follow the book side. These are two independent estimates for the same base quantity.

1. Select **Freeze** to hold a book while the ladder keeps updating. The time is when the browser received the last visible change. Select a preset, enter a size or select a point on the chart. The horizontal axis measures base units. With the chart focused, use the arrow keys to adjust the size.
2. Read the average fill price (VWAP) and its distance from the best quote in basis points. Each curve stops where its side runs out. A partial fill uses only the quantity available on that side.
3. Open **Inspect fills** to see a fixed snapshot. Switch sides to check the prices, quantities, dollar values and any unfilled amount. On a small screen, export **CSV** for all columns. **Resume** returns the chart to the latest book. If the connection dropped, it waits for a fresh snapshot.

**Check the arithmetic.** Suppose the offers are 1 BTC at $10,001 and 3 BTC at $10,004. A simulated purchase of 3 BTC takes 1 at the first price and 2 at the second. The $30,009 total divided by 3 gives a $10,003 VWAP. The impact is `10,000 × |VWAP − best ask| / best ask`, or 2.00 bps rounded. A sale uses the best bid as its reference. The [browser test](../tests/browser/terminal-impact.cjs) checks this example and a [separate integer model](../tests/browser/impact.test.js) checks 300 seeded cases.

**Limits.** Flux reads up to 25 visible levels per side, regardless of ladder grouping. It cannot see hidden liquidity or predict fees, queue priority, delays or a moving book. It sends no orders. Price and quantity inputs use the feed's decoded decimal values. The [calculator](../web/impact.mjs) scales those decimals to integers before accumulating quantities and costs. It rounds only when returning numerical results or formatting them for display.

**Share or export.** A market link carries the selected venue, asset, view and valid size. It opens a fresh book. Switching venue releases a held snapshot. Switching asset also resets the size. To retain a calculation, download **CSV**. Each row describes one simulated fill. Sum `subtotal_usd` separately for each `side`. The side totals, including `notional_usd`, repeat on each row. The file has no trade IDs and cannot be used as a Replay trade capture.

## Four public book snapshots

On December 18, 2026, a signed-out Chrome session opened the deployed terminal, froze one book per exchange and downloaded the simulated fills. We recalculated each side from its prices and available quantities, then checked that the inspector exported the same bytes. The files contain the levels consumed by each example. The books were sampled at different times and all eight simulated fills reached their requested size.

| Snapshot CSV | Received UTC | Size | Buy levels / bps | Sell levels / bps |
| --- | --- | ---: | ---: | ---: |
| [Coinbase BTC/USD](results/impact-coinbase-btc.csv) | 15:44:23.320 | 1 BTC | 13 / 0.67 | 15 / 1.00 |
| [Kraken DOGE/USD](results/impact-kraken-doge.csv) | 15:44:25.371 | 10,000 DOGE | 3 / 2.33 | 1 / 0.00 |
| [Bitstamp ETH/USD](results/impact-bitstamp-eth.csv) | 15:44:27.858 | 10 ETH | 1 / 0.00 | 1 / 0.00 |
| [Bitfinex SOL/USD](results/impact-bitfinex-sol.csv) | 15:44:32.441 | 100 SOL | 4 / 0.76 | 6 / 2.60 |

The [live check](../tests/browser/impact-live.cjs) repeats the exercise with current books. The [offline test](../tests/browser/impact-csv.test.js) rebuilds each saved calculation using only the requested size and the available quantity at each recorded price.

A later [signed-out screenshot](impact.png) at 15:44:51 UTC shows why the visible limit matters. A 1 BTC sale fit into eight bids. The first 25 asks covered only 0.62429993 BTC. The red curve ends there. The dashed line marks the requested size.

## Inspect one candle deadline

[Open the synthetic example at line 7](https://flux-markets.vercel.app/lab.html#deadline). A BTC trade reaches Flux at 12:01:05 UTC. The 12:00 candle ends at 12:01:00 and has five seconds of grace. Flux closes it before processing a trade that arrives exactly at the deadline. Select **Preview 6s grace** to see the trade count rise from two to three and the close move from 90,006 to 90,012.

**Inspect deadline** works on valid trades in imported files and in the portable report. The watermark is the latest valid receipt across all markets through the selected CSV line. If another market advanced it, the inspector names that market and the first line to reach that timestamp. A repeat can miss the deadline and still be a duplicate under a longer grace period.

The preview uses only rows through the selection and leaves playback, exports and the saved comparison unchanged. If the minute stays open through that line, all its earlier arrivals were eligible, so the preview reruns just that market and minute. For a shorter window the engine replays the global prefix to retain the receipt that closed the candle. The maximum grace period is 86,400 seconds. [Compare](RECONCILE.md) applies a policy to the full file.

## Follow the live pipeline

[Pipeline](https://flux-markets.vercel.app/pipeline.html) opens with a dated recording of an earlier run. Select **Start live run** to start or join a shared three-minute session. The session runs in Vercel Sandbox and uses its own connections to the four exchanges. Daily limits apply. [Session details and limits](OBSERVATORY.md) explain how the run works.

1. Follow the four feeds into a single Kafka broker. Compare the publish rate in batches per second with consumer lag in records.
2. Check the candle, quote and indicator groups separately. Each reads the same stream, so adding their handled counts would count trades more than once.
3. Look for Redis price and indicator snapshots as trades arrive. The PostgreSQL panel waits for a minute to close before it can show a candle.

The Node handler streams updates to the browser through `/api/pipeline`. The sandbox checks the private FastAPI `/ready` endpoint for PostgreSQL and Redis readiness. The [recorded crash test](https://flux-markets.vercel.app/lab.html#pipeline) and [benchmark results](https://flux-markets.vercel.app/lab.html#results) come from separate local runs.

## Follow one trade

1. Start on the candlestick chart. Switch to **Depth chart** to see cumulative size on each side of the spread. In Indicators choose EMA, SMA or Bollinger bands. The link button copies the market, interval, chart type and overlays.
2. In Trade history, pause arrivals on screen. The exchange connection stays open. **Replay trades** and the download button use the frozen sample until you resume or change the tape filter or asset.
3. In the capture, switch between **Ticks** and **1m** to see the trades behind a candle. The market with the most rows opens first. Use the market selector to inspect a different venue.
4. Open **Compare**. Change the reference grace period, then inspect a minute. To reproduce a known discrepancy, start with [the synthetic example](https://flux-markets.vercel.app/lab.html#audit) and select **Try the two-file example**.

## Markets data paths

```mermaid
flowchart LR
    Exchange[Four public exchanges]
    Exchange -->|Spot trades over WebSockets| Feeds[Browser adapters]
    Exchange -->|Level 2 for selected market| Book[Book adapter]
    Book -->|Router opens all four venues| Fresh[Exclude stale or disconnected books]
    Fresh -->|Same sample and fee settings| Single[Best full single fill]
    Fresh -->|Rank up to 100 levels| Route[Simulated split]
    Single --> Cost[Compare net dollars for equal size]
    Route --> Cost
    Fresh -->|Sample every 125 ms| Past[25 seconds of history]
    Past --> Risk[Reprice the same allocation over past windows]
    Cost --> Risk
    Risk --> Decide{Saving exceeds downside?}
    Decide -->|Yes or too little history| Plan[Keep the quote]
    Decide -->|No and a venue can fill| One[Use that single venue]
    One --> Test
    Fresh -->|Latest by each deadline| Arrival[Arrival books]
    Arrival --> Test[Reprice both alternatives]
    Plan --> Test
    Test --> Receipt[Comparison CSV and replay with book history]
    Book -->|Top 25 levels on each side| Ladder[Order book and depth chart]
    Book -->|Same ungrouped levels| Sweep[Simulate buys and sells]
    Sweep -->|One timestamp and size| Impact[Impact curves and fill rows]
    Impact --> Estimate[Simulated fills CSV]
    Exchange -->|REST| API[Vercel quote and history functions]
    API -->|Cached snapshots| Plot[Chart and quote table]
    Feeds -->|Normalized event| Store[Bounded in-tab store]
    Store -->|UTC bars| Plot
    Store --> Tape[Filtered trade tape]
    Tape -->|CSV in session storage| Replay[Tick replay and comparison]
    Tape --> Download[Local CSV]
```

| Input | Policy |
| --- | --- |
| Direct exchange sockets | One trade connection per venue per active page, plus one depth connection for the selected market. Router shares that connection and opens one for each of the other three venues until you leave the tab. Adapters normalize units and taker side, ignore initial snapshots, and retry disconnects with backoff. |
| `GET /api/quotes` | Public quote requests cover 48 configured markets. Successful responses have a 20-second shared cache lifetime. A missing or invalid row leaves that market’s previous snapshot available for up to 90 seconds from its own collection time. |
| `GET /api/history?venue=coinbase&asset=BTC&minutes=5` | Up to 240 UTC candles. Intervals are 1, 5, 15, 60 and 1,440 minutes. Shared cache lifetime is 15 seconds. Unsupported values return HTTP 400. |
| Browser fallback | If the proxy fails, the same adapters try the public REST endpoints directly. Network policy, browser cross-origin rules, exchange limits or regional availability can still block them. |
| Live trades | The browser remembers the latest 65,536 identities across markets. Venue, product, UTC minute and trade ID define identity. First arrival wins. A changed repeat increments the conflict counter. |
| Replay handoff | Retain 4,096 trades per market. Export at most 4,096 in arrival order across the chosen venues. The visible tape shows up to 80. The capture stays in this tab's session storage until replaced or cleared. |

The active history request runs on a 30-second refresh cycle while the tab is visible. Same-key requests share one in-flight operation. A late response for another market cannot overwrite the selected market. The browser keeps at most 300 candles per chart view and batches tape paints to reduce DOM work.

### Rendering work

An [offline Chrome test](../tests/browser/terminal-tape.cjs) fills the tape with 80 trades and sends one more. Before the change, the browser detached all 80 rows and inserted 80. Now it removes the oldest row, inserts one row and leaves the other 79 attached. The test counts child nodes through a MutationObserver. It also checks that the size bars rescale when the largest trade leaves and that scrolling, pausing and exchange filters preserve receipt order.

The [depth test](../tests/browser/live-depth.test.js) sends a 30-level book, 100 changes below the visible 25 levels and one burst that returns to its initial quantity within a sampling interval. The number of callbacks, including the initial snapshot, went from 102 to 1. When a top bid disappears, the updated deeper bid takes its place. Sequence checks and the connection timeout still process incoming messages.

These checks count browser work on synthetic inputs. They do not measure exchange latency. [Watchlist tests](../tests/browser/sparklines.test.js) verify that price changes can recolor a line without rebuilding its path. A new history snapshot or a candle leaving the 24-hour window invalidates the cached geometry.

### Chart and book

The [price chart guide](PRICE-CHART.md) covers adjustable studies, venue spreads, replay and exports. Flux saves up to 100 drawings per exchange and asset when local storage is available. They stay aligned to UTC time and price across intervals. Bar replay freezes the candles while the book and trade tape continue to update.

The depth adapter starts each connection with an empty book and waits for a snapshot. Coinbase supplies a full snapshot. Kraken uses 25 levels per side and a checksum over the first ten. Bitfinex provides sequenced updates. Bitstamp supplies replacement snapshots. An invalid update, crossed book, sequence gap or failed checksum clears the displayed depth and starts a new subscription.

Bitfinex has separate connection and quote deadlines. The first snapshot must arrive within 15 seconds. Once the book opens, a valid heartbeat on its channel keeps the connection alive for another 45 seconds. Only a validated depth update refreshes the price timestamp. After 10 seconds without one, the router excludes that book until fresh depth arrives.

The UI receives the nearest 25 price levels on each side at most five times a second. The grouping selector rounds bids down and asks up. The spread always comes from the ungrouped best prices. Switching venue or asset discards the old book. The selected exchange row uses this live bid and ask when available. Other rows use the most recent quote snapshot. Displayed cumulative quantities cover visible levels only.

### Paused trades during an outage

In [one signed-out check](results/terminal-outage.json), a Chrome tab received public exchange data while showing Coinbase BTC/USD. We paused the combined BTC tape, downloaded its eight trades and took the tab offline for 66 seconds. The order book cleared. The chart kept its previous candles and reported **History refresh delayed**. After we restored the connection, all four feeds reopened, a new book appeared and history refreshed automatically. A second CSV download had the same SHA-256 digest. Resuming showed 80 recent trades.

This checks the stability of a paused capture. Reconnecting cannot recover every trade missed during an outage. The [offline regression](../tests/browser/terminal-rejoin.cjs) uses simulated Bitfinex traffic, advances the browser clock through a failed refresh and verifies both the changed bid and the unchanged CSV. It exercises the manual retry path.

### Router endurance

A [local Chrome test](../tests/browser/router-endurance.cjs) repeatedly prices a 3 BTC buy against four simulated exchanges. Every 90 seconds it resizes the viewport, freezes and resumes the quote, inspects fills, runs a 250 ms delay test and switches policies. It then stops Bitfinex updates for 14 seconds. The test requires the venue to expire and return. The other three keep sending updates.

| Build loaded at start | Minutes | Depth messages | UI samples | Recoveries | Long tasks |
| --- | ---: | ---: | ---: | ---: | ---: |
| [Fee editor release](results/router-endurance/release.jsonl.gz) | 18 | 12,003 | 54 | 12 of 12 | 0 |
| [Before the last layout fix](results/router-endurance/candidate.jsonl.gz) | 30 | 20,004 | 88 | 20 of 20 | 0 |
| [Earlier development build](results/router-endurance/development.jsonl.gz) | 147 | 97,979 | 424 | 98 of 98 | 0 |

All sampled allocations summed to 3 BTC. The silent venue dropped out after expiry. The page and Router panel fit at all eight sampled widths between 320 and 1,440 pixels. Chrome's Long Tasks API counted main-thread tasks of at least 50 ms. The [summary](results/router-endurance.json) includes heap, DOM and listener counts after forced garbage collection. These are samples from a headless browser on one machine. They cannot establish absence of leaks, real exchange availability or production capacity.

Each row is a separate local run. The first used the fee editor release from December 18 at 22:59 UTC, before the price chart update. The second used identical JavaScript before changes to `book.css` and `market.css`. The longer run began before quote reuse and the final responsive changes. The runs overlapped, so their durations and counts should stay separate.

To verify the first row, use the checked-in compressed log. To exercise the current checkout, start the [local preview](#build-and-test), set `NODE_PATH` as shown there, and run the last three commands in a second shell. Use a fresh output file for each run.

```sh
node scripts/router_endurance.mjs docs/results/router-endurance/release.jsonl.gz
log=$(mktemp -d)/run.jsonl
node tests/browser/router-endurance.cjs http://127.0.0.1:4173 1080 "$log"
node scripts/router_endurance.mjs "$log"
```

The [reader](../scripts/router_endurance.mjs) checks the event schedule, frame counts, viewport sequence, four allocation cells, errors and end-of-run counters. A truncated run fails. A single dropout can appear in multiple UI samples. Count verified recoveries when comparing against the number of interruptions.

### Interpreting the numbers

**Live** requires a new trade on the current subscription with both exchange and receipt times less than 30 seconds old. Reopening a socket or replaying a duplicate cannot make the old price live. The terminal updates the label and the price together. Moving the chart cursor while a new print waits for the next screen update leaves the displayed quote marked Cached. **Snapshot** shows a quote from the last successful batch. **Cached** marks a price held over from an earlier quote batch, a failed refresh or a retained trade newer than that market’s quote. Dotted prices expire after 90 seconds and are excluded from the price gap. **Offline** takes precedence when the socket is offline or the market subscription was rejected. The Exchange feeds details show the age of the selected market’s last snapshot.

**Price precision.** Flux uses the decimals in observed prices, up to eight places, with a minimum for each asset. For example, a DOGE bid of 0.0459178 and ask of 0.0459179 have a spread of 0.0000001. The spread and the gap between exchanges use the finer of the two prices. A positive gap smaller than the display limit reads <0.00000001. The price chart uses observed candle prices to set its precision. Chart studies and CSV exports keep their existing calculations and values.

A venue can be connected and quiet. Bids, asks and 24-hour statistics arrive independently. The header, watchlist and market picker compare the displayed price with the same rolling 24-hour reference. On Kraken, the existing socket also receives the [v2 ticker](https://docs.kraken.com/exchange/api-reference/spot-websocket-v2/ticker). Subtracting its signed price change from its last price gives the rolling reference. Kraken’s [REST open](https://docs.kraken.com/api-reference/market-data/get-ticker-information) starts at midnight UTC, so Flux skips it. A ticker expires after 90 seconds on either the exchange clock or the receipt clock. It never adds a trade, extends a REST quote or sets the Live label.

If a rolling reference is missing, **≈** marks an estimate from the 15-minute candle containing the instant 24 hours ago. The tooltip gives the opening time in UTC. Flux reuses available history up to five minutes old. A missing boundary candle or missing price leaves the change blank (—). Opening the picker requests no extra charts.

If **History refresh delayed** appears, the chart keeps the last good snapshot and continues showing new trades. Choose **Retry** to fetch just the selected chart or wait for the next refresh. **Session only** means only this tab’s trades are available. A single malformed candle invalidates the entire update. The browser accepts up to 240 candles in increasing UTC buckets and checks prices, ranges, volume, market, interval and timestamps. A collection more than five minutes old cannot replace the chart, even if its candles are valid. The age check applies to the collection time, so a fresh response from a quiet market can still show older trades. Missing buckets remain gaps. A later response cannot move the last candle backwards.

A new collection timestamp alone does not prove that a venue has incorporated a trade. If the latest candle’s time, prices and volume are unchanged, Flux keeps its original cutoff and continues adding trades after it. A changed candle or a newer bucket advances the cutoff to the new collection time. This is an estimate. The two exchange interfaces have no shared sequence boundary. Late responses, clock differences, caching or lost connections can still cause revisions. Use a captured input file for repeatable [reconciliation](RECONCILE.md).

**Partial candle · history gap** means Flux cannot reconstruct every trade after the cutoff from its retained data. The known close can still be accurate while the volume or extremes are incomplete. A newer snapshot can close this gap. The notice covers local retention limits only.

### How the chart handles bursts

When history arrives late, the 4,096-trade tape may already have wrapped. Flux also keeps the latest 65,536 accepted identities across markets. The [store](../web/live-store.mjs) can replay whichever window reaches further back for the selected market. The two overlap, so adding both would double-count trades. It checks the newest evicted event time for each window and reuses complete one-minute aggregates after the split minute. A daily snapshot splits into hours first. Only the cutoff hour needs minute detail. Once the store builds the uncovered portion of a candle, incoming trades update it incrementally.

The [offline browser check](../tests/browser/terminal-overlap.cjs) holds back the history response until 5,001 trades arrive. One trade belongs to the snapshot. The other 5,000 each add 0.125 to an initial volume of 10. Chrome verified a combined volume of **635** and the early high of **60,123**. After 66,000 arrivals a new cutoff splits a minute that neither window fully covers. The test checks the partial-candle notice.

A separate [seeded stress test](../tests/browser/overlap-stress.test.js) compares 48 markets and five intervals to an independent calculation that retains all 200,000 accepted trades. The workload concentrates every fourth trade on one market and scatters event times across two minutes. Of 4,800 comparisons, 4,730 matched exactly and 70 showed a partial candle with missing volume. All 70 preserved the correct close. These deliberately extreme conditions measure how the chart reports gaps. They do not estimate how often gaps occur on a live exchange.

Replay keeps the finest price increment seen so far for each market, up to eight decimal places. A later arrival cannot change the precision of an earlier playback position. Small quantities can use scientific notation. Select a shortened trade to see its parsed price and size. Compare can [flag differences below the usual rounding allowance](RECONCILE.md#choosing-a-numeric-policy). CSV exports use the parsed numbers independently of screen formatting.

**Exchange feeds** shows per-venue unique trades, aggregate duplicate and conflict counts, and the 95th percentile of browser receipt time minus exchange event time for each venue's last 256 arrivals. The clocks can disagree. The rate uses 20 quarter-second buckets. When receipt precedes the exchange timestamp, the CSV clamps it to event time and Replay reports the adjustment count. These measurements describe the current browser session. Flux sends no trade captures or user CSVs to the public functions.

## Build and test

Use Python 3.12, Node 22 or newer and Chrome. Run the following from the repository root. The builder needs a dedicated output directory. It rejects unexpected files and links.

```sh
uv sync --dev --frozen
uv run python -m scripts.build_site --output /tmp/flux-public
node scripts/serve_site.mjs /tmp/flux-public 4173
```

Open [the local terminal](http://127.0.0.1:4173/). With the server running, run the checks below in a second shell.

```sh
node --test tests/browser/*.test.js
npm install --prefix /tmp/flux-ui --ignore-scripts --no-save playwright-core@1.56.1
export NODE_PATH=/tmp/flux-ui/node_modules
node tests/browser/terminal-offline.cjs http://127.0.0.1:4173/
node tests/browser/terminal-freshness.cjs http://127.0.0.1:4173/
node tests/browser/terminal-rolling.cjs http://127.0.0.1:4173/
node tests/browser/terminal-history.cjs http://127.0.0.1:4173/
node tests/browser/terminal-chart.cjs http://127.0.0.1:4173/
node tests/browser/terminal-chart-spread.cjs http://127.0.0.1:4173/
node tests/browser/terminal-chart-tools.cjs http://127.0.0.1:4173/
node tests/browser/terminal-chart-range.cjs http://127.0.0.1:4173/
node tests/browser/terminal-chart-rollover.cjs http://127.0.0.1:4173/
node tests/browser/terminal-tape.cjs http://127.0.0.1:4173/
node tests/browser/terminal-impact.cjs http://127.0.0.1:4173/
node tests/browser/terminal-router.cjs http://127.0.0.1:4173/
node tests/browser/terminal-router-fees.cjs http://127.0.0.1:4173/
node tests/browser/terminal-fee-touch.cjs http://127.0.0.1:4173/
node tests/browser/terminal-large-text.cjs http://127.0.0.1:4173/
node tests/browser/terminal-latency.cjs http://127.0.0.1:4173/
node tests/browser/terminal-sweep.cjs http://127.0.0.1:4173/
node tests/browser/terminal-router-handoff.cjs http://127.0.0.1:4173/
node tests/browser/terminal-policy-orders.cjs http://127.0.0.1:4173/
node tests/browser/terminal-policy-repeat.cjs http://127.0.0.1:4173/
node tests/browser/terminal-policy-risk.cjs http://127.0.0.1:4173/
node tests/browser/terminal-policy-share.cjs http://127.0.0.1:4173/
node tests/browser/terminal-runtime.cjs http://127.0.0.1:4173/
node tests/browser/terminal-study.cjs http://127.0.0.1:4173/
node tests/browser/terminal-study-replay.cjs http://127.0.0.1:4173/
node tests/browser/terminal-router-example.cjs http://127.0.0.1:4173/
node tests/browser/terminal-replay-fees.cjs http://127.0.0.1:4173/
node tests/browser/terminal-ticks.cjs http://127.0.0.1:4173/
node tests/browser/replay-precision.cjs http://127.0.0.1:4173/lab.html
node tests/browser/replay-deadline.cjs http://127.0.0.1:4173/lab.html
node tests/browser/terminal-rejoin.cjs http://127.0.0.1:4173/
node tests/browser/terminal-overlap.cjs http://127.0.0.1:4173/
node tests/browser/markets-search.cjs http://127.0.0.1:4173/
node tests/browser/market-layout.cjs http://127.0.0.1:4173/
node tests/browser/pipeline-offline.cjs http://127.0.0.1:4173/
node tests/browser/evidence-links.cjs http://127.0.0.1:4173/
node tests/browser/terminal.cjs http://127.0.0.1:4173/
```

The offline suite uses isolated quote and socket fixtures at eight widths. The last test needs real exchange connections. Pass the public URL to the same test for an anonymous deployment check.

For a signed-out check of the four-way router, run `node tests/browser/router-live.cjs https://flux-markets.vercel.app/`. Set `FLUX_ROUTER_DIR` to save its CSVs. The test waits for four eligible books and uses one frozen set for different sizes and both directions.

To check the simulator against live public books, run `node tests/browser/impact-live.cjs https://flux-markets.vercel.app/`. It freezes one market per exchange, independently totals the fill rows and compares the terminal and inspector downloads. Set `FLUX_IMPACT_DIR` to keep the four CSVs. The check requires public WebSockets and blocks the Kafka endpoint.

To verify the public demo without starting a Kafka run, use `node tests/browser/evidence-links.cjs https://flux-markets.vercel.app/`. The test opens the recorded dashboard, crash test, benchmarks, comparison and deadline example in fresh tabs at three widths. It checks the dashboard against the saved run and compares the downloadable recovery and Rust results with the local JSON files. It blocks API requests and WebSockets. Run it against the same revision as the deployed site.

Only the generated directory is suitable for static and serverless deployment. It contains the synthetic Replay example, site assets, quote and history handlers, browser fallback modules and the live pipeline handler. See [the observatory guide](OBSERVATORY.md) for the sandbox setup. Keep local traces, the source tree, environment files and deployment credentials outside the published bundle.
