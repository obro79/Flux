# Flux

[**Open live markets**](https://flux-markets.vercel.app/) · [Replay a routing decision](https://flux-markets.vercel.app/study.html#decision) · [Compare the two runs](https://flux-markets.vercel.app/policy.html?view=all) · [Follow trades through Kafka](https://flux-markets.vercel.app/pipeline.html)

Follow BTC, ETH, SOL, XRP, DOGE, ADA, LINK, AVAX, LTC, SUI, XLM and DOT against USD. Markets and the Kafka pipeline cover 12 pairs on each of Coinbase, Kraken, Bitstamp and Bitfinex, for 48 configured markets. Inspect the live order book, freeze the tape, replay each arrival and see which trade changed a one-minute candle.

[![Flux showing BTC prices, exchange spreads, the order book and trade tape](web/preview.png)](https://flux-markets.vercel.app/?asset=BTC&venue=coinbase&minutes=5&studies=ema,volume,spread)

## Try it in one minute

1. Open the [90-day BTC comparison](https://flux-markets.vercel.app/?asset=BTC&venue=coinbase&minutes=1440&range=2160&studies=ema,volume,spread). Choose **Range stats** in chart settings, then **Replay from peak** to see the biggest closing-price decline unfold. Right-click a candle or tap it and open **•••** to [anchor VWAP](docs/PRICE-CHART.md) there. Press **/** to try another asset.
2. Pause **Trade history** and select **Replay trades**. Switch from **Ticks** to **1m** to inspect the resulting candle. Move the playback slider to see what the engine knew at each step.
3. [Inspect a trade at the deadline](https://flux-markets.vercel.app/lab.html#deadline). Select **Preview 6s grace**. One extra second changes the synthetic BTC close from 90,006 to 90,012. Close the preview and open **Compare** to check all five candles against the reference.

[Markets](docs/TERMINAL.md) connects directly to exchange WebSockets and reads cached history and quotes from two Vercel functions. Trade captures and uploaded CSVs stay in the browser. The Python CLI and Kafka worker share a candle engine. The offline browser implementation is tested against Python.

## Would splitting an order help?

[Replay a recorded BTC buy](https://flux-markets.vercel.app/study.html#decision). Splitting between Bitfinex and Bitstamp looked **16¢ cheaper** after modeled fees. At a one-second delay the router estimated **22¢ of downside** and chose Bitfinex alone. That avoided an **86¢ loss**. At 250 ms both strategies kept the split and lost 96¢ against Bitfinex.

<figure data-picture>
  <a href="https://flux-markets.vercel.app/study.html#decision">
    <picture>
      <source media="(max-width: 650px)" srcset="docs/routing-decision-mobile.svg">
      <img src="docs/routing-decision.svg" alt="At seven simulated delays, the estimated downside first exceeded the 16.2¢ quote advantage at one second. The router kept the split through 500 ms.">
    </picture>
  </a>
  <figcaption>Seven delays for one simulated order on December 18, 2026. Flux selected the first disagreement before seeing how the books moved. Positive savings mean a lower cost than buying on Bitfinex alone.</figcaption>
</figure>

[Compare both routers on 12 markets](https://flux-markets.vercel.app/policy.html?view=all). Flux recorded two separate windows on December 18, 2026. In both runs, switching to a single exchange more often reduced the number of orders that trailed that exchange. It also gave up enough winning splits to reduce mean savings.

| Start (UTC) | Complete comparisons | Losses, quote only → latency aware | Change in mean savings |
| --- | ---: | ---: | ---: |
| [18:20](https://flux-markets.vercel.app/policy.html?view=risk) | 33,583 of 33,920 | 677 → 504 | −0.15¢ per order |
| [21:51](https://flux-markets.vercel.app/policy.html?view=risk&run=repeat) | 32,909 of 33,984 | 1,744 → 981 | −1.43¢ per order |

Each run covers three minutes per market. Sixteen scenarios share each snapshot. These are simulations on public depth with hypothetical fees and arrival times. [Check the method, raw observations and limits](docs/ROUTING-BENCHMARK.md). Open [Heatmap](https://flux-markets.vercel.app/policy.html?view=matrix&run=repeat) to inspect an order, or [Risk test](https://flux-markets.vercel.app/policy.html?view=risk&run=repeat) to change how much downside the router tolerates.

**Verify the numbers offline.** Run `make verify-routing` with Python 3.12+ and Node 22+. It recalculates both CSVs, verifies the 16 source hashes fixed before the repeat and replays two recorded orders. The [audit](docs/ROUTING-BENCHMARK.md#verify-the-published-study) uses the original depth adapter from before the Bitfinex heartbeat fix and 15 unchanged source files. It needs only the standard libraries.

[Replay a recorded 5 BTC buy](https://flux-markets.vercel.app/study.html#replay). The split initially beat the best complete single-venue quote by **$22.80** after modeled fees. It led by **$4.52 at 250 ms** and trailed by **$4.02 at one second**. Select a bar, change the fee tier or set different delays by venue. This example uses public depth and a $1M prior volume assumption per exchange. No trades were placed.

[Explore 6,659 paired decisions](https://flux-markets.vercel.app/study.html?order=buy-5&profile=active) from a 115-minute run. The [fee comparison](https://flux-markets.vercel.app/study.html?order=buy-5&profile=active&compare=fees) uses the same 5,147 fully comparable buys of 5 BTC. At entry fees the router tied the best single venue 5,092 times. At the $1M tier per venue, it won 5,018 times and lost 129 after one second. [Reproduce the analysis](docs/EXECUTION.md#results-from-the-115-minute-run) from the raw data.

[Open Router](https://flux-markets.vercel.app/?view=router&asset=BTC&side=buy&size=5) and wait for **4/4 Live**. Set [fees and venues](https://flux-markets.vercel.app/?view=router#fees), then select **Max** to compare sizes on one frozen snapshot. **Test latency** takes a fresh quote and checks the fixed plan against later books. Select **Compare CSV** for both policies. Download the JSON to verify the quotes, history and decisions [offline](docs/EXECUTION.md#when-the-routers-disagree).

In [one frozen snapshot](docs/TERMINAL.md#reproduce-a-live-snapshot), the cheapest simulated 1 BTC buy stayed on Bitstamp. At 21.15623353 BTC, three venues beat Kraken alone by $458.21 before fees. The snapshot, CSVs and test let you reproduce both results offline.

## How far would 1 BTC reach into the book?

[Open Market impact](https://flux-markets.vercel.app/?venue=coinbase&asset=BTC&view=impact&size=1) and select **Freeze**. Change the size on the chart while the order book beside it continues to update. Select **Inspect fills** to trace the average price back to individual levels. If a side runs out, Flux shows the partial fill and the unfilled amount. [How the calculation works](docs/TERMINAL.md#simulate-a-fill) explains the 25-level limit and the CSV.

## Watch Kafka process live trades

[Pipeline](https://flux-markets.vercel.app/pipeline.html) opens with a dated recording. Select **Start live run** to start or join a live session. The shared three-minute session in Vercel Sandbox connects four public exchange feeds to one Kafka broker. Watch the three consumer groups process the same stream, then check Redis quotes and indicators and the latest closed one-minute candle in PostgreSQL.

Two signed-out browsers [shared a live run](docs/OBSERVATORY.md#public-verification-with-48-configured-markets) and exported [sampled telemetry](docs/results/public-pipeline-48.csv). Sessions run on demand and have daily limits. See [how the live run works](docs/OBSERVATORY.md). The [recorded crash test](https://flux-markets.vercel.app/lab.html#pipeline) and [benchmarks](https://flux-markets.vercel.app/lab.html#results) show separate local experiments.

[![CI](https://github.com/obro79/Flux/actions/workflows/ci.yml/badge.svg)](https://github.com/obro79/Flux/actions/workflows/ci.yml) · [Architecture](docs/ARCHITECTURE.md) · [Benchmarks](docs/BENCHMARK.md) · [Crash test](docs/RECOVERY.md) · [CSV format](docs/CSV.md)

![Replay with a late BTC trade highlighted on the chart and a 13-second delay in the tape](docs/replay.png)

## Run the offline demo

From the repository root, with [uv](https://docs.astral.sh/uv/) installed, run `make demo` and open the printed file URL. This uses Python 3.12 and Pydantic. No exchange account, Docker stack or database is needed. On systems without Make, run the equivalent command.

```sh
uv run --no-project --python 3.12 --with pydantic==2.12.5 python -m scripts.replay_report
```

The generated **HTML file works offline**. Once you have it, you can open it in a browser without installing Flux. File imports run in memory. The page blocks network requests. Treat a generated report like the underlying data because it embeds the original trace.

1. Open **Compare → Try the two-file example**. With five seconds of grace, one BTC candle differs and one ETH candle is missing.
2. Select **Inspect line 7 in Replay**. The BTC trade arrived exactly at the cutoff. Check the arrival time, then switch back to **Compare**.
3. Choose **Include all unique trades · 6s**. All five candles now match. This explains the [eight-row fixture](examples/check/README.md). Your own data may have different causes.

![Replay and reference values highlighted for each changed field](docs/compare.png)

Choose **Use your CSV** to supply a trade file and optional reference candles. Inspect 1m, 5m, 15m or 1h bars and ten indicators. Click a candle or use the arrow keys and Enter on the chart to seek to its last contributing trade. Comparison always checks **all markets at one minute**, regardless of the chart or playback position. [Run the same check in CI](docs/RECONCILE.md).

### Repeat the check from the terminal

```sh
uv run python -m scripts.reconcile examples/check/trades.csv examples/check/reference.csv  # exit 1
uv run python -m scripts.reconcile examples/check/trades.csv examples/check/reference.csv --grace-seconds 6  # exit 0
```

### Use real trades or bring a file

With Python 3.12+, uv and PostgreSQL client development headers for the full project dependencies, run the following commands. Skip capture if you have a [compatible file](docs/CSV.md). Use new output names on repeated runs.

```sh
uv sync --frozen
uv run python -m scripts.capture --seconds 60 --output trades.csv
uv run python -m scripts.replay_report trades.csv -o captured.html
uv run python -m scripts.replay_csv trades.csv --output candles.csv --rejects rejected.csv
```

[Capture](docs/EXCHANGES.md) reads public market feeds. Replay works offline. The HTML embeds the data you give it and accepts up to 50,000 rows. Use the streaming CSV command for larger inputs. End of file emits any partial minutes.

**Try a boundary case.** Run `uv run python -m scripts.replay_csv examples/trades.csv`. Line 6 arrived five seconds after the minute ended. Repeat with `--grace-seconds 6` and watch the first candle's volume change from 3 to 4.

## What has been measured

These are separate checks on one development machine. Each result links to the recorded output.

| Check | Observed result | Reproduce |
|---|---|---|
| [Quote computation](https://flux-markets.vercel.app/lab.html#results) | Reuse took **36.1% less time** on mixed changes and **0.3% more** when both sides moved. Both paths matched on 600 synthetic frames. | [Timing method](docs/ROUTING-BENCHMARK.md#quote-calculation-and-reuse) |
| [Public order books](https://flux-markets.vercel.app/lab.html#reuse) | **373 of 7,480** simulated quotes could be reused at 280 ms intervals. In 213 of them only the opposite side changed. Every result matched a fresh calculation. | [Sampling method](docs/ROUTING-BENCHMARK.md#quote-reuse-on-public-books) |
| [Browser planning time](docs/results/policy-repeat-collection.json) | Across 2,124 retained batches, a history read and 16 plans took **3.9 ms median**, **8.2 ms p95** and **11.1 ms maximum**. | [Timing audit](docs/ROUTING-BENCHMARK.md#verify-the-published-study) |
| [48-market coverage](docs/MARKET-COVERAGE.md) | Confirmed trade and depth subscriptions and valid order books on **48/48** markets. A separate Kafka run saw trades on **37** markets across all 12 assets. | [Per-venue results](docs/results/markets-48.json) |
| [History overlap](docs/TERMINAL.md#how-the-chart-handles-bursts) | **4,730** exact candles and **70** correctly flagged gaps across 4,800 synthetic comparisons. Every close matched. | [Seeded cutoff test](tests/browser/overlap-stress.test.js) |
| [Router endurance](docs/TERMINAL.md#router-endurance) | A local test sent the December 18 fee editor release **12,003** simulated depth messages in 18 minutes. The router recovered from all **12** planned feed interruptions. All 54 sampled allocations summed to 3 BTC. | [Three runs and raw logs](docs/results/router-endurance.json) |
| [Browser recovery](docs/TERMINAL.md#paused-trades-during-an-outage) | All four feeds reconnected after a simulated 66-second outage. The frozen CSV remained byte-for-byte identical through a new book and a history refresh. | [Recorded check](docs/results/terminal-outage.json) · [Offline test](tests/browser/terminal-rejoin.cjs) |
| [Trade tape rendering](docs/TERMINAL.md#rendering-work) | For one incoming trade on a full 80-row tape, Chrome removed and inserted **one row** each, down from 80 each. | [Offline browser test](tests/browser/terminal-tape.cjs) |
| [Browser trade store](docs/results/terminal.json) | **1.61M attempts/s** median on one Node thread. All 13,198 candles matched an independent calculation in each run. | [48-market workload](docs/BENCHMARK.md#browser-trade-store) |
| [Four public feeds](docs/results/capture.json) | 3,865 trades across the original 12 markets in 135 seconds. Offline replay produced 33 nonempty candles including partial minutes. | [Capture](docs/EXCHANGES.md) |
| [Candle engine](docs/results/engine.json) | **986,764 events/s** median over three runs of 1,000,000 synthetic events. Sampled p99 update time was **4.125 µs**. | [Workload and timers](docs/BENCHMARK.md) |
| [Independent calculation](docs/results/engine.json) | All **600 candles per run** matched within tolerance. Every run classified 19,800 duplicates and 10,000 late events. | `make benchmark` |
| [Kafka worker recovery](docs/results/recovery.json) | Killed the worker before storage, then after the write but before the offset commit. Replaying all six records left **one candle**, four trades, volume 8 and VWAP 101.25. | [Six-record experiment](docs/RECOVERY.md) |
| [Redelivery](docs/results/snapshots.json) | Both snapshot workers skipped an exact repeat and a conflicting price. Offsets advanced from 2 to 4 with no extra Redis write. | [Snapshot diagnostics](docs/TELEMETRY.md) |
| [Worker isolation](docs/results/isolation.json) | Around an eight-second indicator pause, quote and candle counters each advanced by **248 trades**. All 12 markets in that test returned history after restart. | [Test conditions](docs/TELEMETRY.md#worker-isolation-experiment) |
| [Readiness](docs/results/readiness.json) | The API reported 503 when either store refused connections and recovered when both clients were restored. Liveness stayed at 200. | [Operations](docs/OPERATIONS.md) |
| [Redis to WebSocket](docs/results/websocket.json) | **1,000 of 1,000** localhost clients received the same update from one market poller. Zero subscribers or pollers remained after disconnect. | [Socket test](docs/WEBSOCKETS.md) |
| [Rust acceleration](docs/results/native.json) | Moving two rolling windows to Rust sped up the combined ten-indicator update **2.54×** in one local benchmark and **2.49×** in a [repeat](docs/results/native-repeat.json). Both checked all outputs against Python on 100,000 prices. | [Reproduce the comparison](docs/INDICATORS.md#optional-rust-acceleration) |
| [Moving average](docs/results/indicators.json) | At 2,000 prices the rolling update took 210 ns versus 4,140 ns for a full rescan. At five prices it took 88 ns versus 84 ns. | [Indicator benchmark](docs/INDICATORS.md) |

The engine benchmark excludes parsing, Kafka, network and storage. Its p99 samples individual updates, excluding flushes. The WebSocket check covers one update on one host. These measurements do not establish sustained production capacity. The public capture is a short observation of a changing feed. Its timestamps include [clock adjustments](docs/EXCHANGES.md).

## How it works

```mermaid
flowchart LR
    F["Four public feeds"] -->|Native frames| N[Normalize]
    N -->|Market key| K[[Kafka]]
    N -->|Capture| CSV[Trade CSV]
    CSV -->|Offline replay| C["Event-time candles"]
    K -->|Candle group| C
    C -->|Offline| H[HTML and CSV]
    CSV -->|In-browser import| H
    H -->|Compare reference CSV| D[Field differences]
    C -->|Live| P[(PostgreSQL)]
    K -->|Quote group| Q[Price snapshots]
    K -->|Indicator group| I[Rolling statistics]
    Q -->|Coalesce per market| R[(Redis)]
    I -->|Coalesce per market| R
    P -->|History| A[FastAPI]
    R -->|Shared snapshots| A
    A --> REST[REST and WebSockets]
    classDef store fill:#ecfdf5,stroke:#059669,color:#111827
    classDef engine fill:#eef2ff,stroke:#4f46e5,color:#111827
    class P,R,K store
    class C,N,A engine
```

- **Event time.** Keep unique trade IDs within each open market minute. Choose open and close by event time with a deterministic trade-ID tie break. Seal after five seconds of grace. Late trades cannot modify a sealed candle.
- **Recovery.** Hold the first Kafka offset needed to rebuild each unpersisted minute. Commit only after PostgreSQL acknowledges the write. Retries use a unique key per venue, pair and minute. Schema errors go to an acknowledged dead-letter topic. Sink failures stop the worker for replay.
- **Streaming.** Two independent workers calculate prices and [ten indicator values](docs/INDICATORS.md). Each retains up to 65,536 recent keys, counts exact repeats separately from conflicting payloads, and writes the last new snapshot per market in a batch. One read loop per active market per API process serves both [WebSocket routes](docs/WEBSOCKETS.md). Slow clients keep only their newest queued snapshot.
- **Limits.** Exchange reconnects can leave gaps. Kafka delivery is at least once. Indicators follow arrival order and start cold. Restart, revocation or eviction can let a redelivery through the bounded snapshot cache. Candle deduplication is scoped to open minutes. The [architecture guide](docs/ARCHITECTURE.md) covers clock differences, offset examples, rollups and failure cases.

## Run the pipeline locally

Development Compose binds its six published ports to `127.0.0.1`. Keep the example credentials local. For a public host, use the [production guide](docs/OPERATIONS.md).

```sh
cp .env.example .env    # on first setup
docker compose up -d
uv sync --frozen
uv run run.py
```

Check [API docs](http://localhost:8000/docs), [Grafana](http://localhost:3000), [Prometheus](http://localhost:9090) and [Kafka UI](http://localhost:8888). Allow a full minute plus grace for the first candle. The optional synthetic exchange starts separately with `uv run python -m scripts.demo_fallback_publisher`.

```sh
curl 'http://localhost:8000/markets'
curl 'http://localhost:8000/candles/BTC-USD/5m?exchange=bitstamp&limit=10'
websocat 'ws://localhost:8000/crypto/BTC-USD?exchange=coinbase'
websocat 'ws://localhost:8000/indicators/ETH-USD?exchange=kraken'
```

History supports `1m`, `5m`, `15m` and `1h` in UTC. Pass the oldest returned timestamp as the exclusive `before` cursor. Empty minutes stay empty and the latest rollup can be partial. The [dashboard](monitoring/grafana/provisioning/dashboards/pipeline.json) has 31 panels for feed health, candle decisions, batch and commit latency, replay offsets, API performance and WebSocket load. [Eleven alert rules](monitoring/alerts.yml) cover service and data failures. The [telemetry guide](docs/TELEMETRY.md) explains how to separate a quiet feed from a stuck Kafka write.

## C++ engine

[engine/](engine/README.md) is a separate C++20 project with no libraries: a market data engine and a small exchange, both rebuilt from a numbered log after a crash. The exchange can run on two machines, and the second takes over when the first dies. Its tests kill, cut, freeze and damage the real programs. All of it has run on one computer at a time, and it is not part of the live site. The [design notes](engine/DESIGN.md) say what was chosen, what was rejected and what each choice costs.

## Verification

```sh
uv run pytest -q
uv run ruff check .
node --test tests/browser/*.test.js
uv run python -m scripts.verify_policy_study web --repeat
uv run python -m scripts.policy_timing docs/results/policy-repeat-collection.json
uv run python -m scripts.benchmark_fanout
make smoke   # local Compose stack required, starts its own consumer and API
```

For the database migration and rollup test, set `FLUX_TEST_DATABASE_URL` to a disposable PostgreSQL database. CI also checks the two-file fixture, browser interactions, 100 local WebSocket connections, snapshot deduplication and both crash boundaries. It builds the synthetic HTML report as an artifact. [Recovery testing](docs/RECOVERY.md) requires disposable Kafka and PostgreSQL instances.

### Deployment configuration

The [production Compose file](docker-compose.prod.yaml) exposes Caddy and keeps data services private. It separates the candle, quote and indicator workers. Read [operations and rollback](docs/OPERATIONS.md) before using it. Configure [production variables](.env.production.example) separately from [development defaults](.env.example). The production targets are `make prod-up`, `make prod-logs`, `make prod-smoke` and `make prod-down`.

Built by [Owen Fisher](https://github.com/obro79) · [MIT](LICENSE)
