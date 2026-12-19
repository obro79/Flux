# Live Kafka dashboard

[Pipeline](https://flux-markets.vercel.app/pipeline.html) opens with a dated sample from a recorded run.
The preview may use a newer recording than the verification run below. Viewing it uses no sandbox time. Choose **Start live run** to start or join a shared
three-minute session. Joining keeps the original deadline. Leaving closes your stream
without cancelling the run for other viewers.

Each of the four venue feeds subscribes to 12 USD pairs, for 48 configured markets.
The assets are BTC, ETH, SOL, XRP, DOGE, ADA, LINK, AVAX, LTC, SUI, XLM and DOT.
A quiet market may produce no trades during a short session.

The public [Markets](TERMINAL.md) terminal has separate direct exchange connections.
It stays available when a demo ends. The [crash test](RECOVERY.md) is a recorded experiment.

## Inspect a run

Select any exchange, group or store in the diagram to inspect its role and counters. Point at a chart or use the arrow keys to compare the publish rate and lag at the same UTC timestamp. Missing samples leave a gap. Filter the Redis table by asset and select a product to open that market in the terminal.

The **CSV** button downloads the samples received by this tab. The first column holds UTC timestamps. The following columns contain the cumulative batch count for each venue and the cumulative accepted trades and current lag for each group. Missing values stay blank. A viewer who joins late sees existing cumulative totals and can only download the portion they observed. Starting another session replaces the samples.

The dated preview comes from the [48-market validation](MARKET-COVERAGE.md). It contains the final frame and 50 preceding chart samples. Its 37 Redis prices cover markets with trades observed during that window.

## Data path

```mermaid
flowchart LR
  A[Coinbase, Kraken, Bitstamp, Bitfinex] -->|WebSockets| I[Python adapters]
  subgraph VM[Disposable private sandbox]
    I -->|market_trades| K[Apache Kafka 4.2.2]
    K --> C[Candle builder]
    K --> Q[Quote worker]
    K --> T[Indicator engine]
    C --> P[(PostgreSQL)]
    Q --> R[(Redis)]
    T --> R
    P --> F[FastAPI readiness]
    R --> F
    F --> S[Read-only sampler]
    I -. metrics .-> S
    C -. metrics .-> S
    Q -. metrics .-> S
    T -. metrics .-> S
    R -->|MGET| S
    P -->|latest closed candle| S
  end
  S -->|atomic JSON file| N[Vercel Node function]
  N -->|NDJSON| B[Browser]
```

The session restores the project's dependency and code snapshot. It starts a fresh KRaft
broker, databases, API, exchange adapters and three consumer processes. Each group reads
the same topic independently. No trades, offsets or database contents carry over. This
single broker has one partition and one replica. The indicator engine uses the Python
implementation. The [Rust benchmarks](BENCHMARK.md) were measured separately.

All listeners bind to loopback. No guest port is public. Only the four exchange WebSocket
hosts are allowed for outbound connections during a run. The browser sends an empty,
same-origin POST to `/api/pipeline` with `X-Flux-Run: watch`. It can't choose the image,
workload, destination, query, file or VM. The handler reads only the fixed status file and
never returns credentials, raw metrics, logs, or exception bodies. The provider authorizes
the server through project OIDC. The guest needs no token.

## Reading the numbers

| Field | Meaning |
| --- | --- |
| Exchange and broker counters | Records acknowledged by Kafka since start. A record can contain multiple trades. The chart measures the change per second between valid samples. |
| Batches and trades | Records consumed and trades accepted by one group. Never add the three trade counts together. |
| Lag | Kafka end offset minus the group's fetched position, sampled by each worker. The chart sums available group lags only when all three are present. |
| Held offsets | Processed positions that Kafka hasn't acknowledged as committed. A candle worker can have zero fetch lag while a minute is still open. |
| Writes | Redis key writes for quotes and indicators, PostgreSQL candle writes for the candle builder. Idempotent retries can count as writes. |
| p95 | Approximate 95th percentile interpolated from each worker's cumulative successful batch histogram, in milliseconds. Includes flush and commit time and excludes polling. |
| Outputs | The newest available prices and indicators in Redis and one latest PostgreSQL minute candle across the markets. Equal candle timestamps use venue then product as a tie-breaker. |

The sampler probes every two seconds. Checks run independently, so a sample can straddle
a Kafka acknowledgement or database write. Readiness comes from FastAPI's actual
`/ready` dependency checks. Missing measurements appear as dashes. These prices are
observations, with no guarantee that the most recent trade on a quiet market was recent.
The first candle can cover only part of a minute. A close requires subsequent event time
past the grace period. A run can end before open minutes flush.

## Public verification with 48 configured markets

On December 18, 2026 UTC, signed-out desktop and phone browsers joined one live session. The phone left, reopened the recording and the desktop continued receiving samples. The [downloaded CSV](results/public-pipeline-48.csv) covers the first 22 seconds of measurements, including startup. The last row shows **168 acknowledged batches and 305 accepted trades per group**. Redis showed 21 markets with trades. PostgreSQL had acknowledged 16 candle writes and the dashboard showed a closed ADA/USD candle from Bitstamp.

![Shared live session showing 305 trades per group and a closed ADA/USD candle](pipeline-48.png)

The public quote endpoint also returned two-sided prices for all 48 markets. Five-minute history returned 240 bars each for DOGE on Coinbase, XLM on Kraken, SUI on Bitstamp and LINK on Bitfinex. These are point-in-time checks. The REST snapshot and the Kafka session cover different time windows.

## Public verification run with the original 12 markets

In the [last public sample](results/kafka-live.json) before one session ended, four exchanges
had published 1,781 batches. All three workers had each accepted 3,642 trades with zero
fetch lag at that instant. Redis held all 12 market prices. PostgreSQL had acknowledged
23 candle writes. The candle group still held 556 offsets for unfinished work.

The stream emitted its end event and Vercel reported the sandbox stopped after using
44.166 active CPU seconds. These counts describe a single market window. They vary
with trade activity and do not establish peak capacity, sustained latency or uptime.

![Live Flux pipeline showing a Kafka run in progress, consumer groups, Redis and a closed candle](pipeline.png)

## Usage controls

The Node handler lists today's named sessions and joins a live one first. The first three
minutes of a UTC day also check the previous day. Concurrent starts claim the same next
name. Joining does not resume stopped VMs or extend their lifetime. The provider enforces
a 180-second VM timeout. Two vCPUs and 4 GB are allocated per run. A function can stream
for up to 210 seconds, with earlier termination on stale telemetry or disconnect.

New starts pause at **16 sessions per UTC day** or **450 reported active CPU seconds**
for that day's named demo sessions, whichever comes first. The CPU check is an admission
threshold. The last run can take the total over it. It relies on retained session metadata
and excludes snapshot builds, other projects and other project usage. Same-origin checks
prevent casual cross-site launches, but cannot authenticate a public visitor or prevent
a scripted client from using the day's allowance. The [Vercel Hobby quotas](https://vercel.com/docs/sandbox/pricing)
apply to the account. The deployment uses no paid integrations. Review costs and limits
before changing plans. If the demo is unavailable, the recording and the Markets terminal
are independent of sandbox capacity.

## Reproduce or rotate the snapshot

The runtime snapshot is a private Vercel project resource. A source ZIP cannot grant
access to it. Use the intended project and its short-lived development OIDC credentials
only for an authorized build. Install Node 24, uv and the Vercel CLI. From the repo root,
with a private project-specific environment file **outside** all build and source trees,
run the following commands.

```sh
npm ci --prefix web --ignore-scripts
node --env-file="$FLUX_PRIVATE_ENV" scripts/prepare_observatory.mjs
```

The builder uses the Ubuntu sandbox image, installs the distribution's Java 21,
PostgreSQL and Redis packages, checks the Kafka archive's SHA-512 and installs Python
packages from a hash-checked export of `uv.lock`. OS package versions can change.
It copies Python service files, excluding Replay and caches, without starting a live
session. The snapshot has no scheduled expiry. Keep the last working snapshot for a
rollback. Track snapshot storage and retire superseded images separately after validation.

Pin the new ID in `web/api/pipeline.mjs` and its test in `tests/browser/pipeline-api.test.js`.
A browser-only change doesn't require rebuilding the VM. The [site builder](TERMINAL.md#build-and-test)
assembles the deployment directory. Publish only that directory.

## Verification

```sh
uv run pytest -q tests/test_observatory*.py tests/test_build_site.py
node --test tests/browser/pipeline-*.test.js
```

The normal local site preview never starts cloud compute. For an explicit cloud preview,
build into a fresh directory, install its dependencies there and serve it on loopback.
Keep this preview separate from the clean production bundle. The optional test below
uses Chrome and the Playwright setup in [Terminal](TERMINAL.md#build-and-test). It
starts or joins a real session and consumes part of the daily allowance.

```sh
target="$(mktemp -d)"
uv run python -m scripts.build_site --output "$target"
npm ci --prefix "$target" --ignore-scripts
FLUX_PREVIEW_SANDBOX=1 node --env-file="$FLUX_PRIVATE_ENV" scripts/serve_site.mjs "$target" 4173
# In a second shell
node tests/browser/pipeline-live.cjs http://127.0.0.1:4173/
```

The browser check opens desktop and mobile viewers, requires real consumer activity,
checks that one viewer leaving doesn't interrupt the other, waits for a stored candle,
and follows the recorded crash-test link back to the live view. For a public verification,
pass the exact deployment URL. A nearly finished shared run can expire before the test
sees its first candle.
