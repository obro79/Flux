# The live Kafka run

[Pipeline](https://flux-markets.vercel.app/pipeline.html) opens with a dated recording, which uses no sandbox time. **Start live run** starts or joins a shared three-minute session. Joining keeps the original deadline, and leaving does not cancel the run for others. The four venue feeds subscribe to 12 USD pairs each, 48 configured markets. A quiet market may produce no trades in a short session.

## What a run is

Each session restores a dependency and code snapshot into a disposable Vercel Sandbox VM. It starts a fresh Apache Kafka 4.2.2 broker, PostgreSQL, Redis, FastAPI, the exchange adapters and three consumer processes (candles, quotes, indicators). The snapshot is older than this repository's newest code: its candles do not say yet whether they are complete. No trades, offsets or database contents carry over. The single broker has one partition and one replica. The indicator engine uses the Python implementation, and the [Rust benchmarks](INDICATORS.md#optional-rust-acceleration) were measured separately.

## Isolation

All listeners bind to loopback and no guest port is public. During a run, outbound connections are allowed only to the four exchange WebSocket hosts. The browser sends one fixed request, an empty same-origin POST to `/api/pipeline` with `X-Flux-Run: watch`. It cannot choose the image, workload, destination, query, file or VM. The handler reads only the fixed status file and never returns credentials, raw metrics, logs or exception bodies. The server is authorized through project OIDC, and the guest needs no token.

## Reading the numbers

| Field | Meaning |
| --- | --- |
| Exchange and broker counters | Records acknowledged by Kafka since start. A record can hold several trades. |
| Batches and trades | Records consumed and trades accepted by one group. Never add the three trade counts together. |
| Lag | Kafka end offset minus the group's fetched position. The chart sums it only when all three groups report. |
| Held offsets | Processed positions not yet committed. A candle worker can have zero fetch lag while a minute is open. |
| Writes | Redis key writes, or PostgreSQL candle writes. Idempotent retries can count. |
| p95 | Approximate, interpolated from each worker's cumulative successful batch histogram. Includes flush and commit, excludes polling. |

Samples are taken every two seconds with independent checks, so one can straddle a write. Missing values show as dashes. The first candle can cover only part of a minute, and a run can end before open minutes flush.

## Public verification with 48 configured markets

On December 18, 2026 UTC, signed-out desktop and phone browsers joined one session. The [downloaded CSV](results/public-pipeline-48.csv) covers the first 22 seconds of measurements, including startup. Its last row shows 168 acknowledged batches and 305 accepted trades per group. Redis showed 21 markets with trades, PostgreSQL had acknowledged 16 candle writes and the dashboard showed a closed ADA/USD candle from Bitstamp. These are point-in-time checks.

![Shared live session showing 305 trades per group and a closed ADA/USD candle](pipeline-48.png)

## Earlier run with 12 markets

In the [last public sample](results/kafka-live.json) of one session, four exchanges had published 1,781 batches. All three workers had accepted 3,642 trades with zero fetch lag at that instant. Redis held all 12 prices, PostgreSQL had acknowledged 23 candle writes and the candle group still held 556 offsets for unfinished work. Vercel reported 44.166 active CPU seconds. This is one market window and does not establish peak capacity, sustained latency or uptime.

## Usage limits and cost

Each run has two vCPUs, 4 GB and a 180-second VM timeout. New starts pause at 16 sessions per UTC day or 450 reported active CPU seconds for that day's demo sessions, whichever comes first. The CPU limit is an admission check, so the last run can exceed it. It relies on retained session metadata and excludes snapshot builds and other project usage. Same-origin checks prevent casual cross-site launches but cannot authenticate a visitor or stop a scripted client from using the day's allowance. The [Vercel Hobby quotas](https://vercel.com/docs/sandbox/pricing) apply to the account. Review costs and limits before changing plans.

## Snapshot

The snapshot is a private Vercel project resource with no scheduled expiry. Build one only when authorized, with the project's short-lived development OIDC credentials in an environment file kept **outside** all build and source trees. Keep the last working snapshot for rollback and track its storage.

```sh
npm ci --prefix web --ignore-scripts
node --env-file="$FLUX_PRIVATE_ENV" scripts/prepare_observatory.mjs
```

Then pin the new ID in `web/api/pipeline.mjs` and `tests/browser/pipeline-api.test.js`.

## Tests

```sh
uv run pytest -q tests/test_observatory*.py tests/test_build_site.py
node --test tests/browser/pipeline-*.test.js
```

The normal local preview never starts cloud compute. The optional `tests/browser/pipeline-live.cjs` check starts or joins a real session and uses part of the daily allowance. It needs a preview served with `FLUX_PREVIEW_SANDBOX=1` and the private environment file, built into a separate directory from the production bundle.
