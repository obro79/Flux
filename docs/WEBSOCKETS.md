# Live market snapshots

Choose a product and exchange from `GET /markets`. The default exchange is `coinbase`.
Each connection subscribes to one market.

```sh
websocat 'ws://127.0.0.1:8000/crypto/BTC-USD?exchange=coinbase'
websocat 'ws://127.0.0.1:8000/indicators/BTC-USD?exchange=coinbase'
```

Both endpoints send JSON text frames. An example full snapshot looks like this.

```json
{"price": 100.5, "last_size": 0.2, "sma_5": 100.1, "rsi_14": 55.0, "ema_12": 100.3}
```

The indicators endpoint sends up to [ten fields](INDICATORS.md), omitting price and size. Missing values
are omitted, so an empty market yields `{}`. An unchanged snapshot can repeat.
Raw data and indicators arrive from separate consumers and may reflect different
trades. These frames have no trade sequence or replay guarantee.

Each API process runs one poller per active exchange and product across both
routes. It reads all twelve keys in one Redis MGET and sleeps 50 ms between reads.
The consumer and API share `services/market_data/indicator_catalog.py`. Each subscriber holds at most one queued snapshot. A newer
snapshot replaces a pending one if sending stalls. Socket and client buffers
can add latency. The last disconnect cancels the poller.

| Close code | Client action |
| --- | --- |
| 1008 | Check the exchange and product against `/markets` before retrying. |
| 1011 | A snapshot failed, including a Redis read timeout. Retry with backoff and jitter. |
| 1001 | The server is shutting down. Reconnect when available. |

## Reproduce the live check

Start a disposable Redis instance on loopback. The defaults below
use the development Compose ports and credentials. Run from the repository root
on macOS or Linux with dependencies installed.

```sh
uv run python -m scripts.websocket_smoke --clients 100 \
  --redis-url redis://127.0.0.1:6379 \
  --database-url postgresql://postgres:postgres@127.0.0.1:5432/postgres
```

The script spawns a Uvicorn process on an ephemeral loopback port with the real
FastAPI lifespan. The API creates a lazy read-only PostgreSQL pool. WebSocket
traffic uses Redis alone, so this check never opens a database connection. It creates
one random demo price key with a two-minute TTL and deletes it on exit. Use
literal `127.0.0.1` and simple URLs without connection overrides.

1. A client receives an initial price of 100. The script samples API metrics for
   roughly half a second, then repeats at the requested number of connected clients.
2. It writes 101 to the price key. Each client must see that update before closing.
3. It waits for zero subscribers and pollers, prints JSON and shuts down the API.
   A failed check exits nonzero.

Each entry in `windows` should show one poller and roughly ten reads in half a
second. Read counts come from the delta of `flux_ws_polls_total`, which counts
MGET attempts. `after_disconnect` contains cumulative counters and final gauges.
The script requires zero poll errors. `update_through_client_close_ms` includes
the Redis write, scheduling, delivery and all client close handshakes.

This check covers a single market on one host. It bypasses Kafka and the feed
consumers. It does not establish maximum throughput or internet latency. To
exercise a stalled subscriber deterministically without infrastructure, run
`uv run python -m scripts.benchmark_fanout`. That check uses a counting Redis
fake and simulated subscribers.

## Check API dependencies and recovery

To check the storage dependencies separately, start both disposable services
and initialize the PostgreSQL candle schema with the normal setup. Run this
from the repository root.

```sh
uv run python -m scripts.readiness_smoke \
  --redis-url redis://127.0.0.1:6379 \
  --database-url postgresql://postgres:postgres@127.0.0.1:5432/postgres
```

This runs the FastAPI app in process for one lifespan. It issues ASGI requests
to `/health` and `/ready` with real clients, temporarily pointing one readiness
client at a reserved, non-listening loopback port. After each simulated outage
it restores the original client and waits for the readiness cache to expire.
The JSON should show five liveness responses of 200 and readiness responses
of 200, 503, 200, 503 and 200. Each 503 must identify only the affected dependency.

This checks the API's response to connection refusal. It leaves both services
running, writes no data and does not test reconnection of a broken pool or a
service restart.
