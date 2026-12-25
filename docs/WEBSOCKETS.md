# WebSocket prices

In the [recorded run](results/websocket.json), all 1,000 local clients received the same price update. One poller served them. It made 9 Redis reads in 0.50 seconds with 1 client and 10 reads in 0.52 seconds with 1,000. It took 86.2 ms from the start of the write until every client had received the update and closed. Scope: loopback, one process, one market, no Kafka, no internet. The file does not record the machine. This is not a capacity or latency figure.

## Endpoints and frames

```sh
websocat 'ws://127.0.0.1:8000/crypto/BTC-USD?exchange=coinbase'
websocat 'ws://127.0.0.1:8000/indicators/BTC-USD?exchange=coinbase'
```

Each connection covers one market. `GET /markets` lists the choices, and the default exchange is `coinbase`. Frames are JSON text.

```json
{"price": 100.5, "last_size": 0.2, "sma_5": 100.1, "rsi_14": 55.0, "ema_12": 100.3}
```

The indicators endpoint sends up to [ten fields](INDICATORS.md), without price and size. Missing values are omitted, so an empty market yields `{}`. Price and indicators come from separate consumers and may reflect different trades.

- Each API process runs one poller per active market for both routes. It reads all twelve keys in one Redis MGET and sleeps 50 ms between reads.
- A slow client keeps only the newest value: each subscriber queues at most one snapshot. Socket and client buffers can still add latency.
- **Frames carry no trade time or sequence number**, so a client cannot tell that a price is stale. An unchanged snapshot is sent again. There is no replay.

| Close code | Client action |
| --- | --- |
| 1008 | Check the exchange and product against `/markets`. |
| 1011 | A snapshot failed, including a Redis read timeout. Retry with backoff and jitter. |
| 1001 | The server is shutting down. Reconnect later. |

## Run the check

Start a disposable Redis on loopback, then run from the repository root on macOS or Linux with dependencies installed.

```sh
uv run python -m scripts.websocket_smoke --clients 1000 \
  --redis-url redis://127.0.0.1:6379 \
  --database-url postgresql://postgres:postgres@127.0.0.1:5432/postgres
```

The [script](../scripts/websocket_smoke.py) starts the real app with Uvicorn on an ephemeral loopback port and never opens a database connection. It writes a temporary demo price, waits for every client to see an update, waits for zero subscribers and pollers, and prints JSON. It exits nonzero on failure.

For a stalled subscriber without any infrastructure, run `uv run python -m scripts.benchmark_fanout`. It uses a fake Redis and simulated clients.

## Readiness check

With disposable Redis and PostgreSQL running and the candle schema initialized:

```sh
uv run python -m scripts.readiness_smoke \
  --redis-url redis://127.0.0.1:6379 \
  --database-url postgresql://postgres:postgres@127.0.0.1:5432/postgres
```

In the [recorded run](results/readiness.json), `/health` stayed 200 while `/ready` went 200, 503, 200, 503, 200 as one store at a time was made unreachable and restored. Each 503 named the affected dependency. The check points the app's client at a closed loopback port. It does not stop a service or test reconnection after a restart.
