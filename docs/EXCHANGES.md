# Exchange feeds

The ingestion service opens one public spot WebSocket per venue. None requires a key. Each adapter subscribes to 12 USD pairs covering BTC, ETH, SOL, XRP, DOGE, ADA, LINK, AVAX, LTC, SUI, XLM and DOT. The four adapters target 48 venue and pair combinations. The number that trade during a capture depends on activity and feed availability. The optional synthetic `demo` publisher runs separately.

| Exchange ID | Subscription | Trade time | Stored `side` |
| --- | --- | --- | --- |
| `coinbase` | `market_trades` and `heartbeats` | RFC 3339 `time` | Maker |
| `kraken` | v2 `trade`, no snapshot | RFC 3339 `timestamp` on each trade | Taker |
| `bitstamp` | One channel per pair, e.g. `live_trades_btcusd` | Unix `microtimestamp` in microseconds | Trade type 0 means buy, 1 means sell |
| `bitfinex` | v2 `trades` per pair, e.g. `tBTCUSD` and `tDOGE:USD` | Unix `MTS` in milliseconds | Positive amount means taker buy, negative means taker sell |

The Kafka record keeps the venue's side. Python callers can read `Trade.taker_side`, which reverses Coinbase and passes through the other venues. This assumes Bitstamp's trade direction represents the aggressor. Python datetime precision is microseconds. The candle engine uses each trade's own time.

## Capture a replay CSV

Run from the repository root with the project dependencies installed. These commands require no API keys or running services. Capture needs internet access, while replay works offline.

```bash
uv run python -m scripts.capture --seconds 60 --output trades.csv
uv run python -m scripts.replay_csv trades.csv --output candles.csv --rejects rejects.csv
```

Capture opens one connection per venue. Pass `--exchange coinbase --exchange kraken` to restrict the set. The default 60 seconds includes connection setup and retries. Only live updates are written, in local processing order. Each frame gets a UTC receipt time immediately after it is read. The CSV preserves the exchange event time in `time` and stores the later of that time and local receipt in `received_at`. This prevents negative delays when an exchange clock runs ahead. The `clock_adjustments` count tells you how many rows were affected.

The stderr summary shows each market's row count and each venue's connection errors. A zero can mean a quiet market or an unavailable feed. Exit status 0 means at least one trade was captured, even if some venues were unreachable. Status 1 means only the header was written. Status 2 indicates an argument or file error. Existing files are never overwritten. Ctrl-C retains partial data and exits with status 130.

## Delivery and recovery

Ingestion groups updates by product in arrival order. Each acknowledged Kafka record uses a UTF-8 key such as `bitstamp:ETH-USD`. Snapshot history is skipped, including at startup. Bitfinex assigns numeric channel IDs on each connection. The adapter rebuilds this mapping on reconnect, publishes executions (`te`) once per received execution frame and ignores the corresponding updates (`tu`).

A disconnect or rejected subscription triggers a retry after 1–60 seconds with exponential backoff. Bitfinex maintenance pauses execution handling until the server requests resubscription or the connection drops. Bitstamp uses WebSocket ping/pong to detect a broken connection during quiet periods. The other adapters expect regular heartbeat or data frames within 30 seconds.

The adapters start concurrently. If another adapter creates a missing topic first, startup continues. Other topic creation errors enter the reconnect loop. Each adapter waits for Kafka to acknowledge its current batch before reading another frame. During a broker outage, the idempotent producer can keep retrying internally and stall that feed until the send succeeds or raises an error. The reconnect loop handles errors that reach the adapter.

There is no historical backfill after a disconnect. Kafka producer idempotence covers retries within a producer session. Exchange retransmission, process restarts and connection gaps can still cause duplicates or missed trades.

## Diagnosing a stalled feed

Open **Pipeline Overview** in Grafana. The ingestion endpoint on port 8001 exposes these per-exchange signals. Each timestamp is Unix seconds on the ingestion host. A zero means no observation yet or no send in progress. The dashboard hides zero timestamps when computing ages.

| Metric | What to check |
| --- | --- |
| `ingestion_ws_connected` | 1 while the socket is open after subscription requests were sent. This does not confirm that every product was accepted. |
| `ingestion_last_frame_timestamp_seconds` | Last application frame the adapter read, including heartbeats, control messages and malformed frames. Transport ping/pong is excluded. |
| `ingestion_last_ack_timestamp_seconds` | Last successful Kafka acknowledgment. Failure and cancellation leave it unchanged. |
| `ingestion_publish_started_timestamp_seconds` | Start of the single pending send for that exchange. Resets to zero on completion, error or cancellation. |
| `ingestion_publish_wait_seconds` | Histogram of completed send attempts, including failures and cancellations. A send still waiting has no duration sample yet. |

1. **IngestionDown** means Prometheus has failed to scrape ingestion for one minute. Check the process, port 8001 and the Prometheus target first.
2. **KafkaPublishStalled** means a send age above 60 seconds has persisted for 30 seconds. Compare pending ages across venues, check broker health, topic leaders, producer logs and network connectivity from ingestion. A blocked adapter cannot read the next frame. Confirm recovery when pending age clears and acknowledgments resume as trades arrive.
3. **FeedDisconnected** means a socket has been down for two minutes. For a single venue check subscription errors and exchange maintenance. For several venues check Kafka topic setup and producer startup, then outbound connectivity. Check **Feed Issues** for reconnects or rejected data.
4. A growing acknowledgment age alone can mean a quiet market. If frames are arriving but there are no acknowledgments or pending sends, inspect subscription responses and rejected trades. Bitstamp can also have long gaps between frames. Neither age alone triggers an alert.

## References and checks

- [Coinbase Advanced Trade market trades schema](https://docs.cdp.coinbase.com/api-reference/advanced-trade-api/websocket/market-trades.md)
- [Kraken spot WebSocket v2 trades](https://docs.kraken.com/exchange/api-reference/spot-websocket-v2/trade)
- [Bitstamp WebSocket v2](https://www.bitstamp.net/websocket/v2/), [market list](https://www.bitstamp.net/api/v2/markets/) and [SOL/USD listing](https://blog.bitstamp.net/post/were-listing-pepe-and-relisting-sol-in-the-usa/)
- [Bitfinex public trades](https://docs.bitfinex.com/reference/ws-public-trades), [connection and maintenance events](https://docs.bitfinex.com/docs/ws-general) and [spot pairs](https://api-pub.bitfinex.com/v2/conf/pub:list:pair:exchange)

Run the adapter tests offline with `uv run pytest -q tests/test_exchange_normalizers.py tests/test_ingestion.py tests/test_additional_exchanges.py`. The fixtures test parsing and Kafka publication with fake clients. Actual feed availability depends on the network, venue and region.
