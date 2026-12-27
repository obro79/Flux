# Exchange feeds

The ingestion service opens one public spot WebSocket per venue. None requires a key. Each adapter subscribes to 12 USD pairs: BTC, ETH, SOL, XRP, DOGE, ADA, LINK, AVAX, LTC, SUI, XLM and DOT. The optional synthetic `demo` publisher runs separately.

| Exchange ID | Subscription | Trade time | Stored `side` |
| --- | --- | --- | --- |
| `coinbase` | `market_trades` and `heartbeats` | RFC 3339 `time` | Maker |
| `kraken` | v2 `trade`, no snapshot | RFC 3339 `timestamp` on each trade | Taker |
| `bitstamp` | One channel per pair, e.g. `live_trades_btcusd` | Unix `microtimestamp` in microseconds | Trade type 0 means buy, 1 means sell |
| `bitfinex` | v2 `trades` per pair, e.g. `tBTCUSD` and `tDOGE:USD` | Unix `MTS` in milliseconds | Positive amount means taker buy, negative means taker sell |

The Kafka record keeps the venue's side. `Trade.taker_side` reverses Coinbase and passes through the others. This assumes Bitstamp's trade direction is the aggressor. Python datetimes stop at microseconds. Candles use each trade's own time.

Bitfinex assigns new numeric channel IDs on each connection, so the adapter rebuilds the mapping. It publishes executions (`te`) and ignores the matching updates (`tu`).

## Capture to CSV

Run from the repository root with dependencies installed. No keys or running services are needed. Capture needs internet access. Replay works offline.

```bash
uv run python -m scripts.capture --seconds 60 --output trades.csv
uv run python -m scripts.replay_csv trades.csv --output candles.csv --rejects rejects.csv
```

Pass `--exchange coinbase --exchange kraken` to restrict the venues. The 60 seconds include connection setup and retries. Existing files are never overwritten. The stderr summary shows rows per market and errors per venue. A zero can mean a quiet market or an unavailable feed. Exit status 0 means at least one trade was captured, even if some venues failed. 1 means header only, 2 an argument or file error, and 130 Ctrl-C with partial data kept.

**Clock adjustment.** `time` is the exchange event time. `received_at` is the later of `time` and the local receipt time, so it is never before `time`. The `clock_adjustments` count shows the affected rows. Do not read transport latency from these columns. See a [recorded capture](results/capture.json).

## Disconnects

- There is **no historical backfill**. Trades missed during a gap are lost. So are trades from just before it that were still on their way, and therefore the candle worker also marks the minute before, unless it was [settled](ARCHITECTURE.md#what-the-exchanges-own-feed-says) by then.
- Snapshot history is skipped, including at startup.
- A disconnect or rejected subscription retries after 1 to 60 seconds with exponential backoff.
- Bitstamp uses WebSocket ping/pong to detect a dead connection. The others expect a frame within 30 seconds.
- Each adapter sends without waiting for each acknowledgment, with at most 1,000 messages unconfirmed. At the limit it stops reading, so a long broker outage can stall the feed.
- Messages keep their order, also when a send is tried again. A send that fails for good ends the connection and is logged as an error.
- A reconnect first waits until Kafka has everything that was received. A stopping process waits up to 5 seconds and logs how many messages it gave up.
- Producer idempotence covers retries within one producer session. Retransmission, restarts and gaps can still cause duplicates or missed trades.

## What the topic says about each feed

Two small records go into `market_trades` between the trades, once for every partition. The models are in [models.py](../services/market_data/models.py).

| Record | Meaning |
| --- | --- |
| `watermark` | Every trade the exchange sent on this connection up to `through` comes before this record. About one a second, also in a quiet market. |
| `connection_lost` | Trades sent between `start` and `end` may be missing. `start` is the last watermark, or empty when the process has just started and does not know. Written when the connection is lost, at each failed try, and when the next connection is complete. |

**A watermark is not taken from the clock.** When Flux is behind, trades wait unread in the socket, and a dead connection looks like a quiet market. So the adapter sends the exchange a ping. The answer comes after everything the exchange sent before it. When all of that is confirmed by Kafka, the time of the ping becomes the watermark.

- A connection counts as complete when the exchange has confirmed all 12 subscriptions. If one is still missing after 30 seconds, that is logged as an error and the feed counts as complete without it. If it is confirmed after all, that is a gap for the whole exchange, because its trades then begin in the middle of a minute.
- Bitfinex sends nothing useful during its maintenance, so that is a gap too.
- If the clock here is set by more than a second while the process runs, that is written as a lost connection from one minute before the last watermark to the new time. After a clock was set back there are no watermarks until it has passed the last one.
- The same is written when the topic gets more partitions while the process runs, because some markets then move to another one. It then reaches at least to the newest trade sent, also if our clock is behind.
- **`through` is the time here, not a trade time.** An exchange needs a moment to publish a trade, and one that answers pings at its edge can hide a delay behind it. Allow a grace period.
- A trade that arrived but could not be read is not in the topic. It is counted in `ingestion_rejected_trades_total` or `ingestion_invalid_frames_total`, and does not make a gap.
- The ping needs no new permission: the WebSocket library already sent one every 20 seconds. One a second has not been tried on the live exchanges yet.

## Diagnosing a stalled feed

Open **Pipeline Overview** in Grafana. Ingestion serves these per-exchange metrics on port 8001. Timestamps are Unix seconds, and zero means nothing observed or no send in progress.

| Metric | Meaning |
| --- | --- |
| `ingestion_ws_connected` | 1 while the socket is open. It does not confirm that every product was accepted. |
| `ingestion_last_frame_timestamp_seconds` | Last application frame, including heartbeats and malformed frames. Ping/pong excluded. |
| `ingestion_last_ack_timestamp_seconds` | Last successful Kafka acknowledgment. |
| `ingestion_publish_started_timestamp_seconds` | Start of the oldest send that is not confirmed. Zero when none. |
| `ingestion_publish_wait_seconds` | Histogram of the time from each send to its confirmation or failure. A pending send is not in it yet. |
| `ingestion_watermark_timestamp_seconds` | The last watermark. Zero until the first. |

[Alerts](../monitoring/alerts.yml): **IngestionDown** (scrape failing for a minute), **KafkaPublishStalled** (a send older than 60 seconds, for 30 seconds: check the broker) and **FeedDisconnected** (socket down for two minutes: check subscription errors, and Kafka startup if several venues are down). An old frame or acknowledgment alone raises no alert, because a market can simply be quiet.

## Coverage across 48 markets

Two separate checks on December 18, 2026, each over 12 USD pairs on four exchanges. Counts by asset are in [results/markets-48.json](results/markets-48.json).

| Venue | Trade acks | Depth acks | Valid books | Pairs with trades | Trade callbacks | Pairs with Redis prices | Kafka batches |
|---|---:|---:|---:|---:|---:|---:|---:|
| Coinbase | 12 | 12 | 12 | 10 | 514 | 12 | 1,568 |
| Kraken | 12 | 12 | 12 | 8 | 66 | 9 | 162 |
| Bitstamp | 12 | 12 | 12 | 7 | 40 | 9 | 139 |
| Bitfinex | 12 | 12 | 12 | 3 | 4 | 7 | 46 |
| **Total** | **48** | **48** | **48** | **28** | **624** | **37** | **1,915** |

- **Public check** (first five columns), 04:34:28 to 04:35:03 UTC, 35 seconds. A [Node probe](../tests/browser/coverage-live.cjs) ran the **browser** feed adapters, not the Python ingestion service. A valid book had bids and asks, best bid below best ask. A zero means no trade arrived in that window. Callbacks are counted before deduplication.
- **Private Kafka run** (last two columns), 04:33:39 to 04:36:31 UTC, 172 seconds including startup, on an isolated stack. A Redis price shows downstream activity, not subscription acknowledgment or a complete trade stream.

Both are short observations. They do not estimate capacity or describe the public deployment today.

## References

- [Coinbase market trades](https://docs.cdp.coinbase.com/api-reference/advanced-trade-api/websocket/market-trades.md)
- [Kraken WebSocket v2 trades](https://docs.kraken.com/exchange/api-reference/spot-websocket-v2/trade)
- [Bitstamp WebSocket v2](https://www.bitstamp.net/websocket/v2/) and [market list](https://www.bitstamp.net/api/v2/markets/)
- [Bitfinex public trades](https://docs.bitfinex.com/reference/ws-public-trades) and [connection events](https://docs.bitfinex.com/docs/ws-general)
