# Flux architecture

Flux batches exchange updates by market and publishes them to Kafka. Three Kafka groups then build different views of the same stream. The critical recovery rule is that **the candle group keeps the earliest offset needed to rebuild every open minute**.

## Data flow

```mermaid
flowchart LR
    subgraph Sources
        F[Coinbase, Kraken, Bitstamp, Bitfinex]
        D[Demo publisher]
    end
    F -->|WebSocket frames| I[Ingestion]
    I -->|Keyed updates| K[[market_trades]]
    D -->|Synthetic trades| K
    subgraph Consumer["Independent consumer groups"]
        C[candle_builder]
        R[raw_consumer]
        E[indicator_engine]
    end
    K -->|Trades| C
    K -->|Trades| R
    K -->|Trades| E
    Consumer -. Malformed records .-> Q[[market_trades.dlq]]
    C -->|Sealed minutes| P[(PostgreSQL)]
    R -->|Last price and size| S[(Redis)]
    E -->|Ten indicators| S
    P -->|Candle history| A[FastAPI]
    S -->|Live snapshots| A
    classDef external fill:#f8fafc,stroke:#64748b,color:#0f172a
    classDef app fill:#eef2ff,stroke:#4f46e5,color:#111827
    classDef store fill:#ecfdf5,stroke:#059669,color:#111827
    classDef queue fill:#fff7ed,stroke:#c2410c,color:#111827
    class F,D external
    class I,C,R,E,A app
    class P,S store
    class K,Q queue
```

Each group maintains its own offsets. The [consumer entry point](../services/consumer/main.py) can run all three in one local process, or a single role. [Production Compose](../docker-compose.prod.yaml) gives each role a separate process and restart policy. The candle worker requires PostgreSQL. The quote and indicator workers require Redis and can restart independently. PostgreSQL candle writes run in a worker thread.

## From the exchange to Kafka

[Adapters](../services/ingestion/exchanges/base.py) reconnect and resubscribe after socket or Kafka errors and after 30 seconds without a frame on feeds with regular traffic. Bitstamp relies on ping and pong instead. See [exchange conventions](EXCHANGES.md). Retry delays double from one second up to 60 seconds. A feed outage can leave a gap. Flux skips subscription snapshots and has no historical backfill.

The Coinbase and Kraken [normalizers](../services/ingestion/exchanges/normalizers.py) translate venue fields, count rejected trades and keep valid siblings. The publisher groups updates by product, uses the UTF-8 key `exchange:product_id` and waits for Kafka acknowledgement with producer idempotence enabled.

| [Wire model](../services/market_data/models.py) | Contract |
|---|---|
| `MarketTradeMessage` | JSON with channel `market_trades`, exchange, timezone-aware timestamp and nonempty events |
| `Event` | Type `update` or `snapshot` and one or more trades |
| `Trade` | Matching exchange, trade ID, product ID, positive finite price and size, venue side and timezone-aware event time |

Coinbase's side identifies the maker. The model's `taker_side` property reverses it for cross-venue comparisons. The default topics have one partition and replication factor one. Keep a market on one partition throughout an open minute. Repartitioning midstream can split a candle across builders.

## Delivery guarantees

[BaseConsumer](../services/consumer/base_consumer.py) disables auto-commit and polls up to 500 records with a one-second timeout. Empty polls let the builder close quiet minutes. Each batch can issue one commit covering all changed partitions.

| Input or failure | Consumer action |
|---|---|
| Kafka tombstone | Skip the null value and count the offset as handled. |
| Invalid JSON, schema or timestamp | Wait for an acknowledged write to `market_trades.dlq` before advancing. |
| Valid message | Process every trade in every event. The candle group also waits for any required database writes. |
| Sink, DLQ or commit error | Propagate the failure. Resume from Kafka's stored group offsets on restart. |

Before processing any trade, every group checks that all timestamps fit in UTC and no trade is more than five minutes ahead of its Kafka record. A far-future trade could otherwise close active candles for the whole partition. Flux sends the entire offending record to the dead-letter topic. The original Kafka timestamp keeps this decision stable across restarts. Legacy records without a timestamp use the consumer's current clock. Offline CSV replay has its own arrival timeline.

The [DLQ envelope](../services/consumer/dead_letter_queue.py) includes the source topic, partition, offset, exchange, UTC failure time and error type. The encoded JSON stays within 64 KiB. Check `original_truncated` and `error_truncated` before relying on the previews. Undecodable bytes become replacement characters. Use `original_bytes` and `original_sha256` to compare the full source bytes against a retained Kafka record.

Each group can report the same bad record. Failures between an external write and a Kafka commit can also repeat that write. Consumer metrics label exchanges outside `SUPPORTED_EXCHANGES` as `unknown`, preserving the original market identifiers in business data.

### Crash and replay sequence

Kafka stores the **next offset to read**. For each partition, the [offset tracker](../services/consumer/offsets.py) takes the minimum of the next processed offset and the first offset of every unpersisted candle. It stores one offset per open key, even when thousands of trades contribute.

This example follows one partition and one market. Offsets 40 and 41 contain distinct trades in the 12:00 UTC minute. The worker crashes after PostgreSQL accepts the row but before Kafka sees the next commit.

```mermaid
sequenceDiagram
    participant K as Kafka partition 0
    participant C as Candle builder
    participant P as PostgreSQL
    K->>C: Offsets 40 and 41 for 12:00
    C->>K: Commit 40 while the minute is open
    Note over C: Idle poll at 12:01:05, caught up
    C->>P: Insert 12:00 with two trades
    P-->>C: Write confirmed
    Note over C: Crash before committing 42
    K->>C: Restart and replay 40 and 41
    C->>P: Retry the 12:00 insert
    P-->>C: Existing key, leave row unchanged
    C->>K: Commit 42
```

A crash before the insert replays the same two records and creates the missing row. Shutdown leaves open minutes unflushed. An idle partition revocation clears local candle state. Revocation during processing stops the worker for replay. Recovery depends on Kafka retaining the required offsets. PostgreSQL and Kafka have no shared transaction.

## Candle calculation

The [live builder](../services/consumer/ticker_consumer.py) uses one [aggregator](../services/market_data/candles.py) per partition. Each bucket covers one exchange, product and UTC minute.

1. Before adding each trade, advance that partition's event-time watermark. Seal minutes when the watermark reaches their end plus five seconds. Discard trades for sealed minutes, including later records in the same poll.
2. Keep the first occurrence of each trade ID in an open bucket. Memory use grows with unique trades in open minutes.
3. Order by event time, breaking ties by trade ID as text. The first and last prices give open and close. Track extremes, volume, trade count and VWAP (`sum(price × size) / sum(size)`) using floating-point arithmetic.
4. At poll end, once all assigned partitions reach their known Kafka high-water marks, also use UTC wall time to close quiet minutes on active partitions.
5. Write queued rows at poll end, even during backlog replay. Retry failed writes and release offsets after successful persistence. The primary key `(exchange, product_id, timestamp)` and `ON CONFLICT DO NOTHING` preserve the first stored row. Later arrivals cannot revise it.

The [offline CSV replay](CSV.md) shares this calculation. Its single clock advances before each valid row using the greatest arrival time seen, and end of file emits partial minutes. Those differences can affect which trades count as late. The [benchmark](BENCHMARK.md) isolates in-memory aggregation.

## Reading history and live snapshots

`GET /markets` lists configured choices. Candle and WebSocket routes default to `exchange=coinbase`.

| Route | Result |
|---|---|
| `GET /health` | Process liveness, independent of data stores. |
| `GET /ready` | Read-only schema access and Redis ping. Returns 503 if either check fails. One-second deadline per concurrent check, cached within each process for one second. |
| `GET /candles/{product_id}/{resolution}` | Newest first, 100 rows by default, 1–1,000 allowed. Pass the oldest timestamp as the exclusive `before` cursor with a timezone. |
| `WS /crypto/{product_id}` | Latest price, last size and available indicators |
| `WS /indicators/{product_id}` | Available indicators only |

[PostgreSQL](../services/database/database.py) stores one-minute rows. For 5m, 15m and 1h requests it groups available rows into UTC intervals, excluding the interval containing the cursor. The newest interval can be partial. Gaps stay empty. Rollups weight VWAP by volume and return null for a statistic when a contributing legacy row lacks that statistic.

The [indicator engine](../services/consumer/indicators.py) computes [ten outputs](INDICATORS.md) in consumption order. The two Redis groups share the [snapshot consumer](../services/consumer/snapshot_consumer.py). Each instance has an independent [FIFO identity cache](../services/market_data/dedup.py). A first arrival advances the projection even if its candle is closed. Repeats and conflicts advance the Kafka offset without changing Redis state. Each batch issues at most one MSET per group for the latest values across markets, skipping writes when it contains only repeated identities. A warming indicator snapshot also deletes unavailable keys in the same Redis transaction. Until a new trade arrives, prior snapshots can remain after a restart. Restart or reassignment clears indicator history. Raw prices and indicators can reflect different trades.

[MarketFanout](../services/api/fanout.py) shares one Redis `MGET` loop per active exchange and product per API process across both WebSocket routes. It sleeps 50 ms between reads and stops when the last client leaves. Each client has one queued snapshot. A newer snapshot replaces an unsent one, so clients can miss intermediate prices. The consumer and API import the same [indicator catalog](../services/market_data/indicator_catalog.py).

### Redis write boundaries

```mermaid
flowchart LR
    K[Validated trade] --> ID{Retained ID?}
    ID -->|New| S[Update price or indicators]
    ID -->|Repeat or conflict| D[Count and skip]
    S --> B[Keep latest per market]
    B --> W[Redis transaction or MSET]
    W -->|Acknowledged| C[Commit safe offsets]
    D --> C
    W -->|Failure| R[Stop and replay]
```

A batch containing skipped and new trades must still finish its writes before commit. A revocation prevents new retry attempts. An in-flight Redis command can still complete after an ownership change. Entries expire after 65,536 other unique keys in that process. Restarts and reassignments clear the cache. [Decision counts and diagnostics](TELEMETRY.md) explain these limits.

## Operational checks

API history uses a lazy pool of four read-only sessions per process. A busy pool waits up to one second for a slot. PostgreSQL statements have a five-second timeout. A failed read returns 503 and discards that session. The per-process HTTP rate limiter remembers the 4,096 most recent client addresses. Eviction resets an address’s window.

Prometheus scrapes ingestion on port 8001, consumers on 8002 and the API on 8000. Check feed rejects and reconnects upstream, then DLQ writes and candle decisions downstream. Compare `flux_ws_pollers` with `flux_ws_subscribers` and watch `flux_ws_replaced_frames_total` for slow clients.

The [alerts](../monitoring/alerts.yml) cover API scrape failures, recent DLQ writes, consumer lag, feed reconnect loops, stalled candles and WebSocket polling errors. The lag gauge samples Kafka end offset minus fetch position every five seconds. **Zero lag can coexist with uncommitted candle data.** The `consumer_pinned_offsets` gauge counts processed offsets held behind the safe commit point. Compare Kafka commits with `consumer_batch_duration_seconds` and `consumer_commit_duration_seconds`. The event-age histogram samples the first valid trade in each partition per batch and includes replay. Future samples count as zero age and increment `consumer_future_events_total`.

[Consumer tests](../tests/test_base_consumer_run.py) simulate restarts, failed acknowledgements and reassignments with fake Kafka clients. [Storage tests](../tests/test_database.py) include an optional PostgreSQL check. Run `make smoke` against the local stack to exercise service boundaries.
