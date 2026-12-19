# Reading the Flux dashboard

Open **Pipeline Overview** in Grafana. Start with Service Health and check the selected time range. Prometheus scrapes ingestion, consumer and API every 15 seconds in the supplied configuration. A successful scrape confirms the metrics endpoint responded. Check data movement separately.

## When the latest price or indicator looks wrong

1. Check **Exchange WebSockets Open**, **Time Since Last Feed Frame** and **Pending Kafka Send Age**. Heartbeats advance frame time. A pending send blocks further reads on that venue. A quiet market can have an old acknowledgment without a pending send. See [feed diagnostics](EXCHANGES.md#diagnosing-a-stalled-feed).
2. Compare publish and consume rates, then check lag and dead letters by group. Rates count Kafka envelopes, which can contain several trades. Lag measures the distance from the consumer position to the end of a partition. **Offsets Held for Durability** shows processed offsets still awaiting commit. Open candle buckets can hold offsets even when lag is zero.
3. Compare **Redis Snapshot Write p95** with **Consumer Batch p95** and **Kafka Commit p95** for the affected group. The write histogram times a batch's Redis operation, including retries and failures. The batch histogram measures successful processing including flush and commit. Percentiles use different populations, so subtracting them does not isolate computation time.
4. If Redis is current, inspect WebSocket subscribers, shared pollers, superseded frames and polling failures. Clients receive [latest snapshots](WEBSOCKETS.md). An intermediate update can be replaced before delivery.

## Interpreting snapshot decisions

The Redis writers `raw_consumer` and `indicator_engine` each read the same Kafka stream and keep independent local histories. **Read one group at a time.** If a trade repeats once and both groups skip it, the dashboard can show one duplicate in each group for a single repeated input.

Each group retains up to **65,536 unique keys per process**, shared across its markets. A key consists of exchange, product, UTC event minute and trade ID. The first normalized payload wins while the key is retained.

| Decision | Meaning | Effect |
| --- | --- | --- |
| `new` | Key absent from this group's current window | Update local state. Only the last snapshot per market in a batch needs publishing. |
| `duplicate` | Same key, exact UTC trade time, price, size and side | Skip the repeat. No conflict alert. |
| `conflict` | Same key with a different time within the minute, price, size or side | Skip the changed payload and investigate the discrepancy. |

A trade ID reused in a different UTC minute has a different key. Repeats never refresh a key's position. At capacity the oldest insertion leaves first. With a steady 1,024 new keys per second, the full window covers roughly 64 seconds. A burst on one market can shorten coverage for all markets in that process. Revocation and process restart clear the window. A replay beyond the window can therefore register as new.

| Metric | How to read it |
| --- | --- |
| `snapshot_trades_total` | Decisions reported by batch, grouped by consumer group, exchange and result. A decision alone does not confirm a Redis write or Kafka commit. |
| `snapshot_dedup_entries` | Retained keys per group and instance. A sustained full window is normal. Check assignment changes or restarts if it drops suddenly. |
| `snapshot_dedup_evictions_total` | Keys displaced at capacity. Eviction allows a new key in and does not discard that incoming trade. |
| `snapshot_write_duration_seconds` | Histogram of Redis snapshot write time by group. The p95 panel uses five minutes of observations. A batch containing only repeats can have no write. |

For example, inspect one group's five-minute duplicate count by exchange in Prometheus.

```promql
sum by (exchange) (
  increase(snapshot_trades_total{consumer_group="raw_consumer",result="duplicate"}[5m])
)
```

## Responding to SnapshotTradeConflict

The [warning rule](../monitoring/alerts.yml) checks for an increase in conflicts over five minutes for each group and exchange. Prometheus estimates increases between scrapes, so values can be fractional. A conflict before the first baseline scrape can be missed. Check the raw counter and logs when investigating startup.

1. Record the group, exchange, UTC interval and deployment or rebalance history. Compare against the other group without adding the two counts.
2. Inspect retained Kafka records or a preserved feed capture for that interval. Match the full key, compare the normalized fields and check source ordering. Market and trade IDs stay out of metric labels. Unconfigured exchanges share the `unknown` label.
3. Check feed retransmissions, adapter changes and synthetic publishers for ID reuse. Preserve both payloads before deciding whether a correction is appropriate. Restarting clears the evidence held in memory and can change which payload wins on replay.

## Live traffic and replay

Kafka catch-up contributes to these metrics. **Sampled Event Age p95** measures the first valid trade in each partition per batch at handling time. Backlog can raise it while current ingestion is healthy. Negative ages count as zero and increment **Future Trade Samples**. Check clock alignment as well as lag.

The snapshot window applies only to the two Redis consumers. The candle builder has separate minute-level decisions and a late-arrival cutoff. [Offline CSV replay](CSV.md) uses the candle engine and does not update the running service's counters. Use [reconciliation](RECONCILE.md) to compare candles and [operations](OPERATIONS.md) for service checks. Prometheus evaluates rules locally. External notification delivery needs separate configuration.

## Worker isolation experiment

The [recorded local run](results/isolation.json) used a disposable Kafka broker, Redis and PostgreSQL, a loopback API and three separate consumer processes with distinct metrics ports. Each public adapter subscribed to BTC, ETH and SOL against USD. The indicator process loaded the optional Rust extension.

1. Start each role separately with `python -m services.consumer.main --role ROLE --metrics-host 127.0.0.1 --metrics-port PORT`. Point all processes at the same isolated services and run the API and ingestion. Wait for a positive trade count in each group.
2. Record the sum of `snapshot_trades_total{result="new"}` on the quotes worker and `candle_trades_total{result="accepted"}` on the candle worker. Terminate only the indicator process, wait for its exit, pause eight seconds, then sample both counters and the API's `/ready` response.
3. Restart the indicator role. Verify its new-trade counter advances, read the combined Coinbase BTC WebSocket and query all 12 markets for 1m, 5m, 15m and 1h history. The test required a one-minute candle starting after the run began, with positive trade count and VWAP inside the reported price range. It required nonempty responses for the other intervals.
4. Check that all adapters report open sockets and recent frame and broker acknowledgment timestamps. Stop the test processes.

Both counters increased by 248 between samples. This interval includes shutdown time. The API reported ready at the second sample. After restart the indicator worker counted 337 trades by the time the WebSocket check finished. The run lasted 75.9 seconds. Market activity varies. This checks independent progress and resumption, without establishing indicator continuity or a recovery time guarantee.
