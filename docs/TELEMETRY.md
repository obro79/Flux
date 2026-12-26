# Reading the dashboard

Open **Pipeline Overview** in Grafana. Start with Service Health and check the time range. In the supplied configuration Prometheus scrapes every 15 seconds. A successful scrape only shows that the endpoint answered.

## When a price or indicator looks wrong

1. **Feed.** Check open sockets, time since last frame and pending Kafka send age. The adapter reads on while sends are pending, until 1,000 messages wait for Kafka. See [feed diagnostics](EXCHANGES.md#diagnosing-a-stalled-feed).
2. **Consumers.** Compare publish and consume rates, then lag and dead letters by group. Rates count Kafka envelopes, which can hold several trades. **Offsets Held for Durability** shows processed offsets not yet committed. Minutes that can still be corrected hold their offsets at zero lag, normally about two minutes of records. `candle_trades_total{result="late"}` counts trades that were refused because their minute was settled. A worker that starts again reads about two minutes a second time and counts their trades again, so after a restart this can rise although nothing was late. `late_trades` on the candle counts each trade once. `candle_corrections_total` counts candles that were stored again, because a trade came late or because the feed confirmed a minute that the clock had closed.
3. **Writes.** Compare **Redis Snapshot Write p95** with **Consumer Batch p95** and **Kafka Commit p95**. They measure different populations, so subtracting them does not isolate computation time.
4. **Delivery.** Check WebSocket subscribers, pollers, superseded frames and polling failures. A client can miss an [intermediate update](WEBSOCKETS.md).

## Snapshot decisions

`raw_consumer` and `indicator_engine` read the same stream and keep separate histories. **Read one group at a time, and add up its workers**: one repeated input can count as a duplicate in both.

Each process keeps up to **65,536 unique keys** per group, shared across its markets. A key is exchange, product, UTC event minute and trade ID.

| Decision | Meaning | Effect |
| --- | --- | --- |
| `new` | Key not in the window | Update local state. Only the last snapshot per market in a batch is published. |
| `duplicate` | Same key, exact time, price, size and side | Skip. No alert. |
| `conflict` | Same key with a different time, price, size or side | Skip the changed payload, keep the first, and investigate. |

The window is first in, first out, and repeats do not refresh a key. At a steady 1,024 new keys per second it covers about 64 seconds. Partition revocation and restarts clear it, so a later replay can register as new.

| Metric | How to read it |
| --- | --- |
| `snapshot_trades_total` | Decisions by group, exchange and result. A decision does not confirm a Redis write or Kafka commit. |
| `snapshot_dedup_entries` | Retained keys per group and instance. A full window is normal. |
| `snapshot_dedup_evictions_total` | Old keys displaced at capacity. The incoming trade is kept. |
| `snapshot_write_duration_seconds` | Redis snapshot write time by group. A batch of only repeats may write nothing. |

**Sampled Event Age p95** takes the first valid trade per partition per batch, so catch-up after a backlog raises it. Negative ages count as zero and increment **Future Trade Samples**.

The window applies only to the two Redis consumers. The candle builder has its own minute-level decisions. [CSV replay](CSV.md) does not update the running service's counters.

## Conflict alert

[SnapshotTradeConflict](../monitoring/alerts.yml) fires on any increase in conflicts over five minutes, per group and exchange. A conflict before the first scrape can be missed. Compare retained Kafka records or a saved capture for the interval, and check retransmissions, adapter changes and synthetic publishers for reused IDs. Save both payloads before restarting, because a restart clears the evidence and can change which one wins.

## Worker isolation experiment

A [recorded local run](results/isolation.json) used a disposable Kafka broker, Redis and PostgreSQL, a loopback API and three separate consumer processes. The public adapters subscribed to BTC, ETH and SOL against USD. The indicator process loaded the optional Rust extension.

1. Start each role with `python -m services.consumer.main --role ROLE --metrics-host 127.0.0.1 --metrics-port PORT`, plus the API and ingestion, against the same isolated services.
2. Record the quotes and candle trade counters, stop only the indicator process, wait eight seconds, then sample both counters and `/ready`.
3. Restart the indicator role, check that it counts new trades, then read a WebSocket and the 12 markets' history.

Both counters rose by 248 between samples, an interval that includes shutdown time, and the API reported ready. The restarted indicator worker had counted 337 trades when the WebSocket check finished. The run lasted 75.9 seconds, and market activity varies. It checks independent progress and resumption. It does not show indicator continuity or guarantee a recovery time.
