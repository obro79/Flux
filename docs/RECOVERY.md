# Crash recovery smoke test

Run from the repository root on macOS or Linux with dependencies installed. Use a disposable Kafka broker with local advertised listeners and a disposable PostgreSQL database. The Kafka account needs topic creation and consumer group access. The database role needs permission to create a schema.

```bash
.venv/bin/python -m scripts.recovery_smoke \
  --bootstrap-server 127.0.0.1:19092 \
  --database-url postgresql://flux@127.0.0.1:15432/postgres
```

Adjust ports and credentials to your local services. Both input addresses must use literal `127.0.0.1`. The script leaves a fresh one-partition topic, consumer group and schema with the same random `flux_smoke_…` name for inspection. It starts only its own consumer processes. It closes clients and reaps workers on exit. Allow 45 seconds per checkpoint and two minutes overall, including the broker's group timeout after the crash.

## Default run · crash before persistence

The worker subclasses `TickerConsumer` to pause **after** normal batch processing and commit. At each checkpoint it reports the next processed offset, the group's committed offset read from Kafka, and the IDs in the open candle buffers. It uses the normal PostgreSQL writer. The parent independently queries the table.

1. Send trades A and B. Verify both IDs are in memory, the processed position is 2, Kafka's committed offset is 0 and the table is empty. Kill this worker with SIGKILL and check the exit signal.
2. Start a fresh worker in the same group. Verify the same two IDs and offsets before supplying more input.
3. Send B again, then C out of order, D and a trade six seconds into the next minute. Check that only the next trade remains open and the group commits offset 5, ready to replay it.
4. Verify PostgreSQL contains exactly one row for the expected UTC minute and market.

| Offset | Trade ID | Seconds from minute start | Price | Size |
| --- | --- | ---: | ---: | ---: |
| 0 | a | 10 | 100 | 2 |
| 1 | b | 30 | 120 | 1 |
| 2 | b | 30 | 120 | 1 |
| 3 | c | 20 | 90 | 3 |
| 4 | d | 50 | 110 | 2 |
| 5 | next | 66 | 999 | 1 |

The expected OHLC is **100 / 120 / 90 / 110**. Four distinct trades contribute volume 8 and VWAP 810 ÷ 8 = **101.25**. The script prints a JSON object with `ok: true`, the shared resource name, all three checkpoints and the actual database row. A failed check exits nonzero.

The synthetic minute starts three minutes ahead of the local minute to prevent an idle wall-clock flush during the test. The sixth record advances the event-time watermark past the cutoff. The worker reads through offset 5, so its next position is 6. Offset 5 remains pinned by the second minute.

## Optional second crash · after persistence and before offset commit

Append `--after-write` to the command above. This reruns the first crash and adds a second SIGKILL with the same six Kafka records.

1. The second worker finishes `TickerConsumer.on_batch_end()`, including the PostgreSQL insert, then pauses before `BaseConsumer` commits. The parent verifies that a separate connection sees exactly one correct candle. At this checkpoint Kafka still reports committed offset **0**, even though the processed position is **6**.
2. The parent kills the paused worker and verifies its exit signal. A third worker joins the same group. The test checks every offset processed by this worker, in order, across however many polls Kafka returns.
3. After replay, the group must commit offset **5**, leaving only `next` open. PostgreSQL must return exactly one candle identical to the row read before the second crash. The normal `ON CONFLICT DO NOTHING` insert handles the replay.

The extended JSON adds `before_second_sigkill`, `candle_before_replay` and `replayed_offsets` (0 through 5). The default JSON is unchanged.

Both modes exercise one market on a single partition. They verify visible database contents and Kafka offsets. They do not test broker or database failure, concurrent partition reassignment, exchange connectivity or exactly-once delivery.
