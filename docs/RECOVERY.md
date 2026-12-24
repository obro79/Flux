# The crash test

This test kills a real candle worker twice, against a real Kafka and PostgreSQL, and checks that one correct candle comes out. It tests the [offset rule](ARCHITECTURE.md#the-offset-rule).

**[Recorded result](results/recovery.json):** after the first kill the next worker read two records again. After the second it read all six again. The table held one candle, with the values expected.

## The records

One made-up market, one partition, six records:

| Offset | Trade | Seconds into the minute | Price | Size |
| ---: | --- | ---: | ---: | ---: |
| 0 | a | 10 | 100 | 2 |
| 1 | b | 30 | 120 | 1 |
| 2 | b, sent again | 30 | 120 | 1 |
| 3 | c, out of order | 20 | 90 | 3 |
| 4 | d | 50 | 110 | 2 |
| 5 | next | 66 | 999 | 1 |

The candle must have open 100, high 120, low 90, close 110, four trades, volume 8 and a volume-weighted price of 810 ÷ 8 = 101.25.

## What happens

| Step | Read up to | Kafka's commit | Table |
|---|---:|---:|---|
| Worker 1 reads a and b | 2 | 0 | empty |
| **SIGKILL.** Worker 2 starts and reads both again | 2 | 0 | empty |
| Worker 2 reads the other four and writes the candle, but has not committed | 6 | 0 | one candle |
| **SIGKILL.** Worker 3 starts and reads offsets 0 to 5 again | 6 | **5** | the same candle |

The commit ends at 5 and not at 6, because trade `next` belongs to a minute that is still open.

The worker is the normal `TickerConsumer` with pauses added at the points where it is killed. The parent process reads the offsets from Kafka and the candle from PostgreSQL itself.

## Run it

Use a Kafka and a PostgreSQL that you can throw away. Both must be on `127.0.0.1`. The script makes a topic, a group and a schema with a random `flux_smoke_…` name and leaves them for inspection.

```sh
uv run python -m scripts.recovery_smoke --after-write \
  --bootstrap-server 127.0.0.1:19092 \
  --database-url postgresql://flux@127.0.0.1:15432/postgres
```

Without `--after-write` it does only the first kill. It allows two minutes in all. A failed check exits with an error. [CI](../.github/workflows/ci.yml) runs both kills.

## What it does not test

A Kafka or database failure, two workers sharing the work, more than one market, or the exchange connections. The tests for a partition that moves to another worker use a [fake Kafka](../tests/test_base_consumer_run.py).
