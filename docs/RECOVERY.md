# The crash test

This test kills a real candle worker nine times with SIGKILL, against a real Kafka and PostgreSQL, and looks at the table and at Kafka's commit after each kill. It tests the [offset rule and the range rule](ARCHITECTURE.md#the-offset-rule).

**[Recorded result](results/recovery-kills.json):** all nine were as expected. The candle was never lost, doubled or replaced by a partial one.

## The records

One made-up market, one partition. Seconds count from the start of the minute under test.

| Offset | Record | Second | Price | Size |
| ---: | --- | ---: | ---: | ---: |
| 0 | a | 10 | 100 | 2 |
| 1 | b | 30 | 120 | 1 |
| 2 | b, sent again | 30 | 120 | 1 |
| 3 | c, out of order | 20 | 90 | 3 |
| 4 | next, from the next minute | 66 | 999 | 1 |
| 5 | watermark, closes the minute | 66 | | |
| 6 | d, late but in time to correct it | 50 | 110 | 2 |
| 7 | watermark, settles the minute | 126 | | |
| 8 | e, too late | 40 | 500 | 9 |

Without d the candle has open 100, high 120, low 90, close 120 and three trades. With d the close is 110, with four trades, volume 8 and a volume-weighted price of 810 ÷ 8 = 101.25. Trade e must never change a price. It must be counted once.

## The kills

Each row is a new worker that starts where Kafka's commit is.

| Kill | When | It had read | Kafka's commit | Candle in the table |
|---:|---|---|---:|---|
| 1 | In the middle of the minute | 0–1 | 0 | none |
| 2 | Right after it stored the candle | 0–5 | 0 | without d |
| 3 | After all writes of that batch, before the commit | 0–5 | 0 | without d |
| 4 | Right after it stored the correction | 0–6 | 0 | with d |
| 5 | After it settled the minute, before the commit | 0–7 | 0 | with d |
| 6 | **After that commit** | 0–7 | 4 | with d |
| 7 | The next worker starts at 4. It reads d and **not a, b and c** | 4–7 | 4 | with d, unchanged |
| 8 | Right after it counted e | 4–8 | 4 | with d, `late_trades` 1 |
| 9 | After reading e again, and the commit | 4–8 | 4 | with d, `late_trades` still 1 |

Kill 7 is the one that an earlier version of this test left out. A candle built from what that worker read would have one trade instead of four.

The candle counts as complete only from kill 5 on, when its minute is settled, and no longer after e.

The commit stays at 4, because trade `next` belongs to a minute that is closed but not settled.

The worker is the normal `TickerConsumer` with pauses added at the points where it is killed. The parent process reads the offsets from Kafka and the candle from PostgreSQL itself.

An [older record](results/recovery.json) shows two kills of the version before corrections existed.

## Run it

Use a Kafka and a PostgreSQL that you can throw away. Both must be on `127.0.0.1`. The script makes a topic, a group and a schema with a random `flux_smoke_…` name and leaves them for inspection.

```sh
uv run python -m scripts.recovery_smoke \
  --bootstrap-server 127.0.0.1:19092 \
  --database-url postgresql://flux@127.0.0.1:15432/postgres
```

It takes about ten seconds. Every worker has the same name, so Kafka gives it the partition of the killed one at once. A failed check exits with an error. [CI](../.github/workflows/ci.yml) runs it on pull requests and on every push to `main`.

## What it does not test

A Kafka or database failure, two workers sharing the work, more than one market, or the exchange connections. Two other tests cover part of that:

- [Several workers](../tests/test_worker_group.py) share 48 markets on a real Kafka while one joins, two are killed and one is stopped.
- The [random test](../scripts/random_candles.py) has several exchanges, markets and partitions, and a second worker that takes over from a paused one, with a fake Kafka. Its database fails too, and records are deleted from its Kafka.
