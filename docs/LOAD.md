# How much the whole pipeline carries

The [candle engine benchmark](BENCHMARK.md) measures one part in memory. This one measures the path from Kafka to the databases: a real local Kafka broker, the three real workers from `services/consumer/` as separate processes, then Redis and PostgreSQL. All trades are made up. Nothing here connects to an exchange.

**In short, on a shared 4-core cloud machine:**

- The three workers kept up with **12,000 trades a second** in every run, and with 14,000 in two of three. The indicator worker is the first to fall behind. At 12,000, half of the prices were readable in Redis within 10.7 to 13.0 ms and 99% within 33 to 68 ms.
- The production code that puts trades *into* Kafka is much slower. **1,500 a second** is the highest rate it held every time. At 3,000 it never kept up.
- **When that publisher falls behind, candles are stored wrong.** In three runs of 140 seconds at 3,000 a second, all 432 candles were wrong. See [the publisher](#the-publisher-is-the-limit).
- A worker killed with SIGKILL lost no candle in any run. It took 14 to 46 seconds to catch up at 8,000 trades a second. About 10 of those are Kafka waiting to be sure the old worker is dead.

**These runs are from before candles said whether they are complete.** Since then minutes close by the exchange's own [watermarks](ARCHITECTURE.md#what-the-exchanges-own-feed-says). A publisher that is behind also sends its watermarks late, so a minute stays open for it, up to 30 seconds. A candle closed without the watermark is marked. A restarted candle worker now reads about two minutes again instead of one, so its times after a kill would be longer.

Every run is in [load.json](results/load.json).

## Run it

You need Docker and the locked dependencies. Use disposable services: the script creates its own topic, consumer groups, schema and Redis keys, each with a random name, and removes only those. It refuses any address other than `127.0.0.1`.

```sh
docker compose up -d kafka postgres redis
uv run python -m scripts.load_test --rate 12000 --runs 3 \
  --database-url postgresql://postgres:postgres@127.0.0.1:5432/postgres
```

| Option | What it does |
|---|---|
| `--publisher real` | Send with the production `publish()` instead of the fast generator |
| `--kill candles quotes` | One SIGKILL per worker listed, at a random moment in its own part of the run |
| `--kill-during-write` | Hold each kill until part of a minute is in PostgreSQL |
| `--profile` | Sample the workers with [py-spy](https://github.com/benfred/py-spy), which must be installed |
| `--output FILE --section NAME` | Add the runs to a results file |

It prints one JSON line per run. The exit code is nonzero if a candle or a final Redis value is wrong. Falling behind is a result, not a failure.

`tests/test_load_test.py` runs the same script at 200 trades a second for 20 seconds, with one kill. It takes about half a minute.

## What is counted, and from when

**The clock starts when a trade was due to be sent**, not when it was sent. The generator works to a fixed timetable. If it, Kafka or a worker stalls, every trade due in the meantime counts the whole wait. Timing from the actual send would hide the stall, a mistake known as coordinated omission. The made-up exchange time on a trade is up to 0.2 s earlier, and that gap is not counted.

**Redis delay** ends when a separate process can read the price back. It polls all 48 markets about 350 times a second, so up to 3 ms of each delay is the wait for the next poll. The trade's place in its market is hidden in the last decimals of its size, so one value read shows exactly how far the worker has come. A trade that is overwritten before the next poll counts from the moment a newer one is seen.

**Candle delay** runs from the end of a minute until its *last* candle is visible in PostgreSQL to another connection, checked every 20 ms. **Five seconds of it are by design**: the worker waits that long for late trades.

**Kept up** means that no worker was ever more than one second behind the timetable after a 10-second warm-up, and that its typical lag did not grow between the first and second half of the run. The capacity quoted is the highest rate that passed in *every* run. A rate the pipeline reaches while falling behind is not a capacity.

**Correct** means equal to a separate calculation. The checker replays the seeded trades, removes the repeats, and works in whole numbers, not floating point. Open, high, low, close and the trade count must match exactly, volume and VWAP to one part in 10¹¹. A missing, extra or repeated candle is a failure.

## Conditions

| | |
|---|---|
| Machine | Rented cloud machine, Intel Xeon 2.10 GHz, 4 virtual cores, 15.7 GiB of memory, Linux 6.18 |
| When | December 24, 2026, 8:30 to 10:10 PM Pacific |
| Code | `services/` as of commit `736e7c8` |
| Software | Python 3.12.3, and in Docker: Kafka 4.4.0 with one partition, PostgreSQL 16.16 with `fsync` on, Redis 7.4.7 |
| Runs | 60 s of load unless stated, three runs per number, the rates taking turns |

**The generator, broker, databases, workers and checker share the four cores.** At 12,000 trades a second they used about 3.2 of them together, so the limit found belongs to this whole box and not to one worker.

- One trade per Kafka message, spread evenly at random over 48 markets. 2% are exact repeats and count towards the rate.
- Indicators use the Python code, not the optional C++ extension.
- Docker's health checks were switched off, because Kafka's own starts a Java process every 10 seconds. Leaving them on would add noise.

## The workers

A fast generator sends every trade that is due in one batch, so the workers are the limit. Each cell gives the lowest and highest of three runs.

| Trades a second | Kept up | Redis, half within | Redis, 99% within | Slowest trade | Minute end to last candle |
|---:|:---:|---:|---:|---:|---:|
| 8,000 | 3 of 3 | 8.7–10.1 ms | 27–32 ms | 99–116 ms | 5.09 s |
| **12,000** | **3 of 3** | **10.7–13.0 ms** | **33–68 ms** | **78–132 ms** | **5.07–5.09 s** |
| 14,000 | 2 of 3 | 10.4–12.9 ms | 35–137 ms | 93–361 ms | 5.07–5.10 s |
| 16,000 | 0 of 3 | 13.3–16.1 ms | 66–80 ms | 107–121 ms | 5.09–5.13 s |
| 20,000 | 0 of 3 | 17.3–60.5 ms | 100–364 ms | 143–389 ms | 5.15–5.71 s |

**The Redis columns follow the quote worker**, which writes the price. That is why they stay small at 16,000 and 20,000 although the run failed: there the indicator worker was already 3 to 21 seconds behind. Read the "kept up" column first.

**The indicator worker always falls behind first.** Offered 16,000 to 20,000 a second, it got through 12,900 to 15,100. The quote worker kept up in every run, and the candle worker in every run up to 16,000.

**12,000 leaves little room.** The machine is shared with strangers and its speed changes. [Earlier the same evening](#earlier-measurements) it was slower, and the indicator worker managed only 12,800 to 13,800.

**Memory** at 12,000 peaked at 101–102 MiB for the candle worker, 100–101 for quotes and 101–102 for indicators. The candle worker keeps every trade ID of the open minute, so it grows with the rate. A 60-second run never holds a full minute of them: the earlier 140-second runs at 14,000 reached 126 MiB, against 107 here. The broker and databases are not in these figures.

**Is the generator the limit?** No. Its own sends began within 8.0 ms of the timetable for 99% of trades in every run in the table. It used about 0.4 of a core at 12,000 and the Redis poller 0.1, and both take that from the workers.

## The publisher is the limit

`BaseExchange.publish()` sends one message and waits for Kafka to confirm it before sending the next. Here four connections do that at once in one process, as `services/ingestion/main.py` does. Each run also passes the trades through the production models.

| Trades a second | Kept up | With the earlier runs | 99% of trades sent within |
|---:|:---:|:---:|---:|
| **1,500** | **3 of 3** | **6 of 6** | **17–47 ms** |
| 2,000 | 3 of 3 | 7 of 8 | 58–564 ms |
| 3,000 | 0 of 3 | 0 of 10 | 47–54 s |

`publish()` is the same code in the earlier runs, so they count too. Asked for 3,000 a second, it managed about 2,250.

With real feeds the limit in trades is somewhat higher, because exchanges often put several trades in one message. The recorded live sample held about two, and about 29 trades a second in all. That is far below the limit on an ordinary day, but a sharp market move is not an ordinary day.

**Falling behind damages candles.** Trades that wait in the publisher have not reached Kafka yet. Once the candle worker has read everything in Kafka, it closes a minute by the clock, five seconds after the minute ends. It cannot know that more trades from that minute are on their way. They arrive late and are refused, and the candle is already stored without them. The only sign is the `result="late"` count in the worker's metrics.

| 140 s at 3,000 a second | Publisher behind by up to | Late trades refused, of 420,000 | Candles correct |
|---|---:|---:|---:|
| Run 1 | 55 s | 138,680 | 0 of 144 |
| Run 2 | 53 s | 143,554 | 0 of 144 |
| Run 3 | 47 s | 118,252 | 0 of 144 |

The 60-second runs cannot show this damage. They stamp trades up to a minute ahead of the clock so that a minute ends inside the run, and a worker cannot then close a minute too early by the clock. Their speeds and delays are not affected.

## Killing a worker

All at 8,000 trades a second, with the other workers running. The script starts the replacement at once. In production a restart policy does that, and its delay comes on top. Each time counts from the kill and is accurate to about half a second.

| Kills at random moments | Reading again after | Caught up after |
|---|---:|---:|
| Candles, 3 kills | 7.9–9.9 s | 18.9–29.8 s |
| Quotes, 3 kills | 10.0–10.5 s | 13.7–14.3 s |
| Indicators, 3 kills | 10.1–10.6 s | 19.2–22.6 s |
| Candles, 3 kills while writing a minute | 8.3–9.0 s | 34.7–46.4 s |

**Most of the first ten seconds are Kafka's.** A killed worker cannot say goodbye, so the broker keeps its partition reserved until the 10-second session timeout runs out.

**The candle worker takes longest because it reads the open minute again.** Unfinished minutes exist only in memory, and their Kafka offsets are held back for this reason. The more of the minute has passed, the more there is to read: from 101,000 trades to 360,000 in these runs. After a random kill, the minute in progress was complete up to 13.6 seconds after it ended, not 5. After a kill during the write it took 28 to 34 seconds.

**No candle was lost or wrong.** The three runs with random kills, 160 seconds each with all three workers killed once, stored 432 of 432 correct candles. The three with a kill during the write stored 144 of 144.

**What "none stored twice" proves.** The table's primary key makes a second row impossible, so counting rows would prove little. The kills during a write are the useful evidence. Each came when one of 48 rows was stored. The new worker then wrote all 48 again, the key refused the repeat, and every row was right. The [recovery test](RECOVERY.md) checks the same thing one step at a time.

## Where the time goes

Two runs at 12,000 trades a second, sampled with py-spy while Python code was running. Shares of each worker's time, averaged over the two runs, in percent:

| | Candles | Quotes | Indicators |
|---|---:|---:|---:|
| Reading JSON | 12 | 11 | 10 |
| Checking it against the model (Pydantic) | 13 | 12 | 11 |
| Kafka fetches and event loop | 21 | 25 | 10 |
| The worker's own arithmetic | 15 | 0 | 21 |
| Prometheus counters | 11 | 9 | 7 |
| Duplicate check | 0 | 9 | 9 |
| Checking trade times | 10 | 7 | 6 |
| Redis | – | 11 | 11 |
| Everything else per trade | 18 | 15 | 15 |

**There is no single hot spot.** The largest shared cost is turning bytes into a checked trade: a fifth to a quarter of each worker's time. All three do it separately for the same messages. Writing to PostgreSQL hardly shows, because it happens once a minute and mostly waits. The profiler shows only time spent running Python, so waiting for the network is not in the table.

## What would help

Three small changes were tried in copies of the code. **None is in the repository.** Each ran in turns with the current code, using the same seeds, three runs each.

| Change | Before | After |
|---|---|---|
| Publisher: send without waiting for each confirmation, with at most 1,000 outstanding | 3,000 a second for 140 s: kept up 0 of 3, all 432 candles wrong | 3 of 3, all 480 candles right. 8,000 a second: 3 of 3 |
| Workers: decode and check JSON in one Pydantic step, and look up each counter once | 14,000 a second: 2 of 3. 20,000: 0 of 3 | 14,000: 3 of 3. 20,000: 1 of 3. 6 to 15% less processor time per trade at 14,000 |
| Workers: give each a fixed name in its Kafka group | Reading again 7.9–10.6 s after a kill | 0.4–0.9 s |

The third makes the whole recovery of the quote and indicator workers less than a second, instead of 14 to 23. The candle worker still has to read its minute again. In the two pairs of runs with about as much to read, it went from 19–20 s to 8. It also needs a different name for each copy of a worker, because two with the same name would push each other out.

## Earlier measurements

`services/` changed while this work was going on, so everything above was measured again. The first round (code as of `eba6819`, 3:27 to 8:25 PM Pacific the same day) is under `earlier_code` in the results. It used two machines, because the first was replaced halfway.

| Trades a second | First machine (2.30 GHz) | Second machine, 6 to 7:40 PM | Second machine, after 8 PM |
|---:|:---:|:---:|:---:|
| 12,000 | 3 of 3 | 3 of 3 | not run |
| 14,000 | 3 of 3 | 0 of 3 | 3 of 3 |
| 20,000 | 1 of 3 | 0 of 3 | 0 of 3 |

**The second machine gave two answers at 14,000 on one evening.** That is why 12,000 is the figure to quote, and why a change is compared only with runs made in turns with it. The 12,000 runs came after the slowest hour, not in it.

The slow publisher spoiled candles in that round too, in five of six runs of 140 seconds at 3,000 or 4,000 a second. In one of them 12 candles were missing as well. Every crash run stored only correct candles. One further crash run was lost to a mistake in the script's own report, since fixed. It has no result, good or bad.

## What this does not show

- **The path starts at the publisher.** The exchange's network, the WebSocket and the parsing of its messages are not included.
- **Real traffic is not even.** It comes in bursts and concentrates in a few markets. A burst above the limit queues, and the delays grow while it lasts.
- **One machine, one partition, one copy of each worker.** It says nothing about several brokers, replication or a network between them.
- **Only the final values of the indicators are checked**, through the five-trade moving average. Price and size are checked the same way.
- **The checker breaks ties like the engine does**: trades with the same timestamp are ordered by their ID as text. A mistake in that rule would not be found here.
- Crashes of Kafka, PostgreSQL or Redis, and crashes of the publisher, are not tested.
- Three runs show a spread. They do not make a reliable estimate of rare delays.
