# How much the whole pipeline carries

The [candle engine benchmark](BENCHMARK.md) measures one part in memory. This one measures the path from Kafka to the databases: a real local Kafka broker, the three real workers from `services/consumer/` as separate processes, then Redis and PostgreSQL. All trades are made up. Nothing here connects to an exchange.

**In short, on a shared 4-core cloud machine:**

- The three workers kept up with **12,000 trades a second** in every run on both machines used, and with 14,000 on the faster one. The indicator worker is the first to fall behind.
- The production code that puts trades *into* Kafka is much slower. It kept up with **1,500 a second** in all three runs. At 2,000 it failed in one run of five, and at 3,000 in every run.
- **When that publisher falls behind, candles are stored wrong or not at all.** See [the publisher](#the-publisher-is-the-limit).
- A worker killed with SIGKILL lost no candle in any run. It took 14 to 49 seconds to catch up at 8,000 trades a second. About 10 of those are Kafka waiting to be sure the old worker is dead.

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

| | Machine A | Machine B |
|---|---|---|
| CPU | Intel Xeon 2.30 GHz, 4 virtual cores | Intel Xeon 2.10 GHz, 4 virtual cores |
| Runs | 140 s of load, December 24, 2026, 3:27 to 5:55 PM Pacific | 60 s of load unless stated, the same evening from 5:59 PM Pacific |

There are two because the cloud machine was replaced in the middle of the work. Their numbers are never mixed. Both have 15.7 GiB of memory, Linux 6.18, Python 3.12.3, Kafka 4.4.0, PostgreSQL 16.16 with `fsync` on and Redis 7.4.7, in Docker with one Kafka partition. **The generator, broker, databases, workers and checker share the four cores**, so the limit found belongs to this whole box and not to one worker.

- One trade per Kafka message, spread evenly at random over 48 markets. 2% are exact repeats and count towards the rate.
- Indicators use the Python code, not the optional C++ extension.
- Docker's health checks were switched off, because Kafka's own starts a Java process every 10 seconds. Leaving them on would add noise.
- Docker's network proxy used roughly a quarter to a third of a core.

## The workers

A fast generator sends every trade that is due in one batch, so the workers are the limit. Each cell gives the lowest and highest of three runs.

**Machine A**

| Trades a second | Kept up | Redis, half within | Redis, 99% within | Minute end to last candle |
|---:|:---:|---:|---:|---:|
| 4,000 | 3 of 3 | 5.8–6.9 ms | 11–15 ms | 5.04–5.08 s |
| 8,000 | 3 of 3 | 7.3–7.8 ms | 16 ms | 5.05–5.10 s |
| 10,000 | 3 of 3 | 8.1–8.8 ms | 18–19 ms | 5.04–5.12 s |
| 12,000 | 3 of 3 | 8.4–9.2 ms | 19–23 ms | 5.05–5.13 s |
| **14,000** | **3 of 3** | **8.2–10.0 ms** | **22–26 ms** | **5.08–5.11 s** |
| 16,000 | 2 of 3 | 6.8–12.3 ms | 16–75 ms | 5.09–5.15 s |
| 20,000 | 1 of 3 | 6.8–35.0 ms | 14–257 ms | 5.11–5.22 s |

**Machine B**

| Trades a second | Kept up | Redis, half within | Redis, 99% within | Minute end to last candle |
|---:|:---:|---:|---:|---:|
| 8,000 | 3 of 3 | 8.9–9.2 ms | 23–26 ms | 5.06–5.08 s |
| 10,000 | 3 of 3 | 10.6–11.2 ms | 30–37 ms | 5.07–5.08 s |
| **12,000** | **3 of 3** | **10.9–11.8 ms** | **31–60 ms** | **5.08–5.10 s** |
| 14,000, 6 to 7 PM | 0 of 3 | 14.3–15.9 ms | 57–78 ms | 5.09–5.10 s |
| 14,000, after 8 PM | 3 of 3 | 8.9–12.3 ms | 20–44 ms | 5.05–5.08 s |
| 20,000, 6 to 7 PM | 0 of 3 | 25.8–1,301 ms | 204–2,000 ms | 5.09–6.90 s |
| 20,000, after 8 PM | 0 of 3 | 12.7–17.9 ms | 66–71 ms | 5.07–5.11 s |

**The same machine gave two answers at 14,000 on one evening.** It is a rented machine that shares its processor with strangers, and it was faster later on. That is why 12,000 is the figure to quote, and why the changes below are compared only with runs made in turns. The rows up to 12,000 were measured from 7:15 to 7:35 PM, after the slowest hour. In that hour the indicator worker got through 12,768 to 13,801 a second at its limit, so 12,000 leaves little room.

At 14,000 on machine A the slowest single trade took 94 to 161 ms. Some 20,000 runs look faster than the 14,000 ones because there were only three of each and they differ a lot. Near the limit, read the "kept up" column first.

**The indicator worker always falls behind first.** The other two kept up in every run at 14,000 on machine B, and in five of six at 20,000. Alone on machine B at 20,000 trades a second, the candle and quote workers each kept up three times out of three using 0.82 to 0.84 of a core, and the indicator worker once out of three using 0.91 to 0.94.

**Memory** at 14,000 on machine A peaked at 125–126 MiB for the candle worker, 101 for quotes and 103–106 for indicators. The candle worker keeps every trade ID of the open minute, so it grows with the rate: 216–223 MiB at 20,000. The broker and databases are not in these figures.

**Is the generator the limit?** No. Its own sends left within 5.7 ms of the timetable for 99% of trades in every run in the table on machine A, and within 8.9 ms on machine B. Polling Redis every 250 ms instead of every 2 or 3 let the indicator worker pass at 14,000 on machine B in the hour when it otherwise failed, so the measuring itself costs some capacity there.

## The publisher is the limit

`BaseExchange.publish()` sends one message and waits for Kafka to confirm it before sending the next. Here four connections do that at once in one process, as `services/ingestion/main.py` does. Each run also passes the trades through the production models.

| Trades a second | Machine A kept up | Machine B kept up |
|---:|:---:|:---:|
| 1,000 | 2 of 2 | 3 of 3 |
| 1,500 | not run | **3 of 3** |
| 2,000 | 2 of 2 | 2 of 3 |
| 3,000 | 0 of 2 | 0 of 5 |
| 4,000 | 0 of 2 | not run |

With real feeds the limit in trades is somewhat higher, because exchanges often put several trades in one message. The recorded live sample held about two, and about 29 trades a second in all. That is far below the limit on an ordinary day, but a sharp market move is not an ordinary day.

**Falling behind damages candles.** Trades that wait in the publisher have not reached Kafka yet. Once the candle worker has read everything in Kafka, it closes a minute by the clock, five seconds after the minute ends. It cannot know that more trades from that minute are on their way. They arrive late and are refused, and the candle is already stored without them. The only sign is the `result="late"` count in the worker's metrics.

| 140 s of load | Late trades refused | Candles correct | Wrong | Missing |
|---|---:|---:|---:|---:|
| A, 3,000 a second, run 1 | 0 | 144 of 144 | 0 | 0 |
| A, 3,000 a second, run 2 | 82,658 | 36 of 144 | 108 | 0 |
| A, 4,000 a second, run 1 | 154,986 | 96 of 192 | 96 | 0 |
| A, 4,000 a second, run 2 | 306,720 | 0 of 144 | 132 | 12 |
| B, 3,000 a second, run 1 | 123,197 | 96 of 192 | 96 | 0 |
| B, 3,000 a second, run 2 | 75,723 | 72 of 192 | 120 | 0 |

A run holds three or four whole or partial minutes for each of the 48 markets, which is why the totals differ.

The 60-second runs on machine B cannot show this damage. They stamp trades up to a minute ahead of the clock so that a minute ends inside the run, and a worker cannot then close a minute too early by the clock. Their speeds and delays are not affected.

## Killing a worker

All at 8,000 trades a second, with the other workers running. The script starts the replacement at once. In production a restart policy does that, and its delay comes on top. Each time counts from the kill and is accurate to about half a second.

| Machine A, kills at random moments | Reading again after | Caught up after |
|---|---:|---:|
| Candles, 4 kills | 7.9–9.9 s | 19.3–39.9 s |
| Quotes, 4 kills | 10.1–10.5 s | 13.7–14.4 s |
| Indicators, 4 kills | 10.3–10.5 s | 19.1–20.8 s |

**Most of the first ten seconds are Kafka's.** A killed worker cannot say goodbye, so the broker keeps its partition reserved until the 10-second session timeout runs out.

**The candle worker takes longest because it reads the open minute again.** Unfinished minutes exist only in memory, and their Kafka offsets are held back for this reason. The later in the minute the kill falls, the more there is to read: 104,000 trades at second 26, 412,000 at second 52. The candles of the minute in progress were complete up to 23 seconds after it ended, not 5.

**No candle was lost or wrong.** Both runs with random kills stored 336 of 336 correct candles. Three shorter ones on machine B, with one quote and one candle worker killed in each, stored 96 of 96. Three more runs killed the candle worker twice each while it was writing a minute, with one or two of 48 rows stored. All 240 candles in each run were right. Those kills took 43 to 49 seconds to catch up, and the minute being written was complete 34 to 37 seconds after it ended.

**What "none stored twice" proves.** The table's primary key makes a second row impossible, so counting rows would prove little. The useful evidence is that the worker *did* try: it attempted at least 336 writes for 240 rows, the key refused the repeats, and the rows that stayed were right. The [recovery test](RECOVERY.md) checks the same thing one step at a time.

One further crash run was lost to a mistake in the script's own report, since fixed. It has no result, good or bad.

## Where the time goes

Two runs on machine B at 14,000 trades a second, sampled with py-spy while Python code was running. Shares of each worker's time, averaged over the two runs, in percent:

| | Candles | Quotes | Indicators |
|---|---:|---:|---:|
| Reading JSON | 13 | 13 | 12 |
| Checking it against the model (Pydantic) | 14 | 14 | 12 |
| Kafka fetches and event loop | 19 | 21 | 7 |
| The worker's own arithmetic | 18 | 0 | 24 |
| Prometheus counters | 12 | 9 | 7 |
| Duplicate check | 0 | 10 | 10 |
| Checking trade times | 7 | 7 | 7 |
| Redis | – | 9 | 6 |
| Everything else per trade | 13 | 15 | 14 |

**There is no single hot spot.** The largest shared cost is turning bytes into a checked trade: about a quarter of each worker's time. All three do it separately for the same messages. Writing to PostgreSQL hardly shows, because it happens once a minute and mostly waits. The profiler shows only time spent running Python, so waiting for the network is not in the table.

## What would help

Three small changes were tried in copies of the code. **None is in the repository.** All were measured on machine B in turns with the current code, using the same seeds.

| Change | Before | After |
|---|---|---|
| Publisher: send without waiting for each confirmation, with at most 1,000 outstanding | 3,000 a second: kept up 0 of 5, and wrong candles in both long runs | 3,000 a second: 5 of 5, every candle right. 8,000 a second: 3 of 3 |
| Workers: decode and check JSON in one Pydantic step, and look up each counter once | 20,000 a second after 8 PM: kept up 0 of 3 | 3 of 3, with 3 to 13% less processor time per worker |
| Workers: give each a fixed name in its Kafka group | Reading again 7.1–10.4 s after a kill | 0.6–0.8 s |

The second was also tried from 6 to 7 PM, when the machine was slower. It then passed at 14,000, where the current code failed, but both failed at 20,000. So it is a real gain, not a new capacity to quote.

The third makes the quote worker's whole recovery 0.6 s instead of 13.5 to 14.7. The candle worker still has to read its minute again, so it only improves from 30–36 s to 23–31. It also needs a different name for each copy of a worker, because two with the same name would push each other out.

## What this does not show

- **The path starts at the publisher.** The exchange's network, the WebSocket and the parsing of its messages are not included.
- **Real traffic is not even.** It comes in bursts and concentrates in a few markets. A burst above the limit queues, and the delays grow while it lasts.
- **One machine, one partition, one copy of each worker.** It says nothing about several brokers, replication or a network between them.
- **Only the final values of the indicators are checked**, through the five-trade moving average. Price and size are checked the same way.
- **The checker breaks ties like the engine does**: trades with the same timestamp are ordered by their ID as text. A mistake in that rule would not be found here.
- Crashes of Kafka, PostgreSQL or Redis, and crashes of the publisher, are not tested.
- Three runs show a spread. They do not make a reliable estimate of rare delays.
