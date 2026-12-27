# How much the whole pipeline carries

The [candle engine benchmark](BENCHMARK.md) measures one part in memory. This one measures the path from Kafka to the databases: a real local Kafka broker, the three real workers from `services/consumer/` as separate processes, then Redis and PostgreSQL. The trades are made up, except for the Nasdaq day. Nothing here connects to an exchange.

**In short, for the code of today, on a laptop with little else to do** ([the runs](#before-and-now-december-27)):

- The workers kept up with **120,000 trades a second**, two in each group, in every run. The indicator worker is the limit. Above that, trades wait in Kafka and are worked off afterwards.
- One publisher process put **36,000 messages a second** into Kafka in every run, with one trade in each. The old one stopped keeping up between 8,000 and 10,000.
- When the old publisher fell behind, it spoiled 240 of 336 candles and none said so. Now all candles of all runs were right.
- A killed worker reads again within a second, where it took 9 to 10 before.
- **All 905,246 candles** of a real day of Nasdaq are equal to a separate calculation.

Every run is in [load.json](results/load.json). The [second half of this page](#older-code) is about code that has changed since.

## Before and now, December 27

The same laptop as [further down](#ten-times-the-rate-on-a-laptop), an Apple M4 with 10 cores and 24 GB, December 27, 2026, 9:24 AM to 2:11 PM Pacific. The two versions took turns:

- **Before** is commit `7f871c1`. Minutes were closed by the clock alone, the publisher waited for each confirmation, and there was one partition and one worker per group.
- **Now** is commit `dc3e88c`. "8 and 2" is how it is set up by default: 8 partitions and 2 workers per group. "1 and 1" is set up like the old one. One later commit touches this path: the publisher also remembers the time of its newest trade, one comparison for each trade.

Both ran under today's load test, only without the watermarks that the old code does not know. The old Nasdaq runs use the replay script of December 25.

**The laptop was quieter than on the days before**, with a load average of 2 to 9, and once 16. That is measured as each run gets going, so the test's own programs are in it. So the same old code gets much further here than in the older parts of this page. Compare only within this part.

### Which candles are right

The real publisher with 4 connections, 70 seconds. At 20,000 a second it was 25 seconds before and 45 now, because the old publisher needed so long to get rid of the rest. The slowest trade is counted after a warm-up of five seconds.

![Before, a quarter of the candles are right at 10,000 trades a second and none at 20,000. Now all are right up to 20,000](load.svg)

| Trades a second | Before: candles right | Slowest trade into Kafka | Now, 8 and 2: candles right | Slowest trade into Kafka |
|---:|---:|---:|---:|---:|
| 1,500 | 192 of 192 | 0.03–0.05 s | 192 of 192 | 0.01–0.03 s |
| 3,000 | 192 of 192 | 0.02–0.03 s | 240 of 240 | 0.02–0.37 s |
| 6,000 | 96 of 96 | 0.35 s | – | – |
| 10,000 | 48 of 192 | 12.5 s | – | – |
| 20,000 | **0 of 96** | 35–43 s | 192 of 192 | 0.03–0.04 s |

"–" was not run.

**Up to 6,000 a second the old code was right too.** Its publisher kept up here. Above that it fell behind, minutes ended without the trades that still waited in it, and their candles were stored wrong: all of them in one run at 10,000, half in the other, and all at 20,000. Nothing on the candles said so. On the slower cloud machine the same happened [at 3,000](#the-publisher-is-the-limit).

Now the publisher no longer waits, and if it does fall behind, the minute stays open until its watermark comes. None of these runs shows that second part, because the publisher was never behind.

One more old run at 10,000, of 45 seconds, is in the results but not in the table. It fell 16 seconds behind and its 48 candles are right, but only because no minute ended during it. With it, the old publisher fell behind in five runs, and 240 of their 336 candles were wrong. In another one at 10,000 the laptop slept for 4.5 seconds, so only its candles count here, and not its speed.

### The highest rates

Runs of 20 seconds, with a minute that ends inside. For the publisher the runs above count too. The number says how many of the runs kept up.

| Trades a second | Before, 1 and 1 | Now, 1 and 1 | Now, 8 and 2 |
|---:|:---:|:---:|:---:|
| **Workers** | | | |
| 24,000 | 1 of 1 | – | – |
| 36,000 | 2 of 2 | 1 of 1 | – |
| 48,000 | 1 of 2 | 2 of 2 | – |
| 60,000 | 0 of 1 | 2 of 2 | 1 of 1 |
| 80,000 | – | 0 of 1 | – |
| 120,000 | 0 of 1 | – | 2 of 2 |
| 160,000 | – | – | 0 of 1 |
| **Real publisher** | | | |
| 1,500 | 2 of 2 | – | 2 of 2 |
| 2,000 | 1 of 1 | – | – |
| 3,000 | 3 of 3 | – | 2 of 2 |
| 4,000 | 1 of 1 | – | – |
| 6,000 | 2 of 2 | – | – |
| 8,000 | 2 of 2 | – | – |
| 10,000 | 0 of 2 | – | – |
| 20,000 | 0 of 2 | – | 3 of 3 |
| 28,000 | – | – | 2 of 2 |
| 36,000 | – | – | 2 of 2 |
| 48,000 | – | – | 1 of 1 |

| Highest rate that every run kept up with | Before | Now |
|---|---:|---:|
| Workers, one of each | 36,000 | 60,000 |
| Workers, as set up by default | 36,000 | 120,000 |
| Real publisher, 4 connections | 8,000 | 36,000 |

**Most of the workers' gain is the second worker, not faster code.** At the same rate a trade costs one worker 5 to 20% less processor time now. All candles of these runs were right, also where a worker fell behind: it is late and not wrong.

**The default setup costs more when little is going on.** At 3,000 trades a second Kafka, the databases and the workers together used about 5.0 cores, and 2.7 to 2.8 before. A trade cost the candle workers about 370 µs of processor time and not 190, probably because two workers wake up more often and find fewer trades each time. At 1,500 it was 1.8 to 1.9 cores against 1.5 to 1.6.

### Reading again after a kill

8,000 trades a second, one partition, one worker per group, each worker killed once in each of two runs:

| Killed | Reading again after: before | Now | Caught up after: before | Now |
|---|---:|---:|---:|---:|
| Candles | 9.0–9.2 s | **0.5–0.6 s** | 12.1–12.3 s | **1.5–1.6 s** |
| Quotes | 10.4 s | **0.7–0.9 s** | 11.5–12.4 s | **0.7–0.9 s** |
| Indicators | 10.4 s | **0.6–0.8 s** | 11.4–11.9 s | **0.6–0.8 s** |

The ten seconds were Kafka waiting to be sure that the old worker is dead. Now a worker comes back under its own name. The candle worker reads the open minute again, here 87,000 to 107,000 trades. In real use that is up to two minutes, because a candle can be corrected for a minute more. All 192 candles were right.

### 120,000 trades a second

Ten times what the workers carried in every run on the cloud machine, sent by the fast generator for 20 seconds.

| Trades a second | Partitions, workers per group | Kept up | Most seconds behind | Level again after the load | The indicator workers got through | Candles right |
|---:|---|:---:|---:|---:|---:|---:|
| 120,000 | Before: 1, one of each | 0 of 1 | 10.9 s | 22 s | 53,000 | 48 of 48 |
| 120,000 | **Now: 8, two of each** | 2 of 2 | 0.07–0.37 s | 0.2–0.5 s | 120,000–122,000 | 96 of 96 |
| 120,000 | Now: 8, a third indicator worker | 2 of 2 | 0.08–0.09 s | 0.4–0.5 s | 120,000 | 96 of 96 |
| 160,000 | Now: 8, two of each | 0 of 1 | 7.0 s | 7.5 s | 120,000 | 48 of 48 |
| 160,000 | Now: 8, a third indicator worker | 0 of 1 | 4.9 s | 4.9 s | 135,000 | 48 of 48 |

**The queue never grew at 120,000.** At 160,000 it did, and drained within 8 seconds after the load. In three of the four runs of today's code at 120,000 the generator itself was a little late: 99% of its sends began within 10.6 to 14.6 ms of the timetable, where the script warns above 10. In one of the two runs at 160,000 it was 48 ms. The clock starts when a trade was due, so that wait is in the seconds behind.

**The limit is the indicator worker.** It has the most to do for each trade, and a Python process uses one core. Offered 160,000 a second, two of them got through 120,000. So 120,000 is also about their limit, with nothing to spare. A third got through 135,000. The candle workers fell about 1.5 seconds behind at that rate, with or without it. The laptop has 4 fast and 6 slow cores, and all these programs together kept 7 of them busy. **The real publisher is not in these runs.** One publisher process carries 36,000, and 48,000 in the only run that tried it, so 120,000 would need several.

### The real Nasdaq trades

The [same day as below](#a-real-day-of-nasdaq). Every candle was compared with the separate calculation. A single run each.

| New York time | Speed | Version | Trades | Slowest message, from trade to Kafka | Candles right |
|---|---|---|---:|---:|---:|
| 9:29 to 9:32 AM | its own | before, 1 and 1 | 63,901 | 0.28 s | **6,985 of 6,985** |
| 9:29 to 9:32 AM | its own | now, 8 and 2 | 63,901 | 0.04 s | **6,985 of 6,985** |
| 9:25 to 9:55 AM | ten times | before, 1 and 1 | 695,953 | 1.6 s | **14,845 of 14,845** |
| 9:25 to 9:55 AM | ten times | now, 8 and 2 | 695,953 | 0.15 s | **14,845 of 14,845** |
| 4 AM to 8 PM, the whole day | as fast as it goes | now, 8 and 2 | 7,038,481 | – | **905,246 of 905,246** |

The first four rows have 4 connections. **The old code got the open right as well**, even at ten times the speed. At the close, on the busy laptop of December 25, [it did not](#at-the-days-own-speed). A minute was given five seconds to arrive, and here nothing took that long. So for Nasdaq's open these runs show a wider margin and no difference in the candles.

At ten times the speed, ten minutes of the day become one, so its candles are those of ten minutes each. The comparison joins them the same way.

The whole day went in three parts, with 32 connections. Publishing took 134 seconds together. That is 53,000 trades a second but only 35,000 messages, because trades of one stock at the same instant share a message. So it does not contradict the 36,000 above, where each message has one trade. The workers were started afterwards, and the last of them, the candle worker, needed 109 seconds. No trade was late. All candles of the day were complete.

**In the shorter runs few candles or none were complete, although all were right.** With made-up trades it was none of 1,632, in the two at Nasdaq's open 791 of 6,985 and 5,311 of 14,845. These runs end too early for a minute to settle, or for a watermark to confirm the last one. So only the whole day shows candles that are right and also say so.

## Run it

**Without Docker**, `--native` starts Kafka, PostgreSQL and Redis on free local ports, with their data in a temporary folder, and removes them after the test. They have to be installed (`brew install kafka postgresql redis`).

```sh
uv run python -m scripts.load_test --native --rate 12000 24000 --runs 3
uv run python -m scripts.load_test --native --rate 120000 --shape burst --partitions 4 --workers 4 --seconds 30
```

**With Docker**, use disposable services: the script creates its own topic, consumer groups, schema and Redis keys, each with a random name, and removes only those. It refuses any address other than `127.0.0.1`.

```sh
docker compose up -d kafka postgres redis
uv run python -m scripts.load_test --rate 12000 --runs 3 \
  --database-url postgresql://postgres:postgres@127.0.0.1:5432/postgres
```

| Option | What it does |
|---|---|
| `--rate 12000 24000` | Several rates take turns in every round of `--runs` |
| `--partitions 4 --workers 4` | Partitions of the topic, and worker processes in each of the three groups |
| `--shape burst` | A third of the time at a twentieth of the rate, then a jump to all of it as at a market's open, then quiet again |
| `--publisher real` | Send with the production `publish()` instead of the fast generator |
| `--connections 16` | Connections of the real publisher, each with its own producer. Four is one for each exchange |
| `--kill candles quotes` | One SIGKILL per worker listed, at a random moment in its own part of the run |
| `--kill-during-write` | Hold each kill until part of a minute is in PostgreSQL |
| `--profile` | Sample the workers with [py-spy](https://github.com/benfred/py-spy), which must be installed |
| `--output FILE --section NAME` | Add the runs to a results file |

It prints one JSON line per run. The exit code is nonzero if a candle or a final Redis value is wrong. Falling behind is a result, not a failure.

`FLUX_TEST_NATIVE=1 uv run pytest tests/test_load_test.py tests/test_nasdaq_day.py` runs a small burst and a small made-up day with `--native` services, in about a minute.

`tests/test_load_test.py` runs the same script at 200 trades a second for 20 seconds, with one kill. It takes about half a minute.

## What is counted, and from when

**The clock starts when a trade was due to be sent**, not when it was sent. The generator works to a fixed timetable. If it, Kafka or a worker stalls, every trade due in the meantime counts the whole wait. Timing from the actual send would hide the stall, a mistake known as coordinated omission. The made-up exchange time on a trade is up to 0.2 s earlier, and that gap is not counted.

**Redis delay** ends when a separate process can read the price back. It polls all 48 markets about 350 times a second, so up to 3 ms of each delay is the wait for the next poll. The trade's place in its market is hidden in the last decimals of its size, so one value read shows exactly how far the worker has come. A trade that is overwritten before the next poll counts from the moment a newer one is seen.

**Candle delay** runs from the end of a minute until its *last* candle is visible in PostgreSQL to another connection, checked every 20 ms. **Five seconds of it are by design**: a minute closes when a watermark is five seconds past its end. Watermarks come once a second, so now it can be up to six.

**Kept up** means that no worker was ever more than one second behind the timetable after a warm-up of 10 seconds, or 5 in most runs on the laptop, and that its typical lag did not grow between the first and second half of the run. The capacity quoted is the highest rate that passed in *every* run. A rate the pipeline reaches while falling behind is not a capacity.

**With several workers in a group, each is measured by itself**, against the messages of its own partitions. A worker that stands still is then not hidden by others that are level. The group has kept up only if every worker has.

**In a burst, the clock starts at the jump.** "Level again" is the time from the jump until no worker is more than half a second behind for the rest of the run.

**Correct** means equal to a separate calculation. The checker replays the seeded trades, removes the repeats, and works in whole numbers, not floating point. Open, high, low, close and the trade count must match exactly, volume and VWAP to one part in 10¹¹. A missing, extra or repeated candle is a failure.

## What this does not show

- **With made-up trades the path starts at the publisher.** The WebSocket and the parsing of messages are only included in the real day, and there the exchange is a program on the same machine.
- **One machine and one broker.** It says nothing about several brokers, replication or a network between them.
- **The four crypto feeds have never been this busy here.** The bursts are made up or Nasdaq's.
- **Only the final values of the indicators are checked**, through the five-trade moving average. Price and size are checked the same way.
- **The checker breaks ties like the engine does**: trades with the same timestamp are ordered by their ID as text. A mistake in that rule would not be found here.
- Crashes of Kafka, PostgreSQL or Redis, and crashes of the publisher, are not tested.
- Three runs show a spread. They do not make a reliable estimate of rare delays.

## Older code

**In short, older code on a shared 4-core cloud machine, December 24:**

- The three workers kept up with **12,000 trades a second** in every run, and with 14,000 in two of three. The indicator worker is the first to fall behind. At 12,000, half of the prices were readable in Redis within 10.7 to 13.0 ms and 99% within 33 to 68 ms.
- The production code that put trades *into* Kafka was much slower. **1,500 a second** was the highest rate it held every time. At 3,000 it never kept up.
- **When that publisher fell behind, candles were stored wrong.** In three runs of 140 seconds at 3,000 a second, all 432 candles were wrong. See [the publisher](#the-publisher-is-the-limit).
- A worker killed with SIGKILL lost no candle in any run. It took 14 to 46 seconds to catch up at 8,000 trades a second. About 10 of those were Kafka waiting to be sure the old worker is dead.

**These runs are from before candles said whether they are complete.** Since then minutes close by the exchange's own [watermarks](ARCHITECTURE.md#what-the-exchanges-own-feed-says). A publisher that is behind also sends its watermarks late, so a minute stays open for it, up to 30 seconds. A candle closed without the watermark is marked. The publisher no longer waits for each confirmation, and a restarted worker gets its partitions back at once. [With all of that](#a-later-check-december-26) the main results were checked again.

**In short, older code with a real day of Nasdaq on a busy laptop, December 25:**

- All 7,038,481 trades of the day, in 7,744 stocks, went through the pipeline as fast as it would go, with several connections and workers. **905,246 of 905,246 candles** equal a separate calculation.
- At the day's own speed, the open and the close came out right with 16 connections. **Set up as Flux ran then, with one partition and few connections, the close did not:** the publisher fell 16 seconds behind and 3,099 of 23,117 candles were wrong or missing.

**Later code** got the same close right, in all 23,117 candles, with four connections. See [the last part](#a-later-check-december-26).

### Conditions

| | |
|---|---|
| Machine | Rented cloud machine, Intel Xeon 2.10 GHz, 4 virtual cores, 15.7 GiB of memory, Linux 6.18 |
| When | December 24, 2026, 8:30 to 10:10 PM Pacific |
| Code | `services/` as of commit `736e7c8` |
| Software | Python 3.12.3, and in Docker: Kafka 4.4.0 with one partition, PostgreSQL 16.16 with `fsync` on, Redis 7.4.7 |
| Runs | 60 s of load unless stated, three runs per number, the rates taking turns |

**The generator, broker, databases, workers and checker share the four cores.** At 12,000 trades a second they used about 3.2 of them together, so the limit found belongs to this whole box and not to one worker.

- One trade per Kafka message, spread evenly at random over 48 markets. 2% are exact repeats and count towards the rate.
- Indicators use the Python code, not the optional extension.
- Docker's health checks were switched off, because Kafka's own starts a Java process every 10 seconds. Leaving them on would add noise.

### The workers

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

### The publisher is the limit

This was measured when `BaseExchange.publish()` sent one message and waited for Kafka to confirm it before sending the next. It no longer waits. Here four connections do that at once in one process, as `services/ingestion/main.py` does. Each run also passes the trades through the production models.

| Trades a second | Kept up | With the earlier runs | 99% of trades sent within |
|---:|:---:|:---:|---:|
| **1,500** | **3 of 3** | **6 of 6** | **17–47 ms** |
| 2,000 | 3 of 3 | 7 of 8 | 58–564 ms |
| 3,000 | 0 of 3 | 0 of 10 | 47–54 s |

`publish()` is the same code in the earlier runs, so they count too. Asked for 3,000 a second, it managed about 2,250.

With real feeds the limit in trades is somewhat higher, because exchanges often put several trades in one message. One recorded live sample held about two. Another had about 29 trades a second in all. That is far below the limit on an ordinary day, but a sharp market move is not an ordinary day.

**Falling behind damaged candles.** At that time a minute was closed by the clock alone. Trades that wait in the publisher have not reached Kafka yet. Once the candle worker had read everything in Kafka, it closed a minute five seconds after its end. It could not know that more trades from that minute were on their way. They arrived late and were refused, and the candle was already stored without them. The only sign was the `result="late"` count in the worker's metrics.

| 140 s at 3,000 a second | Publisher behind by up to | Late trades refused, of 420,000 | Candles correct |
|---|---:|---:|---:|
| Run 1 | 55 s | 138,680 | 0 of 144 |
| Run 2 | 53 s | 143,554 | 0 of 144 |
| Run 3 | 47 s | 118,252 | 0 of 144 |

The 60-second runs cannot show this damage. They stamp trades up to a minute ahead of the clock so that a minute ends inside the run, and a worker cannot then close a minute too early by the clock. Their speeds and delays are not affected.

### Killing a worker

All at 8,000 trades a second, with the other workers running. The script starts the replacement at once. In production a restart policy does that, and its delay comes on top. Each time counts from the kill and is accurate to about half a second.

| Kills at random moments | Reading again after | Caught up after |
|---|---:|---:|
| Candles, 3 kills | 7.9–9.9 s | 18.9–29.8 s |
| Quotes, 3 kills | 10.0–10.5 s | 13.7–14.3 s |
| Indicators, 3 kills | 10.1–10.6 s | 19.2–22.6 s |
| Candles, 3 kills while writing a minute | 8.3–9.0 s | 34.7–46.4 s |

**Most of the first ten seconds were Kafka's.** A killed worker cannot say goodbye, so the broker keeps its partition reserved until the 10-second session timeout runs out. Workers have fixed names now, so [this wait is gone](#a-later-check-december-26).

**The candle worker takes longest because it reads the open minute again.** Unfinished minutes exist only in memory, and their Kafka offsets are held back for this reason. The more of the minute has passed, the more there is to read: from 101,000 trades to 360,000 in these runs. After a random kill, the minute in progress was complete up to 13.6 seconds after it ended, not 5. After a kill during the write it took 28 to 34 seconds.

**No candle was lost or wrong.** The three runs with random kills, 160 seconds each with all three workers killed once, stored 432 of 432 correct candles. The three with a kill during the write stored 144 of 144.

**What "none stored twice" proves.** The table's primary key makes a second row impossible, so counting rows would prove little. The kills during a write are the useful evidence. Each came when one of 48 rows was stored. The new worker then wrote all 48 again, the key refused the repeat, and every row was right. The [recovery test](RECOVERY.md) checks the same thing one step at a time.

### Where the time goes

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

### What helped

Three small changes were tried in copies of the code. **All three are in the repository now.** The runs in this table are from before that. Each ran in turns with the current code, using the same seeds, three runs each.

| Change | Before | After |
|---|---|---|
| Publisher: send without waiting for each confirmation, with at most 1,000 outstanding | 3,000 a second for 140 s: kept up 0 of 3, all 432 candles wrong | 3 of 3, all 480 candles right. 8,000 a second: 3 of 3 |
| Workers: decode and check JSON in one Pydantic step, and look up each counter once | 14,000 a second: 2 of 3. 20,000: 0 of 3 | 14,000: 3 of 3. 20,000: 1 of 3. 6 to 15% less processor time per trade at 14,000 |
| Workers: give each a fixed name in its Kafka group | Reading again 7.9–10.6 s after a kill | 0.4–0.9 s |

The third made the whole recovery of the quote and indicator workers less than a second, instead of 14 to 23. The candle worker still had to read its minute again. In the two pairs of runs with about as much to read, it went from 19–20 s to 8. It needs a different name for each copy of a worker, because two with the same name push each other out.

### Earlier measurements

`services/` changed while this work was going on, so everything above was measured again. The first round (code as of `eba6819`, 3:27 to 8:25 PM Pacific the same day) is under `earlier_code` in the results. It used two machines, because the first was replaced halfway.

| Trades a second | First machine (2.30 GHz) | Second machine, 6 to 7:40 PM | Second machine, after 8 PM |
|---:|:---:|:---:|:---:|
| 12,000 | 3 of 3 | 3 of 3 | not run |
| 14,000 | 3 of 3 | 0 of 3 | 3 of 3 |
| 20,000 | 1 of 3 | 0 of 3 | 0 of 3 |

**The second machine gave two answers at 14,000 on one evening.** That is why 12,000 is the figure to quote, and why a change is compared only with runs made in turns with it. The 12,000 runs came after the slowest hour, not in it. Three more runs at 14,000 in that hour looked at the prices only four times a second, and all three kept up. So the measuring itself probably takes part of what the machine can do.

The slow publisher spoiled candles in that round too, in five of six runs of 140 seconds at 3,000 or 4,000 a second. In one of them 12 candles were missing as well. Every crash run stored only correct candles. One further crash run was lost to a mistake in the script's own report, since fixed. It has no result, good or bad.

### Ten times the rate, on a laptop

The same test with `--native`, on an Apple M4 with 10 cores and 24 GB (Kafka 4.2.0, PostgreSQL 14.16, Redis 7.2.7, Python 3.12.12), December 25, 2026, 5:28 to 6:16 PM Pacific. Three runs of 15 to 30 seconds for each line, the rates taking turns.

**This laptop was not quiet, so its speeds are not capacities.** Other programs kept its load average between 20 and 44, and under the heavier loads a worker often got only a quarter to a half of a core. What holds anyway: whether the candles are right, how one load compares with another, and how much processor time a trade costs.

| Trades a second | Partitions and workers per group | Kept up | Trades a second done under load by candle, quote and indicator workers | Finished after the load | Candles right |
|---:|:---:|:---:|---|---:|---:|
| 12,000 | 1 | 0 of 3 | 12,000–13,100 · 12,000–13,100 · 10,300–11,000 | 2–4 s | 144 of 144 |
| 24,000 | 1 | 0 of 3 | 13,700–24,000 · 13,000–24,000 · 8,100–20,800 | 3–33 s | 144 of 144 |
| 24,000 | 4 | 3 of 3 | 24,000 · 24,000 · 24,000 | under 1 s | 144 of 144 |
| 48,000 | 4 | 0 of 3 | 27,600–44,500 · 28,300–46,900 · 20,200–37,700 | 8–18 s | 144 of 144 |
| **120,000** | 4 | 0 of 3 | 36,300–78,400 · 37,300–80,000 · 26,700–59,700 | 14–62 s | 192 of 192 |

**Far above the limit, the pipeline gets late but not wrong.** At 120,000 a second, ten times the 12,000 of the cloud machine, trades wait in Kafka and are worked off afterwards. Under that load a trade costs a candle worker 26 to 29 µs of processor time, a quote worker 25 to 28 and an indicator worker 34 to 39.

**Four workers per group carried a rate that one could not.** At 24,000 a second, in turns on the same busy machine, four kept up in every run and one in none.

**A burst from 6,000 to 120,000 a second for ten seconds** needed 35 to 39 seconds from the jump until every worker was level again. Half of the trades in and after the burst were readable in Redis only after 13 to 18 seconds. All 144 candles were right.

**The real publisher with more connections** (one partition, one worker per group):

| Trades a second | 4 connections, kept up | 99% in Kafka within | 16 connections, kept up | 99% in Kafka within |
|---:|:---:|---:|:---:|---:|
| 1,500 | 1 of 3 | 0.04–4.5 s | 2 of 3 | 0.04–5.5 s |
| 3,000 | 1 of 3 | 1.1–20.6 s | 1 of 3 | 0.2–24.4 s |

The spread between runs is larger than any difference between 4 and 16 connections, so these runs decide nothing about them.

**Two of the 30 runs were repeated.** One at 120,000 a second and one with the real publisher at 3,000 stopped before sending anything, because the busy laptop had not prepared the trades in time. They ran again at the end, when it was a little quieter, and that run at 120,000 is the fastest of its three. An earlier round is left out, because it ran at a lower priority than the rest.

### A real day of Nasdaq

`scripts/nasdaq_day.py` reads one public day of Nasdaq, December 30, 2019, in the exchange's own binary format (TotalView-ITCH 5.0), and sends its trades through the pipeline with each stock as a market. The terms of that data are not known, so the file, the trades and every price stay out of this repository. Only counts and speeds are here.

```sh
uv run python -m scripts.nasdaq_day extract 12302019.NASDAQ_ITCH50.gz ../nasdaq-data/day.trades
uv run python -m scripts.nasdaq_day replay ../nasdaq-data/day.trades --live --from 09:25 --to 09:35 \
  --partitions 4 --workers 4 --connections 16
uv run python -m scripts.nasdaq_day replay ../nasdaq-data/day.trades --partitions 4 --workers 4 --connections 32
```

Both replays start their own Kafka, PostgreSQL and Redis. The first plays ten minutes at the day's own speed, the second everything as fast as it goes.

#### Getting the trades out

One plain Python process read 268,744,780 messages in 12 minutes on the busy laptop. An execution against a shown order does not say its price, so every order is followed from its start to its end.

| | |
|---|---:|
| Trades against shown orders | 5,814,232 |
| Trades against hidden orders | 1,218,602 |
| Crosses, such as the opening auction of a stock | 5,647 |
| **Trades kept** | **7,038,481** in 7,744 stocks |
| Left out: marked as not printable, because a cross reports them again | 8,509 |
| Left out: crosses without a trade | 12,189 |
| Left out: taken back later by the exchange | 0 |

The books add up: no message named an unknown order, no order lost more shares than it had, and none was left at the end of the day.

The busiest second was not at the open. At 3:50:00 PM in New York, 21,211 trades came in 12,535 messages. The first second after 9:30 had 6,305.

#### How it is replayed

A local WebSocket server plays the exchange. The adapter that reads it is written like those for the four crypto exchanges, and all it inherits from `BaseExchange` is unchanged: the reader, the JSON parsing, `publish()` and `run()`. The workers are started with their production command. Trades of one stock at the same instant go in one message, as they come from one incoming order.

**At the day's own speed**, every trade is moved to the present by whole minutes, so each candle keeps its trades. **As fast as it goes**, Kafka is filled first and the workers start after that. The connections wait for each other at the end of each minute, because one that ran ahead would end the minute for the others. Later code needs one thing more: the records carry the day's own time, and the connections write watermarks for it. Otherwise the workers would take 2019 for long over.

**The comparison** is a separate calculation from the trades file, in whole numbers, with first and last taken from the exchange's own order. It looks at every candle: open, high, low, close, volume, number of trades and VWAP.

#### At the day's own speed

| New York time | Partitions, workers per group, connections | Trades | Slowest message, from trade to Kafka | Candles equal |
|---|---|---:|---:|---:|
| 9:25 to 9:35 AM, the open | 4, 4, 16 | 154,770 | 8.9 s | 14,748 of 14,748 |
| 3:55 to 4:01 PM, the close | 4, 4, 16 | 456,953 | 4.3 s | 23,117 of 23,117 |
| The close | **1, 1, 4** | 456,953 | **16.1 s** | **20,018 of 23,117** |
| The close | 1, 1, 1 | 456,953 | – | connection lost |

**The last two rows are close to how Flux ran at that time:** one partition, one copy of each worker, and one connection for each exchange. The workers were never further behind than the publisher. The publisher was the limit, for the reason [above](#the-publisher-is-the-limit): it waited for Kafka after each message. 21,559 trades reached Kafka after their minute was closed. 2,948 candles were stored without some of their trades and 151 were not stored at all.

**With a single connection it got worse.** The WebSocket library got no answer to its keepalive ping in time and closed the connection, most likely because the publisher was too far behind in reading. On a real exchange the trades until the next connection would be lost. The replay stops there, so there is no comparison.

**The setup with 16 connections came out right, with little to spare.** There, half of the messages were in Kafka within 10 to 24 ms, but at the open the slowest took 8.9 seconds. No candle was harmed, probably because that delay did not fall on the end of a minute, where the limit was five seconds. At the close the slowest took 4.3.

**Each row is a single run, and the setups differ in more than connections.** The runs with 16 also had more partitions and workers, and ran at a lower priority on the laptop. They show that one setup got through and the other did not. They do not show how much each change contributes.

#### The whole day

Played in three parts, to keep Kafka's data on a nearly full disk small. 4 partitions, 4 workers per group, 32 connections.

| New York time | Trades | Messages | Publisher, trades a second | Candle, quote and indicator workers, trades a second | Candles equal |
|---|---:|---:|---:|---:|---:|
| 4 to 11 AM | 2,005,508 | 1,418,720 | 5,688 | 19,300, 22,900, 17,200 | 223,521 of 223,521 |
| 11 AM to 2 PM | 2,451,448 | 1,654,890 | 1,338 | 20,400, 26,500, 16,400 | 378,030 of 378,030 |
| 2 to 8 PM | 2,581,525 | 1,668,176 | 3,021 | 48,300, 62,600, 41,300 | 303,695 of 303,695 |
| **Together** | **7,038,481** | **4,741,786** | | | **905,246 of 905,246** |

No trade was late and none was refused. The last price, size and five-trade average of every stock in Redis were right too, at the end of every replay on this page that finished.

**Read the speeds as "at least".** Other programs were compiling and testing on the laptop, and its load average was between 13 and 96. The publisher used 0.23 to 0.31 ms of processor time for each message, so one process cannot get past 3,200 to 4,400 messages a second. The battery also ran out between the publishing and the reading of the first part. The laptop slept for 21 minutes and the run went on after it.

**Two workers starting on an empty database can stop each other.** Both create the candle table at once and PostgreSQL refuses one. Compose creates the table beforehand, and so does this script now.

### A later check, December 26

This is commit `220a2db`. Later commits changed when a candle counts as complete, how many records a worker reads at a time and what the publisher marks as a gap. [The runs of December 27](#before-and-now-december-27) are with those.

Everything above in this part ran on older code. In commit `220a2db` minutes close by the exchange's own watermarks, the publisher sends without waiting for each confirmation, a topic has 8 partitions, and each group has 2 workers with fixed names. These runs are from the same laptop, December 26, 2026, 11:19 AM to 12:02 PM Pacific. It was as busy as before, with a load average of 22 to 50, so the times are not capacities.

| Run | Before | Now |
|---|---|---|
| Real publisher, 4 connections, 3,000 trades a second for 140 s | Never kept up, 0 of 432 candles right (cloud machine) | Kept up in 2 of 2, **384 of 384 right**, 99% in Kafka within 0.12 s |
| Nasdaq close at its own speed, 4 connections | 20,018 of 23,117 right, slowest message 16.1 s | **23,117 of 23,117 right**, slowest message 0.55 s |
| Nasdaq, 3:50 to 4:01 PM, as fast as it goes | – | **40,672 of 40,672 right**, all complete. 709,754 trades published at 9,700 a second and read at 20,200 or more |
| 8,000 a second, 8 partitions, 2 workers per group | – | Kept up, 144 of 144 right |

The first of the two publisher runs used one partition and one worker per group, the second 8 and 2. Each Nasdaq row is a single run.

**Three runs at 8,000 a second with all three workers killed once** (one partition, one worker per group) stored 528 of 528 correct candles:

| Killed | Reading again after | Caught up after | Before, on the cloud machine |
|---|---:|---:|---:|
| Candles | 1.7–2.2 s | 6.6–16.3 s | 18.9–29.8 s |
| Quotes | 1.6–2.2 s | 1.6–3.1 s | 13.7–14.3 s |
| Indicators | 1.4–2.0 s | 3.0–5.7 s | 19.2–22.6 s |

The two machines differ, so only the missing ten-second wait is certain. The candle worker read 99,000 to 229,000 trades again. A further kill was meant to hit the middle of a write, but came just after the last row. The new worker read 359,000 trades again, needed 23.5 seconds, and all 48 candles were right.

**No wrong candle claimed to be complete, because none was wrong.** Not every right one claimed it either. In runs whose publisher stopped before the end, the last minute is right but marked `clock`: no watermark confirmed it. At the Nasdaq close that left 20,472 of the 23,117 complete.
