# Architecture

Trades from four exchanges go into one Kafka topic. Three groups of workers read that topic separately: one builds candles for PostgreSQL, one keeps the last price in Redis, one keeps indicators in Redis. FastAPI reads both stores.

The part worth your time is the first section: how the candle worker decides which Kafka offset is safe to commit.

## The offset rule

A candle is written once, when its minute is over. Until then its trades are only in the worker's memory. If the worker told Kafka "I have read up to here" and then crashed, those trades would be gone. So:

> **Commit the smallest offset that an unwritten candle still needs. If no candle is waiting, commit the next offset to read.**

The code is [25 lines](../services/consumer/offsets.py). Only the candle worker holds offsets back this way. It keeps one number for each open candle, the offset of its first trade, however many trades follow.

### A worked example

One partition, two markets, records read one at a time. Here a minute closes when a trade arrives that is stamped at least five seconds after the minute's end. (A live worker that has caught up also closes it by the real clock.) A Kafka commit names the **next** offset to read.

| Offset | Trade | Candles still open, with their first offset | Commit |
|---:|---|---|---:|
| 40 | BTC 12:00:50 | BTC 12:00 → 40 | 40 |
| 41 | ETH 12:00:55 | BTC 12:00 → 40, ETH 12:00 → 41 | 40 |
| 42 | BTC 12:01:02 | BTC 12:00 → 40, ETH 12:00 → 41, BTC 12:01 → 42 | 40 |
| 43 | ETH 12:00:58 | the same three | 40 |
| 44 | ETH 12:01:06 | BTC 12:01 → 42, ETH 12:01 → 44 | **42** |

Offset 44 closes 12:00. Both 12:00 candles are written, and only then does the commit move. It moves to 42 and not to 45, because the BTC candle for 12:01 needs the trade at 42. That is why the rule takes a minimum: open minutes overlap.

Now stop the worker at the worst moments:

| Killed | Where the next worker starts | What happens |
|---|---|---|
| Before the 12:00 candles are written | 40 | It reads 40 to 44 again and writes both candles. |
| After they are written, before the commit | 40 | It builds the same two candles again. The table already has rows with those keys and ignores the second ones. |
| After the commit of 42 | 42 | It reads 43 again, a 12:00 trade, and builds an ETH candle for 12:00 from **one** trade instead of two. The table already has the full one and ignores it. |

The last row is why the insert is `ON CONFLICT DO NOTHING` and not an update. An update would replace the complete candle with the partial one. The primary key is exchange, product and minute.

[The crash test](RECOVERY.md) kills a real worker at the first two points, against a real Kafka and PostgreSQL, with one market. [CI](../.github/workflows/ci.yml) repeats it. No test covers the third.

## What this does not protect

- **Trades that never reached Kafka.** After a lost connection the feed starts again from the present. The missed trades are not fetched later, and the candle for that minute is not marked as incomplete. Nothing can correct a candle once it is stored.
- **A slow exchange next to a fast one.** All markets in a partition share one clock, the latest trade time seen. A new topic has eight partitions, and of the 48 markets between 3 and 11 share each clock. A trade stamped 12:01:05 on one exchange closes 12:00 for all markets of its partition, and a 12:00 trade that comes later from another is dropped and counted as late. Trades stamped up to five minutes ahead are accepted, so one wrong clock can close several minutes for every market of its partition, and their trades are dropped until real time catches up. There is no alert for this. The [recorded live run](results/kafka-live.json) had no late trades among 3,642, but it lasted under three minutes.
- **The same decision about late trades after a crash.** The time up to which minutes are closed is not saved. If a minute was closed by the real clock, a trade that was dropped as late can be accepted when it is read again. If that market had no candle for the minute, it now gets one from that trade alone.
- **A write to Kafka that fails, or a restart of the ingestion process.** The message in hand is dropped.
- **A minute split over two partitions.** Changing the number of partitions while minutes are open can split a candle between two workers. Flux never changes it by itself. [How to do it by hand](OPERATIONS.md#more-partitions).
- **Expired data.** Kafka must still hold the offsets that the worker goes back to.

Delivery is at least once. Kafka and PostgreSQL do not share a transaction.

## The whole path

```mermaid
flowchart LR
    F[Coinbase, Kraken, Bitstamp, Bitfinex] -->|WebSockets| I[Ingestion]
    I -->|keyed by exchange and product| K[[market_trades]]
    K --> C[candle_builder]
    K --> R[raw_consumer]
    K --> E[indicator_engine]
    C -->|finished minutes| P[(PostgreSQL)]
    R -->|last price and size| S[(Redis)]
    E -->|ten indicators| S
    P --> A[FastAPI]
    S --> A
```

A record that any group cannot read goes to a second topic, `market_trades.dlq`.

### Into Kafka

Each exchange has an [adapter](../services/ingestion/exchanges/base.py) that reconnects with growing pauses, from 1 to 60 seconds. It turns the exchange's message into one [common format](../services/market_data/models.py), groups trades by product and waits until Kafka has confirmed them before it reads on. [Exchange feeds](EXCHANGES.md) lists how the four differ.

### Out of Kafka

[BaseConsumer](../services/consumer/base_consumer.py) reads up to 500 records at a time, processes them, writes, and then commits at most once.

| What arrives or fails | What the worker does |
|---|---|
| A good record | Processes every trade in it. |
| A record that is not valid, or a trade more than five minutes ahead of its Kafka timestamp | Sends it to the dead-letter topic, waits for the confirmation, moves on. |
| A database, Redis or commit error | Stops. The next start reads again from the last commit. |
| Another worker joins or leaves while a batch is running | Finishes the batch and commits it, then lets go of its partitions. After 20 seconds it gives up and stops without committing. |

A failed candle write is tried five times on the same database connection. If the connection itself is lost, the tries fail and the worker stops. Production Compose starts it again. `run.py` does not: it stops all its processes.

### Several workers

Each group can have several workers. Kafka gives every partition to exactly one of them, and a market's key always leads to the same partition, so **one worker sees all trades of a market**. `run.py` starts two copies of the workers (`WORKER_COPIES`), and production Compose runs two containers for each group. Copies beyond the number of partitions stand by.

**Each copy has a fixed name**, `WORKER_NAME`. A worker that is killed and started again under its name gets its partitions back at once, and the others notice nothing. Without a name Kafka waits ten seconds to be sure that the old one is dead. It still waits that long when a worker does not come back, or was stopped for good.

Two workers with one name would push each other out for ever. The first one therefore stops, and its error names the group and the setting. If something restarts it, it takes the name back and the other one stops, so the logs keep repeating the error until the names differ.

When a worker joins or leaves for good, Kafka shares out all partitions again. Every worker finishes its batch, forgets its open minutes and reads them again from the last commit, like after a restart. Indicators [warm up again](INDICATORS.md) in every market. [A test](../tests/test_worker_group.py) changes the group five times during 30 minutes of made-up trades and compares every candle.

### Candles

The [live worker](../services/consumer/ticker_consumer.py) and the [offline replay](CSV.md) use the same [candle code](../services/market_data/candles.py).

- The minute comes from the exchange's trade time, not from the time of arrival. Open and close are the first and last trade by that time. If two trades have the same time, their IDs are compared as text, so `1000` counts as earlier than `999`.
- A repeated trade ID within an open minute is skipped.
- When the worker has reached the last end offset that Kafka told it, it also uses the real clock, so a quiet market's minute closes too. If Kafka stops answering, that offset is old, and a minute can close too early.
- A minute without trades has no row. A stopping worker does not write its unfinished minutes.

### Prices and indicators

These two workers write the last value in Kafka order to Redis and commit. That can be an older trade than the one before it. A repeat of one of the last 65,536 trades is skipped. A restart empties the indicators' history, and they [warm up again](INDICATORS.md). Price and indicators can come from different trades.

### Reading

| Route | Result |
|---|---|
| `GET /candles/{product}/{1m,5m,15m,1h}` | Newest first, up to 1,000. `before` pages back. Longer bars are built from the minute rows, and the newest can be partial. |
| `GET /markets` | The configured exchanges and products |
| `GET /health`, `GET /ready` | The process is alive; both stores answer |
| `WS /crypto/{product}`, `WS /indicators/{product}` | Newest values, from [one read loop per market](WEBSOCKETS.md) |

Add `?exchange=kraken` to choose an exchange. The default is `coinbase`.

## Watching it run

**No lag does not mean that everything is stored.** The candle worker can have read every record while the trades of the open minutes are only in memory. `consumer_pinned_offsets` shows how many offsets it is holding back. [Reading the dashboard](TELEMETRY.md) covers the rest.
