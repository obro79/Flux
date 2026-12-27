# Architecture

Trades from four exchanges go into one Kafka topic. Three groups of workers read that topic separately: one builds candles for PostgreSQL, one keeps the last price in Redis, one keeps indicators in Redis. FastAPI reads both stores.

The part worth your time is the first section: how the candle worker survives a crash, corrects a candle and marks one that can be wrong. It has [exceptions](#what-this-does-not-protect), and they are listed.

## Every candle is right, or says that it may not be

A candle can lack trades. The connection to the exchange was lost, or a trade came too late. So the API says of each candle whether it is `complete`, and if not, why:

| Reason | What happened |
|---|---|
| `gap` | The feed was lost during this minute or before the time for its late trades was over, or Kafka records that could belong to it cannot be read any more |
| `late` | Trades came after the minute was settled. `late_trades` says how many are missing |
| `clock` | The exchange's feed has not confirmed that the minute and the time for late trades are over. The clock ended it instead |
| `unchecked` | The row was stored by a version of Flux that did not keep track |
| `unfinished` | Its time is not over, or ended only about a minute ago. A trade that comes now still corrects it |

**So a one-minute candle can be read about 6 seconds after its end, and is complete about a minute later.** Only a trade that comes even later can still take `complete` away again. Until it arrives, nobody can know of it.

### What the exchange's own feed says

The ingestion process puts two more kinds of record into the topic, [between the trades](../services/market_data/models.py):

- A **watermark**: every trade that the exchange had sent on this connection by time T is before this record.
- A **lost connection**, from A to B. After a restart of the ingestion process A is unknown, and the last watermark takes its place. It marks the minutes that it touches. It also marks the ones before that were not settled yet at A, normally one, because their last trades can have been on their way.

Each exchange closes its own minutes with its own watermarks. An exchange whose clock runs ahead no longer closes minutes for the others.

A minute goes through three stages:

| Stage | Begins | A trade of this minute |
|---|---|---|
| **Open** | with its first trade | is kept in memory only |
| **Closed** | when a watermark is 5 seconds past the minute's end. The candle is stored | corrects the stored candle |
| **Settled** | when a watermark is one more minute further. Only now can the candle be `complete` | is refused, and counted on the stored candle |

If the watermarks stop, the clock closes the minute 30 seconds after its end and marks it `clock`. If they come back, the mark goes away. Five minutes after its end, the clock settles it in any case. A candle that the feed had closed but not settled by then also says `clock`, until a watermark comes that far. The clock is the time on the newest Kafka record, which the publisher puts there, or the real time once the worker has read everything.

### The offset rule

Until a minute is settled, the worker may need its trades again. If it told Kafka "I have read up to here" and then crashed, they would be gone. So:

> **Commit the smallest offset that a candle which is not settled still needs. If there is none, commit the next offset to read.**

The code is [25 lines](../services/consumer/offsets.py). It keeps one number for each open minute of an exchange, the offset of its first trade, however many trades and markets follow. The price of corrections is that a restarted worker reads about two minutes again, not one.

### The range rule

A restarted worker can hold less of a minute than the table does. A correction must never replace a full candle with a partial one. So each row also says which Kafka records it was made from:

> **A candle holds every trade of its minute in the records `first_offset` to `next_offset` − 1. A new candle replaces the stored one only if its range holds the whole stored range.**

This is safe because a larger range of the same records cannot have fewer trades. It does not matter which worker writes, how often, or in what order:

| The new range | What happens |
|---|---|
| Holds the stored range | It has every trade that the stored candle has. It replaces it. |
| Lies inside the stored range | It may lack trades. The stored candle stays. |
| Neither, or it comes from another partition | Each may have trades that the other lacks. The stored candle stays and is marked `gap`. |

PostgreSQL decides this in the same statement that writes, so two workers cannot get between the check and the write. A refused trade is counted only if its offset is not in the range yet, and moves `next_offset` past it. So a trade that is read twice is counted once.

A row that is missing has no range to compare with. Two things protect that case. Offsets are held until a minute is settled, so a worker that starts again has all trades of every minute that is not. And the times up to which each exchange is closed and settled are stored in `feed_state`, after the candles and before the Kafka commit, so the next worker refuses the same trades as the last one. The API reads there whether a minute is settled, so no candle has to be written a second time for it.

### A worked example

One exchange, one partition, records read one at a time. A Kafka commit names the **next** offset to read. The brackets are the ranges, without their end.

| Offset | Record | Stored after it | Commit |
|---:|---|---|---:|
| 40 | BTC 12:00:50 | | 40 |
| 41 | ETH 12:00:55 | | 40 |
| 42 | BTC 12:01:02 | | 40 |
| 43 | Watermark 12:01:06 | BTC 12:00 [40, 44), ETH 12:00 [41, 44) with one trade | 40 |
| 44 | ETH 12:00:58, late | ETH 12:00 [41, 45) with **two** trades | 40 |
| 45 | Watermark 12:02:06 | BTC 12:01 [42, 46) | **42** |
| 46 | ETH 12:00:59, too late | ETH 12:00 [41, 47), still two trades and `late_trades` 1 | 42 |

Offset 43 closes 12:00. Offset 45 closes 12:01 and settles 12:00. Only then are the 12:00 candles complete, and only then does the commit move. It moves to 42 and not to 46, because the BTC candle for 12:01 can still be corrected.

Now stop the worker at the worst moments:

| Killed | Where the next worker starts | What happens |
|---|---|---|
| Before the 12:00 candles are written | 40 | It reads everything again and writes both. |
| After ETH was corrected at 44 | 40 | At 43 it has the ETH candle with **one** trade, range [41, 44). The stored [41, 45) is larger and stays. At 44 the ranges are equal, and it writes the same candle again. |
| After the commit of 42 | 42 | It reads 44 again, an ETH trade for 12:00, and not 41. A candle from it would have **one** trade. But `feed_state` says that 12:00 is settled, so the trade is refused. It is not counted either: 44 is inside the stored range [41, 45). |
| After the late trade was counted at 46, before the commit | 42 | It refuses 46 again. The stored range already ends at 47, so the count stays 1. |

### How this is tested

- [One test](../tests/test_ticker_consumer.py) runs this example and kills the worker at every record: before the write, before the commit and after it.
- [The crash test](RECOVERY.md) kills a real worker with SIGKILL nine times against a real Kafka and PostgreSQL, also after the commit. [CI](../.github/workflows/ci.yml) repeats it.
- [A random test](../scripts/random_candles.py) makes up feeds with late and repeated trades, lost connections, unreadable records, records that Kafka deletes although they are still needed, clocks that are wrong or are set, two publishers at once, one that dies between two sends and a topic that gets a second partition, also while the publisher's clock is behind. It kills and pauses workers between any two steps, lets a paused one go on writing after another took over, and lets the database fail. After every batch and every kill it compares each candle that claims to be complete with one made from the full list of trades. A trade that comes after its minute was settled is never lost there, because of [the limits below](#what-this-does-not-protect), and a candle may lack it until the worker has read it. In [20,000 runs](results/random-candles.json) on December 27, with 33,902 kills, 23,727 of 188,199 candles were wrong. All of them said so. In these the table is a stand-in in memory, which [a test](../tests/test_database.py) compares with the real one. 1,500 more runs used PostgreSQL, with 1,740 of 13,859 candles wrong, all marked.

## What this does not protect

A candle can be wrong **without a mark** in these cases:

- **The feed is wrong about itself.** If an exchange leaves trades out without closing the connection, or its clock or that of the ingestion host is off by more than 5 seconds around a lost connection, nobody notices. [The feeds](EXCHANGES.md) differ in what they promise. A clock of the ingestion host that is *set* while it runs is noticed. Every minute between the old and the new time is then a `gap`.
- **An exchange's clock is more than a minute behind**, or the ingestion host's is always more than a minute ahead. Trades then come after their minute is settled. A candle claims to be complete until the first such trade arrives, and is marked `late` from then on. If all its trades are that late, the first one makes the candle, and it claims to be complete until the second. With less than a minute, the candle is `unfinished` while the trades come. The same can happen for the minutes that the ingestion host's clock was ahead, if the ingestion process and the worker are both restarted while it is put right.
- **The ingestion process rejects a trade** because a field is invalid. It counts this in its metrics, but not on the candle.
- **A trade that would have come after its minute was settled, and was lost.** A lost connection, an unreadable record or a deleted one marks every minute that is not settled. A trade that is later than that is `late` when it comes. If it never comes, nobody can know of it, and the candle claims to be complete for good. The same holds, until it arrives, for a late trade that a stuck ingestion process still has while a second one already sends watermarks.
- **PostgreSQL goes back in time**, from a backup or by a failover that lost rows, while Kafka's commit stays. Move the group's offset back to before the backup, or the rows in between stay missing and the minute at the edge can be partial. The same holds for moving offsets by hand and for a topic that was deleted and made again.
- **Kafka loses records that it had confirmed**, for example when the only broker's host loses power. New records then get the same offsets. A running worker notices if it asks Kafka before new records have reached its old position, and marks its candles. If it asks later, or starts afterwards, it does not.

A minute **without a row** had no trades, or none arrived. `feed_gaps` has the times of all lost connections. Longer bars look there, so a lost minute inside them is marked. The one-minute route shows only the rows that exist.

A mark can also be **too careful**:

- One unreadable record marks every minute that is not settled, and five more. A lost connection marks all products of its exchange, and so does a market that the exchange confirms only after half a minute.
- A lost connection also marks the minute before it, although most often nothing of that minute was on its way. If the clock of the ingestion host is set or the topic gets more partitions, it marks one minute more than needed, and about six more if that clock is then more than five seconds behind the exchange's.
- A repeat of a trade that comes after its minute is settled counts as late, because the IDs are forgotten by then.
- The demo publisher sends no watermarks, so its candles are always marked `clock`.
- If the topic gets more partitions while a minute is open, its trades can end up in two of them. The ingestion process marks that minute and the one before it. Flux never does this by itself. [How to do it by hand](OPERATIONS.md#more-partitions).

Missed trades are not fetched later. Kafka must still hold the offsets that a worker goes back to. If it does not, the candles that could be affected are marked `gap`, also when a worker that is running has fallen that far behind.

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

Each exchange has an [adapter](../services/ingestion/exchanges/base.py) that reconnects with growing pauses, from 1 to 60 seconds. It turns the exchange's message into one [common format](../services/market_data/models.py), groups trades by product and sends them without waiting for each confirmation, at most 1,000 at a time. Once a second it asks the exchange how far the feed is complete, and when Kafka has confirmed everything up to there, it writes a watermark to every partition. [Exchange feeds](EXCHANGES.md) lists how the four differ.

### Out of Kafka

[BaseConsumer](../services/consumer/base_consumer.py) reads up to 2,000 records at a time, processes them, writes, and then commits at most once.

| What arrives or fails | What the worker does |
|---|---|
| A good record | Processes every trade in it. |
| A record that is not valid, or a trade more than five minutes ahead of its Kafka timestamp | Sends it to the dead-letter topic, waits for the confirmation, moves on. The candle worker marks the minutes that it could belong to. |
| A database, Redis or commit error | Stops. The next start reads again from the last commit. |
| Another worker joins or leaves while a batch is running | Finishes the batch and commits it, then lets go of its partitions. After 20 seconds it gives up and stops without committing. |

A failed candle write is tried five times, with a new database connection if the old one is lost. Then the worker stops. Production Compose starts it again. `run.py` does not: it stops all its processes.

### Several workers

Each group can have several workers. Kafka gives every partition to exactly one of them, and a market's key always leads to the same partition, so **one worker sees all trades of a market**. `run.py` starts two copies of the workers (`WORKER_COPIES`), and production Compose runs two containers for each group. Copies beyond the number of partitions stand by.

**Each copy has a fixed name**, `WORKER_NAME`. A worker that is killed and started again under its name gets its partitions back at once, and the others notice nothing. Without a name Kafka waits ten seconds to be sure that the old one is dead. It still waits that long when a worker does not come back, or was stopped for good.

Two workers with one name would push each other out for ever. The first one therefore stops, and its error names the group and the setting. If something restarts it, it takes the name back and the other one stops, so the logs keep repeating the error until the names differ.

**Each partition closes its minutes alone.** The records about the feed go to every partition, so a worker needs nothing from the others, and one that is behind does not hold them up. `feed_state` has a row for each exchange and partition.

When a worker joins or leaves for good, Kafka shares out all partitions again. Every worker finishes its batch, forgets the minutes that are not settled and reads them again from the last commit, like after a restart. Indicators [warm up again](INDICATORS.md) in every market. [A test](../tests/test_worker_group.py) changes the group five times during 30 minutes of made-up trades and compares every candle.

### Candles

The [live worker](../services/consumer/ticker_consumer.py) and the [offline replay](CSV.md) share the [arithmetic of a candle](../services/market_data/candles.py). They end a minute differently: the replay when a later trade has come, the live worker by the watermarks.

- The minute comes from the exchange's trade time, not from the time of arrival. Open and close are the first and last trade by that time. If two trades have the same time, their IDs are compared as text, so `1000` counts as earlier than `999`.
- A repeated trade ID is skipped until the minute is settled.
- Before the worker uses the real clock it asks Kafka for its newest offset, and only counts as caught up if it has read that far. If Kafka does not answer, the worker stops.
- A minute without trades has no row. A stopping worker does not write its open minutes.

### Prices and indicators

These two workers write the last value in Kafka order to Redis and commit. That can be an older trade than the one before it. A repeat of one of the last 65,536 trades is skipped. A restart empties the indicators' history, and they [warm up again](INDICATORS.md). Price and indicators can come from different trades.

### Reading

| Route | Result |
|---|---|
| `GET /candles/{product}/{1m,5m,15m,1h}` | Newest first, up to 1,000. `before` pages back. Each has `complete`, `reasons` and `late_trades`. Longer bars are built from the minute rows, and one that is not over yet says `unfinished`. |
| `GET /markets` | The configured exchanges and products |
| `GET /health`, `GET /ready` | The process is alive; both stores answer |
| `WS /crypto/{product}`, `WS /indicators/{product}` | Newest values, from [one read loop per market](WEBSOCKETS.md) |

Add `?exchange=kraken` to choose an exchange. The default is `coinbase`.

## Watching it run

**No lag does not mean that everything is stored.** The candle worker can have read every record while the trades of the open minutes are only in memory. `consumer_pinned_offsets` shows how many offsets it is holding back, normally about two minutes of records. [Reading the dashboard](TELEMETRY.md) covers the rest.
