import asyncio
import threading
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, Mock, patch

import psycopg2
import pytest
from aiokafka import TopicPartition
from tenacity import RetryError, stop_after_attempt, wait_none

from scripts.random_candles import FakeTable
from services.consumer.offsets import OffsetTracker
from services.consumer.ticker_consumer import PartitionState, TickerConsumer
from services.database.database import Database
from services.market_data.candles import CandleAggregator, LiveCandles, minute_bucket
from services.market_data.models import ConnectionLost, MarketTradeMessage, Trade, Watermark

TP = TopicPartition("market_trades", 0)


def trade_at(
    timestamp: str,
    *,
    exchange: str = "coinbase",
    product_id: str = "BTC-USD",
    trade_id: str = "1",
    price: float = 100.0,
    size: float = 1.0,
    side: str = "BUY",
) -> Trade:
    return Trade(
        exchange=exchange,
        trade_id=trade_id,
        product_id=product_id,
        price=price,
        size=size,
        side=side,
        time=datetime.fromisoformat(timestamp.replace("Z", "+00:00")),
    )


class FakeDatabase(FakeTable):
    """The rows in the order in which they were first stored."""

    @property
    def rows(self) -> list[dict[str, object]]:
        return list(self.dump().values())


def test_minute_bucket_normalizes_to_utc() -> None:
    timestamp = datetime.fromisoformat("2026-04-13T15:39:42-07:00")
    assert minute_bucket(timestamp) == datetime(2026, 4, 13, 22, 39, tzinfo=timezone.utc)


def test_candle_aggregator_separates_products_and_minutes() -> None:
    aggregator = CandleAggregator()
    aggregator.add_trade(trade_at("2026-04-13T22:39:10Z", product_id="BTC-USD", trade_id="1", price=10, size=1))
    aggregator.add_trade(trade_at("2026-04-13T22:39:40Z", product_id="ETH-USD", trade_id="2", price=20, size=2))
    aggregator.add_trade(trade_at("2026-04-13T22:40:01Z", product_id="BTC-USD", trade_id="3", price=11, size=3))

    candles = aggregator.flush_all()

    assert [(c["exchange"], c["product_id"], c["timestamp"]) for c in candles] == [
        ("coinbase", "BTC-USD", datetime(2026, 4, 13, 22, 39, tzinfo=timezone.utc)),
        ("coinbase", "BTC-USD", datetime(2026, 4, 13, 22, 40, tzinfo=timezone.utc)),
        ("coinbase", "ETH-USD", datetime(2026, 4, 13, 22, 39, tzinfo=timezone.utc)),
    ]


def test_candle_aggregator_separates_exchanges() -> None:
    aggregator = CandleAggregator()
    aggregator.add_trade(trade_at("2026-04-13T22:39:10Z", exchange="coinbase", trade_id="1", price=10))
    aggregator.add_trade(trade_at("2026-04-13T22:39:20Z", exchange="kraken", trade_id="2", price=20))

    candles = aggregator.flush_all()

    assert [(c["exchange"], c["product_id"]) for c in candles] == [
        ("coinbase", "BTC-USD"),
        ("kraken", "BTC-USD"),
    ]


def test_out_of_order_trades_use_trade_times_for_open_and_close() -> None:
    aggregator = CandleAggregator()
    aggregator.add_trade(trade_at("2026-04-13T22:39:20Z", trade_id="2", price=105, size=2))
    aggregator.add_trade(trade_at("2026-04-13T22:39:05Z", trade_id="1", price=100, size=1))
    aggregator.add_trade(trade_at("2026-04-13T22:39:50Z", trade_id="3", price=103, size=3))

    candle = aggregator.flush_all()[0]

    assert candle["open"] == 100
    assert candle["high"] == 105
    assert candle["low"] == 100
    assert candle["close"] == 103
    assert candle["volume"] == 6


def test_flush_ready_waits_for_grace_period() -> None:
    aggregator = CandleAggregator(grace_period=timedelta(seconds=5))
    aggregator.add_trade(trade_at("2026-04-13T22:39:59Z", trade_id="1", price=100, size=1))

    assert aggregator.flush_ready(now=datetime(2026, 4, 13, 22, 40, 4, tzinfo=timezone.utc)) == []

    candles = aggregator.flush_ready(now=datetime(2026, 4, 13, 22, 40, 5, tzinfo=timezone.utc))
    assert len(candles) == 1
    assert candles[0]["timestamp"] == datetime(2026, 4, 13, 22, 39, tzinfo=timezone.utc)


def make_consumer(db):
    """A consumer that has read one of the two records Kafka holds, until read_everything()."""
    with patch("services.consumer.ticker_consumer.BaseConsumer.__init__", return_value=None):
        consumer = TickerConsumer(db=db)
    consumer._offsets = OffsetTracker()
    consumer._offsets.processed = defaultdict(lambda: 1)
    consumer.consumer = Mock(end_offsets=AsyncMock(side_effect=lambda tps: dict.fromkeys(tps, 2)))
    consumer._record = SimpleNamespace(offset=0, timestamp=None)
    consumer.current_partition = TP
    consumer._partitions = defaultdict(PartitionState)  # As if opened at the start of the topic.
    return consumer


async def feed_says(consumer, through, *, exchange="coinbase"):
    """The exchange's own word that everything up to this time has been read."""
    await consumer.process_feed_state(Watermark(exchange=exchange, through=through))


def read_everything(consumer):
    consumer._offsets.processed = defaultdict(lambda: 2)


def next_record(consumer):
    """Move on to the next Kafka record, as the base class does."""
    consumer._record = SimpleNamespace(offset=consumer._record.offset + 1, timestamp=None)
    consumer._offsets.processed = {TP: consumer._record.offset + 1}
    consumer.consumer.end_offsets = AsyncMock(return_value={TP: 10**6})


def test_late_trade_corrects_the_stored_candle_until_the_minute_is_settled() -> None:
    async def run():
        db = FakeDatabase()
        consumer = make_consumer(db)
        await consumer.process_trade(trade_at("2026-04-13T22:39:10Z", trade_id="1", price=100, size=1))
        await feed_says(consumer, "2026-04-13T22:40:05Z")
        await consumer.on_batch_end()
        [candle] = db.rows
        # Right so far, but a trade can still change it, so it does not claim to be complete.
        assert (candle["close"], candle["volume"], candle["complete"]) == (100, 1, False)

        next_record(consumer)
        await consumer.process_trade(trade_at("2026-04-13T22:39:20Z", trade_id="2", price=101, size=2))
        await consumer.on_batch_end()
        [candle] = db.rows
        assert (candle["open"], candle["close"], candle["volume"], candle["complete"]) == (100, 101, 3, False)
        assert consumer._offsets.committable() == {TP: 0}  # Its trades are still needed for the next correction.

        next_record(consumer)
        await feed_says(consumer, "2026-04-13T22:41:05Z")
        await consumer.on_batch_end()
        assert consumer._offsets.committable() == {TP: 3}
        assert db.rows[0]["complete"]

        for _ in range(2):  # Read twice, as after a crash before the commit. It counts once.
            consumer._record = SimpleNamespace(offset=2, timestamp=None)
            next_record(consumer)
            await consumer.process_trade(trade_at("2026-04-13T22:39:30Z", trade_id="3", price=500, size=9))
            await consumer.on_batch_end()
            [candle] = db.rows
            assert (candle["close"], candle["volume"], candle["late_trades"]) == (101, 3, 1)
            assert not candle["complete"]

    asyncio.run(run())


def test_trade_for_a_settled_minute_without_a_candle_makes_one() -> None:
    async def run():
        db = FakeDatabase()
        consumer = make_consumer(db)
        await feed_says(consumer, "2026-04-13T22:45:00Z")
        await consumer.on_batch_end()
        next_record(consumer)
        await consumer.process_trade(trade_at("2026-04-13T22:39:20Z", trade_id="1", price=101, size=2))
        await consumer.on_batch_end()
        [candle] = db.rows
        assert (candle["close"], candle["trades"], candle["complete"]) == (101, 1, True)
        next_record(consumer)
        await consumer.process_trade(trade_at("2026-04-13T22:39:21Z", trade_id="2", price=102, size=2))
        await consumer.on_batch_end()
        [candle] = db.rows
        assert (candle["close"], candle["trades"], candle["late_trades"], candle["complete"]) == (101, 1, 1, False)

    asyncio.run(run())


def test_lost_connection_marks_the_minutes_it_touches_and_the_one_before_that_was_not_settled() -> None:
    """A trade of the minute before can have been on its way when the connection was lost. Later minutes are whole."""

    async def run():
        db = FakeDatabase()
        consumer = make_consumer(db)
        for minute in range(4):
            for exchange in ("coinbase", "kraken"):
                await consumer.process_trade(trade_at(f"2020-01-01T00:0{minute}:30Z", exchange=exchange))
        await feed_says(consumer, "2020-01-01T00:01:05Z")
        await consumer.on_batch_end()
        lost = ConnectionLost(exchange="coinbase", start="2020-01-01T00:01:20Z", end="2020-01-01T00:02:10Z")
        await consumer.process_feed_state(lost)
        await feed_says(consumer, "2020-01-01T00:05:05Z")
        await feed_says(consumer, "2020-01-01T00:05:05Z", exchange="kraken")
        await consumer.on_batch_end()
        marked = [(row["exchange"], row["timestamp"].minute) for row in db.rows if not row["complete"]]
        assert marked == [("coinbase", 0), ("coinbase", 1), ("coinbase", 2)]
        assert all(row["gap"] for row in db.rows if not row["complete"])

    asyncio.run(run())


@pytest.mark.parametrize(
    ("last", "marks"),
    [
        ("2020-01-01T00:01:04Z", [True, True, True, False]),
        # The first minute is closed. A late trade of it may still have been on its way.
        ("2020-01-01T00:01:40Z", [True, True, True, False]),
        ("2020-01-01T00:02:04Z", [True, True, True, False]),
        # Now it is settled, and nothing of it was expected any more.
        ("2020-01-01T00:02:05Z", [False, True, True, False]),
    ],
)
def test_restarted_publisher_loses_everything_since_its_last_watermark(last, marks) -> None:
    async def run():
        db = FakeDatabase()
        consumer = make_consumer(db)
        for minute in range(4):
            await consumer.process_trade(trade_at(f"2020-01-01T00:0{minute}:30Z"))
        await feed_says(consumer, last)
        await consumer.process_feed_state(ConnectionLost(exchange="coinbase", start=None, end="2020-01-01T00:02:50Z"))
        await feed_says(consumer, "2020-01-01T00:04:05Z")
        await consumer.on_batch_end()
        assert [row["gap"] for row in db.rows] == marks

    asyncio.run(run())


def record(item, partition, offset, sent):
    """A Kafka record with a trade, something the feed says of itself, or these bytes."""
    if isinstance(item, Trade):
        item = MarketTradeMessage.from_trades(exchange=item.exchange, trades=[item])
    stamp = int(datetime.fromisoformat(sent).timestamp() * 1000)
    value = item if isinstance(item, bytes) else item.model_dump_json().encode()
    return SimpleNamespace(topic=TP.topic, partition=partition, offset=offset, timestamp=stamp, value=value, key=None)


def starting_worker(db):
    """A worker that has not opened a partition yet. Kafka knows no commit of its group."""
    consumer = make_consumer(db)
    consumer.group_id = "candle_builder"
    ends = AsyncMock(side_effect=lambda partitions: dict.fromkeys(partitions, 10**6))
    consumer.consumer = AsyncMock(committed=AsyncMock(return_value=None), end_offsets=ends)
    consumer.dlq_producer = AsyncMock()
    consumer._offsets, consumer._partitions = OffsetTracker(), {}
    return consumer


def marked(db):
    return [row["timestamp"].minute for row in db.rows if row["gap"]]


def test_lost_connection_is_widened_by_the_grace_period_on_both_sides() -> None:
    """The clocks of a trade and of the publisher can differ by it. Here the difference crosses a minute.

    At the start it decides whether the minute before was settled.
    """

    async def run(start, end):
        db = FakeDatabase()
        consumer = make_consumer(db)
        for minute in range(4):
            await consumer.process_trade(trade_at(f"2020-01-01T00:0{minute}:30Z"))
        await feed_says(consumer, start)
        await consumer.process_feed_state(ConnectionLost(exchange="coinbase", start=start, end=end))
        await feed_says(consumer, "2020-01-01T00:05:05Z")
        await consumer.on_batch_end()
        return marked(db)

    assert asyncio.run(run("2020-01-01T00:02:04Z", "2020-01-01T00:02:20Z")) == [0, 1, 2]
    assert asyncio.run(run("2020-01-01T00:02:06Z", "2020-01-01T00:02:54Z")) == [1, 2]
    assert asyncio.run(run("2020-01-01T00:02:40Z", "2020-01-01T00:02:56Z")) == [1, 2, 3]


@pytest.mark.parametrize("known", [True, False])
def test_trade_that_was_on_its_way_when_everything_stopped_does_not_leave_a_complete_candle(known) -> None:
    """The minute was over and stored, and the outage is after it. Only its last trade never came."""

    async def run():
        db = FakeDatabase()
        consumer = starting_worker(db)
        last = "2020-01-01T00:01:10Z"
        start = last if known else None  # Not known if the publisher was restarted.
        for offset, (item, sent) in enumerate(
            [
                (trade_at("2020-01-01T00:00:10Z"), "2020-01-01T00:00:10Z"),
                (Watermark(exchange="coinbase", through=last), last),
                (ConnectionLost(exchange="coinbase", start=start, end="2020-01-01T00:01:40Z"), "2020-01-01T00:01:40Z"),
                (Watermark(exchange="coinbase", through="2020-01-01T00:09:00Z"), "2020-01-01T00:09:00Z"),
            ]
        ):
            await consumer._process_batch({TP: [record(item, 0, offset, sent)]})
        [candle] = db.rows
        assert candle["gap"] and not candle["complete"]

    asyncio.run(run())


def test_restart_after_the_publishers_clock_was_set_back_still_marks_the_outage() -> None:
    """Its clock was 65 seconds ahead, so the last watermark is later than the restart."""

    async def run():
        db = FakeDatabase()
        consumer = make_consumer(db)
        await consumer.process_trade(trade_at("2020-01-01T14:00:20Z"))
        await feed_says(consumer, "2020-01-01T14:01:54Z")
        await consumer.on_batch_end()
        next_record(consumer)
        await consumer.process_feed_state(ConnectionLost(exchange="coinbase", start=None, end="2020-01-01T14:00:58Z"))
        await consumer.on_batch_end()
        assert marked(db) == [0]

    asyncio.run(run())


def test_clock_set_back_marks_the_minutes_that_it_had_already_closed() -> None:
    """The publisher's clock was ten minutes ahead for a while. Trades of those ten minutes find them settled."""

    async def run():
        db = FakeDatabase()
        consumer = make_consumer(db)
        await feed_says(consumer, "2020-01-01T00:10:30Z")
        await consumer.on_batch_end()
        next_record(consumer)
        lost = ConnectionLost(exchange="coinbase", start="2020-01-01T00:10:30Z", end="2020-01-01T00:10:30Z")
        consumer._record.timestamp = int(datetime(2020, 1, 1, 0, 1, 0, tzinfo=timezone.utc).timestamp() * 1000)
        await consumer.process_feed_state(lost)
        for minute in (1, 5):
            await consumer.process_trade(trade_at(f"2020-01-01T00:0{minute}:10Z"))
        await consumer.on_batch_end()
        assert marked(db) == [1, 5]

    asyncio.run(run())


def test_word_of_a_second_publisher_does_not_hide_how_far_a_wrong_clock_went() -> None:
    """One publisher was ten minutes ahead and is gone. The other one is right, so its next watermark is an earlier one.

    Trades of those ten minutes still find them settled, and the lost connection that follows has to say so.
    """

    async def run():
        db = FakeDatabase()
        consumer = starting_worker(db)
        lost = ConnectionLost(exchange="coinbase", start="2020-01-01T00:01:01Z", end="2020-01-01T00:01:20Z")
        batches = [
            record(Watermark(exchange="coinbase", through="2020-01-01T00:10:30Z"), 0, 0, "2020-01-01T00:10:30Z"),
            record(Watermark(exchange="coinbase", through="2020-01-01T00:01:01Z"), 0, 1, "2020-01-01T00:01:01Z"),
            record(lost, 0, 2, "2020-01-01T00:01:20Z"),
            record(trade_at("2020-01-01T00:07:10Z"), 0, 3, "2020-01-01T00:07:11Z"),
        ]
        for item in batches:
            await consumer._process_batch({TP: [item]})
        [candle] = db.rows
        assert candle["gap"] and not candle["complete"]

    asyncio.run(run())


def test_clock_set_back_marks_those_minutes_also_after_a_restart() -> None:
    """Only the worker before this one read the wrong watermark. The lost connection says how far it went."""

    async def run():
        db = FakeDatabase()
        db.save_feed_state("", 0, *[datetime(2020, 1, 1, tzinfo=timezone.utc)] * 2)
        db.save_feed_state("coinbase", 0, *[datetime(2020, 1, 1, 0, m, tzinfo=timezone.utc) for m in (10, 9)])
        consumer = starting_worker(db)
        consumer.consumer.committed.return_value = 7
        lost = ConnectionLost(exchange="coinbase", start="2020-01-01T00:09:30Z", end="2020-01-01T00:10:30Z")
        batch = [record(lost, 0, 7, "2020-01-01T00:01:00Z")]
        for offset, minute in ((8, 0), (9, 5), (10, 8)):
            batch.append(record(trade_at(f"2020-01-01T00:0{minute}:10Z"), 0, offset, f"2020-01-01T00:0{minute}:11Z"))
        await consumer._process_batch({TP: batch})
        assert marked(db) == [0, 5, 8]
        far = ConnectionLost(exchange="coinbase", start=None, end="9999-12-31T23:59:59-01:00")
        await consumer._process_batch({TP: [record(far, 0, 11, "2020-01-01T00:09:12Z")]})

    asyncio.run(run())


def test_records_read_again_do_not_look_like_a_clock_that_was_set_back() -> None:
    """The worker before this one had read on, so what it closed is later than the lost connection."""

    async def run():
        db = FakeDatabase()
        db.save_feed_state("coinbase", 0, *[datetime(2020, 1, 1, 0, minute, tzinfo=timezone.utc) for minute in (3, 1)])
        consumer = make_consumer(db)
        consumer._partitions[TP].feeds["coinbase"] = LiveCandles(
            "coinbase", closed_to=datetime(2020, 1, 1, 0, 3, tzinfo=timezone.utc)
        )
        await consumer.process_feed_state(ConnectionLost(exchange="coinbase", start=None, end="2020-01-01T00:00:30Z"))
        await consumer.process_trade(trade_at("2020-01-01T00:02:10Z"))
        await feed_says(consumer, "2020-01-01T00:03:10Z")
        await consumer.on_batch_end()
        assert marked(db) == []

    asyncio.run(run())


def test_clock_that_was_wrong_when_the_topic_began_hides_no_gap() -> None:
    """No gap reaches back further than the first record of the partition, so its time must be right."""

    async def run():
        db = FakeDatabase()
        consumer = starting_worker(db)
        lost = ConnectionLost(exchange="coinbase", start="2020-01-01T00:01:20Z", end="2020-01-01T00:01:40Z")
        # Its trade is from before the partition began, if one believes the first record.
        early = record(trade_at("2020-01-01T00:00:10Z", exchange="kraken"), 0, 0, "2020-01-01T00:55:00Z")
        await consumer._process_batch({TP: [early]})
        assert ("kraken", minute_bucket(trade_at("2020-01-01T00:00:10Z").time)) in db.gaps
        batch = [
            record(trade_at("2020-01-01T00:01:10Z"), 0, 1, "2020-01-01T00:01:10Z"),
            record(lost, 0, 2, "2020-01-01T00:01:40Z"),
            record(Watermark(exchange="coinbase", through="2020-01-01T00:03:05Z"), 0, 3, "2020-01-01T00:03:05Z"),
        ]
        await consumer._process_batch({TP: batch})
        assert db.by_key["coinbase", "BTC-USD", datetime(2020, 1, 1, 0, 1, tzinfo=timezone.utc)]["gap"]
        assert db.gaps["kraken", datetime(1970, 1, 1, tzinfo=timezone.utc)].minute == 50

    asyncio.run(run())


def test_publisher_minutes_behind_does_not_make_a_candle_complete_before_its_late_trades() -> None:
    """The clock gives up after five minutes. The feed, four and a half minutes behind, has only just closed it."""

    async def run():
        db = FakeDatabase()
        consumer = starting_worker(db)
        batches = [
            record(trade_at("2020-01-01T00:00:10Z", trade_id="1"), 0, 0, "2020-01-01T00:04:40Z"),
            record(Watermark(exchange="coinbase", through="2020-01-01T00:01:05Z"), 0, 1, "2020-01-01T00:05:35Z"),
            record(Watermark(exchange="coinbase", through="2020-01-01T00:01:31Z"), 0, 2, "2020-01-01T00:06:01Z"),
            record(trade_at("2020-01-01T00:00:50Z", trade_id="2"), 0, 3, "2020-01-01T00:06:02Z"),
        ]
        for item in batches:
            await consumer._process_batch({TP: [item]})
            assert not any(row["complete"] for row in db.rows), item.offset

    asyncio.run(run())


@pytest.mark.parametrize("jump", [5, -2])
def test_records_that_kafka_loses_while_the_worker_runs_mark_its_candles(jump) -> None:
    """The oldest were deleted before they were read, or the newest are gone and their offsets are used again."""

    async def run():
        db = FakeDatabase()
        consumer = starting_worker(db)
        first = [
            record(trade_at("2020-01-01T00:00:10Z", trade_id="1"), 0, 0, "2020-01-01T00:00:10Z"),
            record(trade_at("2020-01-01T00:00:11Z", trade_id="2"), 0, 1, "2020-01-01T00:00:11Z"),
            record(trade_at("2020-01-01T00:00:12Z", trade_id="3"), 0, 2, "2020-01-01T00:00:12Z"),
        ]
        await consumer._process_batch({TP: first})
        rest = [
            record(trade_at("2020-01-01T00:00:50Z", trade_id="9"), 0, 3 + jump, "2020-01-01T00:00:50Z"),
            record(Watermark(exchange="coinbase", through="2020-01-01T00:02:05Z"), 0, 4 + jump, "2020-01-01T00:02:05Z"),
        ]
        await consumer._process_batch({TP: rest})
        [candle] = db.rows
        assert candle["gap"] and not candle["complete"] and candle["trades"] == 4
        # It cannot say that it was made from the records in between.
        assert candle["first_offset"] == 3 + jump

    asyncio.run(run())


def test_lost_records_mark_a_minute_when_the_worker_restarts_before_its_exchange_speaks_again() -> None:
    """The commit is then past the hole, so the next worker cannot see it."""

    async def run():
        db = FakeDatabase()
        consumer = starting_worker(db)
        closing = record(Watermark(exchange="coinbase", through="2020-01-01T00:10:06Z"), 0, 0, "2020-01-01T00:10:06Z")
        behind = record(Watermark(exchange="kraken", through="2020-01-01T00:01:00Z"), 0, 5, "2020-01-01T00:01:00Z")
        await consumer._process_batch({TP: [closing]})
        await consumer._process_batch({TP: [behind]})
        consumer.consumer.commit.assert_awaited_with({TP: 6})
        consumer = starting_worker(db)
        consumer.consumer.committed.return_value = 6
        rest = [
            record(trade_at("2020-01-01T00:10:50Z"), 0, 6, "2020-01-01T00:10:50Z"),
            record(Watermark(exchange="coinbase", through="2020-01-01T00:12:06Z"), 0, 7, "2020-01-01T00:12:06Z"),
        ]
        await consumer._process_batch({TP: rest})
        assert marked(db) == [10]

    asyncio.run(run())


def test_late_trade_in_a_new_partition_is_not_a_whole_candle() -> None:
    """The other trades of its minute are in the old partition, whose worker can be behind."""

    async def run():
        db = FakeDatabase()
        consumer = starting_worker(db)
        lost = ConnectionLost(exchange="coinbase", start="2020-01-01T00:08:01Z", end="2020-01-01T00:09:01Z")
        batch = [
            record(lost, 0, 0, "2020-01-01T00:09:01Z"),
            record(trade_at("2020-01-01T00:05:10Z"), 0, 1, "2020-01-01T00:09:02Z"),
            record(trade_at("2020-01-01T00:10:10Z"), 0, 2, "2020-01-01T00:10:11Z"),
            record(Watermark(exchange="coinbase", through="2020-01-01T00:12:06Z"), 0, 3, "2020-01-01T00:12:06Z"),
        ]
        await consumer._process_batch({TP: batch})
        assert marked(db) == [5]

    asyncio.run(run())


def test_new_partition_marks_the_minute_it_begins_in_also_when_the_publishers_clock_is_wrong() -> None:
    """The first trades of that minute are in the old partition. The gap that the publisher tells is ten minutes off."""

    async def run():
        db = FakeDatabase()
        consumer = starting_worker(db)
        lost = ConnectionLost(exchange="coinbase", start="2020-01-01T00:19:20Z", end="2020-01-01T00:20:21Z")
        batch = [
            record(trade_at("2020-01-01T00:10:19Z", exchange="kraken"), 0, 0, "2020-01-01T00:10:20Z"),
            record(trade_at("2020-01-01T00:10:20Z"), 0, 1, "2020-01-01T00:20:20Z"),
            record(lost, 0, 2, "2020-01-01T00:20:21Z"),
            record(Watermark(exchange="coinbase", through="2020-01-01T00:20:21Z"), 0, 3, "2020-01-01T00:20:21Z"),
        ]
        await consumer._process_batch({TP: batch})
        [candle] = [row for row in db.rows if row["exchange"] == "coinbase"]
        assert candle["gap"] and not candle["complete"]

    asyncio.run(run())


def test_first_trade_of_a_topic_can_be_from_just_before_the_border_of_a_minute() -> None:
    async def run():
        db = FakeDatabase()
        consumer = starting_worker(db)
        batch = [
            record(trade_at("2020-01-01T00:00:59.900Z"), 0, 0, "2020-01-01T00:01:00.100Z"),
            record(Watermark(exchange="coinbase", through="2020-01-01T00:02:06Z"), 0, 1, "2020-01-01T00:02:06Z"),
        ]
        await consumer._process_batch({TP: batch})
        [candle] = db.rows
        assert candle["complete"]

    asyncio.run(run())


def test_lost_records_also_mark_an_exchange_that_comes_only_later() -> None:
    """Nobody knows whose trades were in them, so the first minutes of a new exchange are in doubt too."""

    async def run():
        db = FakeDatabase()
        consumer = starting_worker(db)
        batch = [
            record(trade_at("2020-01-01T00:10:01Z"), 0, 0, "2020-01-01T00:10:01Z"),
            record(trade_at("2020-01-01T00:10:02Z", trade_id="2"), 0, 5, "2020-01-01T00:10:02Z"),
            record(trade_at("2020-01-01T00:10:20Z", exchange="kraken"), 0, 6, "2020-01-01T00:10:20Z"),
            record(Watermark(exchange="kraken", through="2020-01-01T00:12:06Z"), 0, 7, "2020-01-01T00:12:06Z"),
        ]
        for item in batch:
            await consumer._process_batch({TP: [item]})
        [candle] = [row for row in db.rows if row["exchange"] == "kraken"]
        assert candle["gap"] and not candle["complete"]

    asyncio.run(run())


def test_a_minute_closes_when_the_watermark_is_the_grace_period_past_its_end() -> None:
    async def run():
        db = FakeDatabase()
        consumer = starting_worker(db)
        await consumer._process_batch({TP: [record(trade_at("2020-01-01T00:00:10Z"), 0, 0, "2020-01-01T00:00:10Z")]})
        for offset, second in ((1, "04"), (2, "05")):
            time = f"2020-01-01T00:01:{second}Z"
            await consumer._process_batch({TP: [record(Watermark(exchange="coinbase", through=time), 0, offset, time)]})
            assert len(db.rows) == (second == "05")

    asyncio.run(run())


@pytest.mark.parametrize("closed", [1, 2])
def test_lost_records_mark_a_minute_when_the_next_one_has_a_clock_that_is_behind(closed) -> None:
    """How long records were lost for is known only from the time on the next one, and it is of another exchange."""

    async def run():
        db = FakeDatabase()
        consumer = starting_worker(db)
        before = [
            record(trade_at("2020-01-01T00:10:01Z"), 0, 0, "2020-01-01T00:10:01Z"),
            record(Watermark(exchange="coinbase", through="2020-01-01T00:10:06Z"), 0, 1, "2020-01-01T00:10:06Z"),
        ]
        await consumer._process_batch({TP: before[:closed]})
        after = [
            record(trade_at("2020-01-01T00:10:20Z", exchange="kraken"), 0, 5, "2020-01-01T00:01:00Z"),
            record(Watermark(exchange="coinbase", through="2020-01-01T00:12:06Z"), 0, 6, "2020-01-01T00:12:06Z"),
        ]
        await consumer._process_batch({TP: after[:1]})
        await consumer._process_batch({TP: after[1:]})
        [candle] = [row for row in db.rows if row["exchange"] == "coinbase"]
        assert candle["gap"] and not candle["complete"]

    asyncio.run(run())


def test_lost_records_mark_a_minute_that_only_the_clock_has_settled() -> None:
    """The feed had closed it, and stood still before the time for late trades was over. They were in the records."""

    async def run():
        db = FakeDatabase()
        consumer = starting_worker(db)
        before = [
            record(trade_at("2020-01-01T00:00:10Z"), 0, 0, "2020-01-01T00:00:10Z"),
            record(Watermark(exchange="coinbase", through="2020-01-01T00:01:30Z"), 0, 1, "2020-01-01T00:01:30Z"),
            record(trade_at("2020-01-01T00:07:00Z", exchange="kraken"), 0, 2, "2020-01-01T00:07:00Z"),
        ]
        await consumer._process_batch({TP: before})
        after = record(Watermark(exchange="coinbase", through="2020-01-01T00:07:01Z"), 0, 9, "2020-01-01T00:07:01Z")
        await consumer._process_batch({TP: [after]})
        [candle] = [row for row in db.rows if row["exchange"] == "coinbase"]
        assert candle["gap"] and not candle["complete"]

    asyncio.run(run())


def test_trade_refused_for_its_time_marks_its_own_minute() -> None:
    """Its minute is later than any other that the record puts in doubt. Later trades of that minute are let in."""

    async def run():
        db = FakeDatabase()
        consumer = starting_worker(db)
        batch = [
            record(Watermark(exchange="kraken", through="2020-01-01T22:00:00Z"), 0, 0, "2020-01-01T22:00:59Z"),
            record(trade_at("2020-01-01T22:06:00Z", exchange="kraken", trade_id="1"), 0, 1, "2020-01-01T22:00:59Z"),
            record(trade_at("2020-01-01T22:06:01Z", exchange="kraken", trade_id="2"), 0, 2, "2020-01-01T22:01:02Z"),
            record(Watermark(exchange="kraken", through="2020-01-01T22:08:05Z"), 0, 3, "2020-01-01T22:08:05Z"),
        ]
        await consumer._process_batch({TP: batch})
        consumer.dlq_producer.send_and_wait.assert_awaited_once()
        [candle] = db.rows
        assert candle["trades"] == 1 and candle["gap"]

    asyncio.run(run())


def test_first_partition_seen_by_a_worker_that_is_behind_still_marks_the_start() -> None:
    """The other partitions can be far ahead. What they have closed says nothing about a gap that is read only now."""

    async def run():
        db = FakeDatabase()
        db.save_feed_state("coinbase", 1, *[datetime(2020, 1, 1, 1, tzinfo=timezone.utc)] * 2)
        consumer = starting_worker(db)
        lost = ConnectionLost(exchange="coinbase", start=None, end="2020-01-01T00:00:30Z")
        batch = [
            record(lost, 0, 0, "2020-01-01T00:00:30Z"),
            record(trade_at("2020-01-01T00:00:40Z"), 0, 1, "2020-01-01T00:00:40Z"),
            record(Watermark(exchange="coinbase", through="2020-01-01T00:02:05Z"), 0, 2, "2020-01-01T00:02:05Z"),
        ]
        await consumer._process_batch({TP: batch})
        assert marked(db) == [0]

    asyncio.run(run())


@pytest.mark.parametrize("unreadable", [[], [b"{"], [b'{"exchange":"coinbase"}']])
def test_new_partition_does_not_put_the_history_of_an_exchange_in_doubt(unreadable) -> None:
    """After a topic got more partitions, each new one begins with a lost connection of unknown start."""

    async def run():
        db = FakeDatabase()
        old, new = TP, TopicPartition(TP.topic, 1)
        consumer = starting_worker(db)
        lost = ConnectionLost(exchange="coinbase", start=None, end="2020-01-01T09:30:20Z")
        before = [
            record(trade_at(f"2020-01-01T09:{minute}:30Z"), 0, minute - 10, f"2020-01-01T09:{minute}:31Z")
            for minute in range(10, 22)
        ]
        before.append(
            record(Watermark(exchange="coinbase", through="2020-01-01T09:21:10Z"), 0, 12, "2020-01-01T09:21:10Z")
        )
        await consumer._process_batch({old: before})
        # The worker of the new partition can be ahead of the one that has the old.
        consumer.on_revoke()
        broken = [record(value, 1, 1, "2020-01-01T09:30:21Z") for value in unreadable]
        await consumer._process_batch({new: [record(lost, 1, 0, "2020-01-01T09:30:20Z"), *broken]})
        assert [row["timestamp"].minute for row in db.rows if row["gap"]] == []
        assert min(start for _, start in db.gaps) == datetime(2020, 1, 1, 9, 25, 20, tzinfo=timezone.utc)
        after = [
            record(trade_at("2020-01-01T09:30:40Z"), 1, len(broken) + 1, "2020-01-01T09:30:41Z"),
            record(trade_at("2020-01-01T09:36:40Z"), 1, len(broken) + 2, "2020-01-01T09:36:41Z"),
            record(
                Watermark(exchange="coinbase", through="2020-01-01T09:38:06Z"),
                1,
                len(broken) + 3,
                "2020-01-01T09:38:06Z",
            ),
        ]
        await consumer._process_batch({new: after})
        assert [row["timestamp"].minute for row in db.rows if row["gap"]] == [30]

    asyncio.run(run())


def test_minute_closed_by_the_clock_is_marked_until_the_feed_confirms_it() -> None:
    async def run():
        db = FakeDatabase()
        consumer = make_consumer(db)
        read_everything(consumer)
        await consumer.process_trade(trade_at("2020-01-01T00:00:10Z"))
        with patch("services.consumer.ticker_consumer.datetime") as clock:
            clock.now.return_value = datetime(2020, 1, 1, 0, 1, 29, tzinfo=timezone.utc)
            await consumer.on_batch_end()
            assert not db.rows  # The feed gets 30 seconds to say it first.
            clock.now.return_value += timedelta(seconds=1)
            await consumer.on_batch_end()
            [candle] = db.rows
            assert candle["by_clock"] and not candle["complete"]
            await feed_says(consumer, "2020-01-01T00:01:05Z")
            await consumer.on_batch_end()
            [candle] = db.rows
            assert not candle["by_clock"] and not candle["complete"]
            await feed_says(consumer, "2020-01-01T00:02:05Z")
            await consumer.on_batch_end()
            [candle] = db.rows
            assert candle["complete"]

    asyncio.run(run())


def test_the_clock_settles_a_minute_only_five_minutes_after_its_end() -> None:
    """The feed can fall silent for that long. Until then a trade corrects the candle."""

    async def run():
        db = FakeDatabase()
        consumer = make_consumer(db)
        read_everything(consumer)
        await consumer.process_trade(trade_at("2020-01-01T00:00:10Z"))
        with patch("services.consumer.ticker_consumer.datetime") as clock:
            clock.now.return_value = datetime(2020, 1, 1, 0, 5, 59, tzinfo=timezone.utc)
            await consumer.on_batch_end()
            await consumer.process_trade(trade_at("2020-01-01T00:00:20Z", trade_id="2"))
            await consumer.on_batch_end()
            [candle] = db.rows
            assert (candle["trades"], candle["late_trades"]) == (2, 0)
            clock.now.return_value += timedelta(minutes=1)
            await consumer.on_batch_end()
            consumer._record.offset = 2
            await consumer.process_trade(trade_at("2020-01-01T00:00:30Z", trade_id="3"))
            await consumer.on_batch_end()
            [candle] = db.rows
            assert (candle["trades"], candle["late_trades"]) == (2, 1)

    asyncio.run(run())


def test_candle_made_only_of_late_trades_waits_for_the_word_of_the_feed() -> None:
    """The clock settled its minute. Another trade can still be on its way until the feed says that none is."""

    async def run(second_trade):
        db = FakeDatabase()
        consumer = starting_worker(db)
        batches = [
            record(Watermark(exchange="coinbase", through="2020-01-01T00:00:01Z"), 0, 0, "2020-01-01T00:00:01Z"),
            record(trade_at("2020-01-01T00:07:00Z", exchange="kraken"), 0, 1, "2020-01-01T00:07:00Z"),
            record(trade_at("2020-01-01T00:00:10Z", trade_id="1"), 0, 2, "2020-01-01T00:07:01Z"),
        ]
        if second_trade:
            batches.append(record(trade_at("2020-01-01T00:00:20Z", trade_id="2"), 0, 3, "2020-01-01T00:07:02Z"))
        for item in batches:
            await consumer._process_batch({TP: [item]})
            assert not any(row["complete"] for row in db.rows)
        word = Watermark(exchange="coinbase", through="2020-01-01T00:07:03Z")
        await consumer._process_batch({TP: [record(word, 0, len(batches), "2020-01-01T00:07:03Z")]})
        [candle] = [row for row in db.rows if row["exchange"] == "coinbase"]
        # Everything that the feed had is read now, so the candle is whole or knows what it lacks.
        assert (candle["trades"], candle["late_trades"]) == (1, int(second_trade))
        assert candle["complete"] == (not second_trade)

    asyncio.run(run(False))
    asyncio.run(run(True))


def test_watermark_ahead_of_its_own_record_does_not_close_the_future() -> None:
    async def run():
        db = FakeDatabase()
        consumer = make_consumer(db)
        consumer._record.timestamp = int(datetime(2020, 1, 1, 0, 0, 40, tzinfo=timezone.utc).timestamp() * 1000)
        await consumer.process_trade(trade_at("2020-01-01T00:00:10Z"))
        await feed_says(consumer, "9999-12-31T23:59:59-01:00")
        await feed_says(consumer, "0001-01-01T00:00:00+01:00")
        await consumer.on_batch_end()
        assert not db.rows

    asyncio.run(run())


def test_backlog_uses_event_time_until_caught_up():
    async def run():
        db = FakeDatabase()
        consumer = make_consumer(db)
        await consumer.on_batch_end()  # An empty poll must not seal historical data.
        await consumer.process_trade(trade_at("2020-01-01T00:00:10Z"))
        await consumer.on_batch_end()
        assert not db.rows
        await consumer.process_trade(trade_at("2020-01-01T00:00:59Z", trade_id="2", price=102))
        await consumer.process_trade(trade_at("2020-01-01T00:01:05Z"))
        await feed_says(consumer, "2020-01-01T00:01:05Z")
        await consumer.on_batch_end()
        assert len(db.rows) == 1
        assert db.rows[0]["trades"] == 2
        assert db.rows[0]["close"] == 102
        read_everything(consumer)
        await consumer.on_batch_end()
        assert len(db.rows) == 2

    asyncio.run(run())


def test_failed_write_preserves_sealed_rows_and_offsets(monkeypatch):
    async def run():
        db = FakeDatabase()
        consumer = make_consumer(db)
        consumer.defer_until_durable = Mock()
        consumer.mark_durable = Mock()
        monkeypatch.setattr(consumer._write.retry, "wait", wait_none())
        monkeypatch.setattr(consumer._write.retry, "stop", stop_after_attempt(2))
        first = trade_at("2020-01-01T00:00:00Z")
        key = (TP, "coinbase", first.time)
        await consumer.process_trade(first)
        await consumer.process_trade(first)
        consumer.defer_until_durable.assert_called_once_with(key)
        read_everything(consumer)
        with patch.object(db, "insert_candle", side_effect=OSError) as failed:
            with pytest.raises(RetryError):
                await consumer.on_batch_end()
            assert failed.call_count == 2
        consumer.mark_durable.assert_not_called()
        await consumer.on_batch_end()
        consumer.mark_durable.assert_called_once_with(key)
        assert len(db.rows) == 1
        assert db.rows[0]["trades"] == 1

    asyncio.run(run())


def test_revoke_resets_clock_and_shutdown_leaves_partial_minute_for_replay():
    async def run():
        db = Mock()
        consumer = make_consumer(db)
        consumer.mark_durable = Mock()
        await consumer.process_trade(trade_at("2020-01-01T00:00:00Z"))
        consumer.on_revoke()
        assert not consumer._partitions
        await consumer.process_trade(trade_at("2019-01-01T00:00:00Z"))
        await consumer.on_batch_end()
        await consumer.on_stop()
        db.insert_candle.assert_not_called()
        consumer.mark_durable.assert_not_called()
        db.disconnect.assert_called_once()

    asyncio.run(run())


def test_uneven_partition_backlogs_have_independent_watermarks():
    async def run():
        db = FakeDatabase()
        consumer = make_consumer(db)
        await consumer.process_trade(trade_at("2024-01-01T00:00:00Z"))
        consumer.current_partition = TopicPartition("market_trades", 1)
        await consumer.process_trade(trade_at("2020-01-01T00:00:00Z", exchange="kraken"))
        await consumer.on_batch_end()
        assert not db.rows
        await consumer.process_trade(trade_at("2020-01-01T00:00:10Z", exchange="kraken", trade_id="2"))
        await consumer.process_trade(trade_at("2020-01-01T00:01:05Z", exchange="kraken"))
        await feed_says(consumer, "2020-01-01T00:01:05Z", exchange="kraken")
        await consumer.on_batch_end()
        assert len(db.rows) == 1
        assert db.rows[0]["trades"] == 2
        assert db.rows[0]["exchange"] == "kraken"

    asyncio.run(run())


@pytest.mark.parametrize("split", range(5))
@pytest.mark.parametrize("restart", [False, True])
def test_event_time_is_independent_of_poll_boundaries_and_restart(split, restart):
    async def run():
        db = FakeDatabase()
        consumer = make_consumer(db)
        records = [
            trade_at("2020-01-01T00:00:10Z", trade_id="1", price=100),
            trade_at("2020-01-01T00:01:06Z", trade_id="2", price=101),
            Watermark(exchange="coinbase", through="2020-01-01T00:01:06Z"),
            trade_at("2020-01-01T00:00:55Z", trade_id="3", price=102),
        ]

        async def read(records, offset):
            for place, record in enumerate(records, offset):
                consumer._record = SimpleNamespace(offset=place, timestamp=None)
                await (consumer.process_trade if isinstance(record, Trade) else consumer.process_feed_state)(record)
                consumer._offsets.processed = {TP: place + 1}
            consumer._offsets.processed.setdefault(TP, 0)

        end = consumer.consumer.end_offsets = AsyncMock(return_value={TP: 5})
        await read(records[:split], 0)
        assert not db.rows
        await consumer.on_batch_end()
        assert len(db.rows) == (split > 2)
        start = split
        if restart:
            # The first minute can still be corrected, so no worker has committed past its first trade.
            assert consumer._offsets.committable() == {TP: 0}
            await consumer.on_stop()
            consumer = make_consumer(db)
            consumer.consumer.end_offsets, start = end, 0
        await read(records[start:], start)
        end.return_value = {TP: consumer._offsets.processed[TP]}
        await consumer.on_batch_end()
        await consumer.on_batch_end()
        # The clock gave up on both minutes. The feed had not yet said that the first can get no more late trades.
        assert not any(row["complete"] for row in db.rows)
        next_record(consumer)
        await feed_says(consumer, "2020-01-01T00:02:05Z")
        await consumer.on_batch_end()
        assert [(row["volume"], row["vwap"], row["complete"]) for row in db.rows] == [(2, 101, True), (1, 101, False)]

    asyncio.run(run())


def test_failed_batch_is_resent_from_its_first_row(monkeypatch):
    async def run():
        db = Mock()
        db.insert_candle.side_effect = [None, OSError, None, None, None]
        consumer = make_consumer(db)
        consumer.mark_durable = Mock()
        monkeypatch.setattr(consumer._write.retry, "stop", stop_after_attempt(1))
        for minute in range(3):
            await consumer.process_trade(trade_at(f"2020-01-01T00:0{minute}:10Z"))
        await feed_says(consumer, "2020-01-01T00:02:10Z")
        db.insert_candle.assert_not_called()
        with pytest.raises(RetryError):
            await consumer.on_batch_end()
        consumer.mark_durable.assert_not_called()
        await consumer.on_batch_end()
        assert [call.args[0]["timestamp"].minute for call in db.insert_candle.call_args_list] == [0, 1, 0, 1]
        assert consumer.mark_durable.call_count == 1  # The newer one can still be corrected.
        await feed_says(consumer, "2020-01-01T00:03:05Z")
        await consumer.on_batch_end()
        assert consumer.mark_durable.call_count == 2

    asyncio.run(run())


def session(dies_after: int | None = None):
    """Like psycopg2: the insert that meets a dead server raises and closes the connection for good."""
    connection, inserts = MagicMock(closed=0), []

    def execute(_sql, params=None):
        if not isinstance(params, dict):
            return  # schema setup and feed_state
        if len(inserts) == dies_after:
            connection.closed = 2
            connection.cursor.side_effect = psycopg2.InterfaceError("connection already closed")
            raise psycopg2.OperationalError("server closed the connection unexpectedly")
        inserts.append(params["timestamp"].minute)

    connection.cursor.return_value.__enter__.return_value.execute.side_effect = execute
    connection.cursor.return_value.__exit__.return_value = False
    return connection, inserts


def test_lost_database_session_is_reopened_and_the_whole_batch_sent_again(monkeypatch):
    first, _ = session(dies_after=1)
    second, inserts = session()
    # The server is still down when the first retry tries to reconnect.
    monkeypatch.setattr(psycopg2, "connect", Mock(side_effect=[first, psycopg2.OperationalError("refused"), second]))

    async def run():
        consumer = make_consumer(Database())
        consumer.mark_durable = Mock()
        monkeypatch.setattr(consumer._write.retry, "wait", wait_none())
        for minute in range(3):
            await consumer.process_trade(trade_at(f"2020-01-01T00:0{minute}:10Z"))
        await feed_says(consumer, "2020-01-01T00:02:10Z")
        await consumer.on_batch_end()
        assert consumer.mark_durable.call_count == 1  # The newer one can still be corrected.

    asyncio.run(run())
    # A failover can lose a row the old session acknowledged, so the new one gets both.
    assert inserts == [0, 1]
    assert second.autocommit is True


def test_partition_that_is_behind_does_not_hold_back_another():
    async def run():
        db = FakeDatabase()
        consumer = make_consumer(db)
        behind = TopicPartition("market_trades", 1)
        await consumer.process_trade(trade_at("2020-01-01T00:00:10Z"))
        consumer.current_partition = behind
        await consumer.process_trade(trade_at("2020-01-01T00:00:10Z", exchange="kraken"))
        consumer._offsets.processed = {TP: 2, behind: 1}
        await consumer.on_batch_end()
        assert [row["exchange"] for row in db.rows] == ["coinbase"]

    asyncio.run(run())


def test_kafka_is_asked_for_its_end_at_most_once_per_minute_when_caught_up():
    async def run():
        consumer = make_consumer(FakeDatabase())
        read_everything(consumer)
        await consumer.process_trade(trade_at("2020-01-01T00:00:10Z"))
        with patch("services.consumer.ticker_consumer.datetime") as clock:
            for second in range(5, 60):
                clock.now.return_value = datetime(2020, 1, 1, 0, 1, second, tzinfo=timezone.utc)
                await consumer.on_batch_end()
        consumer.consumer.end_offsets.assert_awaited_once()

    asyncio.run(run())


def test_minute_that_ends_while_kafka_is_answering_stays_open():
    async def run():
        db = FakeDatabase()
        consumer = make_consumer(db)
        read_everything(consumer)
        await consumer.process_trade(trade_at("2020-01-01T00:00:10Z"))
        await consumer.process_trade(trade_at("2020-01-01T00:01:01Z"))
        with patch("services.consumer.ticker_consumer.datetime") as clock:
            clock.now.return_value = datetime(2020, 1, 1, 0, 2, 29, tzinfo=timezone.utc)

            async def slow_answer(partitions):
                # A trade for 00:01 can reach Kafka after it answered and before we read the clock again.
                clock.now.return_value = datetime(2020, 1, 1, 0, 2, 31, tzinfo=timezone.utc)
                return dict.fromkeys(partitions, 2)

            consumer.consumer.end_offsets = slow_answer
            await consumer.on_batch_end()
        assert [row["timestamp"].minute for row in db.rows] == [0]

    asyncio.run(run())


def test_shutdown_waits_for_the_write_in_progress_before_disconnecting():
    events = []
    writing, finish = threading.Event(), threading.Event()

    def insert(candle):
        writing.set()
        assert finish.wait(5)
        events.append("stored")

    async def run():
        consumer = make_consumer(Mock(insert_candle=insert, disconnect=lambda: events.append("disconnected")))
        consumer.mark_durable = Mock()
        await consumer.process_trade(trade_at("2020-01-01T00:00:10Z"))
        await feed_says(consumer, "2020-01-01T00:01:10Z")

        async def work():
            try:
                await consumer.on_batch_end()
            finally:
                await consumer.on_stop()

        worker = asyncio.create_task(work())
        assert await asyncio.to_thread(writing.wait, 5)
        worker.cancel()
        await asyncio.wait([worker], timeout=0.05)
        finish.set()
        await asyncio.gather(worker, return_exceptions=True)
        assert worker.cancelled()
        consumer.mark_durable.assert_not_called()

    asyncio.run(run())
    assert events == ["stored", "disconnected"]


# The table in docs/ARCHITECTURE.md: what is read, the commit after it, and trades by stored candle.
EXAMPLE = [
    (trade_at("2026-01-01T12:00:50Z", trade_id="b1"), 40, {}),
    (trade_at("2026-01-01T12:00:55Z", trade_id="e1", product_id="ETH-USD"), 40, {}),
    (trade_at("2026-01-01T12:01:02Z", trade_id="b2"), 40, {}),
    (Watermark(exchange="coinbase", through="2026-01-01T12:01:06Z"), 40, {"BTC 0": 1, "ETH 0": 1}),
    (trade_at("2026-01-01T12:00:58Z", trade_id="e2", product_id="ETH-USD"), 40, {"BTC 0": 1, "ETH 0": 2}),
    (Watermark(exchange="coinbase", through="2026-01-01T12:02:06Z"), 42, {"BTC 0": 1, "ETH 0": 2, "BTC 1": 1}),
    (trade_at("2026-01-01T12:00:59Z", trade_id="e3", product_id="ETH-USD"), 42, {"BTC 0": 1, "ETH 0": 2, "BTC 1": 1}),
]
SENT = [0, 5, 12, 16, 20, 76, 80]  # Seconds after the first record.


def test_the_worked_example_and_a_kill_at_every_point_of_it():
    """Kill the worker at every record: before the write, before the commit and after it. The next one finishes."""
    records = []
    for offset, (item, _, _) in enumerate(EXAMPLE, 40):
        message = (
            MarketTradeMessage.from_trades(exchange="coinbase", trades=[item]) if isinstance(item, Trade) else item
        )
        sent = datetime(2026, 1, 1, 12, 0, 50, tzinfo=timezone.utc) + timedelta(seconds=SENT[offset - 40])
        records.append(
            SimpleNamespace(
                topic=TP.topic,
                offset=offset,
                timestamp=int(sent.timestamp() * 1000),
                value=message.model_dump_json().encode(),
            )
        )

    class Killed(Exception):
        pass

    def trades(db):
        rows = {(row["product_id"][:3], row["timestamp"].minute): row["trades"] for row in db.rows}
        return {f"{product} {minute}": count for (product, minute), count in rows.items()}

    async def work(db, kafka, stop_at=None, point=None):
        consumer = make_consumer(db)
        consumer.group_id = "candle_builder"
        consumer._partitions = {}
        consumer._offsets = OffsetTracker()

        async def commit(offsets):
            if at == stop_at and point == "before the commit":
                raise Killed
            kafka["commit"] = offsets[TP]

        consumer.consumer = Mock(
            commit=commit,
            committed=AsyncMock(return_value=kafka["commit"]),
            end_offsets=AsyncMock(return_value={TP: 99}),
        )
        write = consumer._write

        def write_or_die(*args):
            if at == stop_at and point == "before the write":
                raise Killed
            write(*args)

        consumer._write = write_or_die
        seen = []
        for record in [record for record in records if record.offset >= kafka["commit"]]:
            at = record.offset
            await consumer._process_batch({TP: [record]})
            seen.append((kafka["commit"], trades(db)))
            if at == stop_at:
                raise Killed
        return seen

    def fresh():
        db = FakeDatabase()
        db.save_feed_state("", 0, datetime(1970, 1, 1, tzinfo=timezone.utc), datetime(1970, 1, 1, tzinfo=timezone.utc))
        return db, {"commit": 40}

    db, kafka = fresh()
    assert asyncio.run(work(db, kafka)) == [(commit, stored) for _, commit, stored in EXAMPLE]
    whole = db.dump()
    assert [row["late_trades"] for row in db.rows] == [0, 1, 0]
    assert [row["complete"] for row in db.rows] == [True, False, False]  # The last one can still change.

    for stop_at in range(40, 47):
        for point in ("before the write", "before the commit", "after the commit"):
            db, kafka = fresh()
            with pytest.raises(Killed):
                asyncio.run(work(db, kafka, stop_at, point))
            before = trades(db)
            for _, after in asyncio.run(work(db, kafka)):
                # Never a partial candle in place of a fuller one, not even until the next record.
                assert all(after[key] >= count for key, count in before.items()), (stop_at, point)
            assert db.dump() == whole, (stop_at, point)
