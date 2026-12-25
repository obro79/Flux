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

from services.consumer.offsets import OffsetTracker
from services.consumer.ticker_consumer import TickerConsumer
from services.database.database import Database
from services.market_data.candles import CandleAggregator, minute_bucket
from services.market_data.models import Trade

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


class FakeDatabase:
    def __init__(self) -> None:
        self._rows: dict[tuple[str, str, datetime], dict[str, object]] = {}

    def insert_candle(self, candle: dict[str, object]) -> None:
        key = (
            str(candle["exchange"]),
            str(candle["product_id"]),
            candle["timestamp"],
        )
        self._rows.setdefault(key, candle.copy())

    def disconnect(self) -> None:
        return None

    @property
    def rows(self) -> list[dict[str, object]]:
        return list(self._rows.values())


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
    return consumer


def read_everything(consumer):
    consumer._offsets.processed = defaultdict(lambda: 2)


def test_late_trade_after_flush_is_rejected_before_persistence() -> None:
    async def run():
        db = FakeDatabase()
        consumer = make_consumer(db)
        await consumer.process_trade(trade_at("2026-04-13T22:39:10Z", trade_id="1", price=100, size=1))
        await consumer.process_trade(trade_at("2026-04-13T22:40:05Z", product_id="ETH-USD"))
        await consumer.process_trade(trade_at("2026-04-13T22:39:20Z", trade_id="2", price=101, size=2))
        await consumer.process_trade(trade_at("2026-04-13T22:41:05Z", product_id="ETH-USD"))
        await consumer.on_batch_end()
        [candle] = [row for row in db.rows if row["product_id"] == "BTC-USD"]
        assert (candle["open"], candle["close"], candle["volume"]) == (100, 100, 1)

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
        monkeypatch.setattr(consumer._insert_sealed.retry, "wait", wait_none())
        monkeypatch.setattr(consumer._insert_sealed.retry, "stop", stop_after_attempt(2))
        first = trade_at("2020-01-01T00:00:00Z")
        key = (TP, "coinbase", "BTC-USD", first.time)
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
        assert not consumer._engines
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
        await consumer.on_batch_end()
        assert len(db.rows) == 1
        assert db.rows[0]["trades"] == 2
        assert db.rows[0]["exchange"] == "kraken"

    asyncio.run(run())


@pytest.mark.parametrize("split", [0, 1, 2])
@pytest.mark.parametrize("restart", [False, True])
def test_event_time_is_independent_of_poll_boundaries_and_restart(split, restart):
    async def run():
        db = FakeDatabase()
        consumer = make_consumer(db)
        trades = [
            trade_at("2020-01-01T00:00:10Z", trade_id="1", price=100),
            trade_at("2020-01-01T00:01:06Z", trade_id="2", price=101),
            trade_at("2020-01-01T00:00:55Z", trade_id="3", price=102),
        ]
        with patch.object(db, "insert_candle", wraps=db.insert_candle) as write:
            for trade in trades[:split]:
                await consumer.process_trade(trade)
            assert not write.called
            await consumer.on_batch_end()
            start = split
            if restart:
                await consumer.on_stop()
                consumer = make_consumer(db)
                # Offset 0 can be committed only after the first minute is durable.
                start = 1 if db.rows else 0
            for trade in trades[start:]:
                await consumer.process_trade(trade)
            read_everything(consumer)
            await consumer.on_batch_end()
            await consumer.on_batch_end()
            assert write.call_count == 2
            assert [(row["volume"], row["vwap"]) for row in db.rows] == [(1, 100), (1, 101)]

    asyncio.run(run())


def test_failed_batch_is_resent_from_its_first_row(monkeypatch):
    async def run():
        db = Mock()
        db.insert_candle.side_effect = [None, OSError, None, None]
        consumer = make_consumer(db)
        consumer.mark_durable = Mock()
        monkeypatch.setattr(consumer._insert_sealed.retry, "stop", stop_after_attempt(1))
        for minute in range(3):
            await consumer.process_trade(trade_at(f"2020-01-01T00:0{minute}:10Z"))
        db.insert_candle.assert_not_called()
        with pytest.raises(RetryError):
            await consumer.on_batch_end()
        consumer.mark_durable.assert_not_called()
        await consumer.on_batch_end()
        assert [call.args[0]["timestamp"].minute for call in db.insert_candle.call_args_list] == [0, 1, 0, 1]
        assert consumer.mark_durable.call_count == 2

    asyncio.run(run())


def session(dies_after: int | None = None):
    """Like psycopg2: the insert that meets a dead server raises and closes the connection for good."""
    connection, inserts = MagicMock(closed=0), []

    def execute(_sql, params=None):
        if params is None:
            return  # schema setup
        if len(inserts) == dies_after:
            connection.closed = 2
            connection.cursor.side_effect = psycopg2.InterfaceError("connection already closed")
            raise psycopg2.OperationalError("server closed the connection unexpectedly")
        inserts.append(params[2].minute)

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
        monkeypatch.setattr(consumer._insert_sealed.retry, "wait", wait_none())
        for minute in range(3):
            await consumer.process_trade(trade_at(f"2020-01-01T00:0{minute}:10Z"))
        await consumer.on_batch_end()
        assert consumer.mark_durable.call_count == 2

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
            clock.now.return_value = datetime(2020, 1, 1, 0, 2, 4, tzinfo=timezone.utc)

            async def slow_answer(partitions):
                # A trade for 00:01 can reach Kafka after it answered and before we read the clock again.
                clock.now.return_value = datetime(2020, 1, 1, 0, 2, 6, tzinfo=timezone.utc)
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
        await consumer.process_trade(trade_at("2020-01-01T00:01:10Z"))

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
