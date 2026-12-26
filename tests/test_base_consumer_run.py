import asyncio
import json
from contextlib import suppress
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import aiokafka
import pytest
from aiokafka import ConsumerStoppedError, TopicPartition
from aiokafka.errors import CommitFailedError, KafkaTimeoutError

from services.consumer.base_consumer import BaseConsumer, NameTaken
from services.consumer.indicator_consumer import IndicatorEngineConsumer
from services.consumer.metrics import dlq_messages_total, messages_consumed_total
from services.consumer.offsets import OffsetTracker
from services.consumer.raw_consumer import RawConsumer
from services.consumer.ticker_consumer import TickerConsumer
from services.market_data.models import ConnectionLost, MarketTradeMessage, Trade, Watermark


def make_trade(trade_id: str, price: float) -> Trade:
    return Trade(
        exchange="coinbase",
        trade_id=trade_id,
        product_id="BTC-USD",
        price=price,
        size=0.1,
        side="BUY",
        time=datetime(2000, 4, 13, 22, 40, 1, tzinfo=UTC),
    )


def kafka_message(value: bytes | None, offset: int) -> SimpleNamespace:
    return SimpleNamespace(topic="market_trades", partition=0, offset=offset, value=value, timestamp=None)


class FakeKafkaConsumer:
    def __init__(self, messages: list[SimpleNamespace]) -> None:
        self.batches = [messages]
        self.commits = []
        self.started = False
        self.stopped = False

    async def start(self) -> None:
        self.started = True

    async def stop(self) -> None:
        self.stopped = True

    def assignment(self) -> set:
        return set()

    def subscribe(self, topics, listener):
        self.listener = listener

    async def getmany(self, **kwargs):
        if not self.batches:
            raise ConsumerStoppedError()
        records = {}
        for record in self.batches.pop(0):
            records.setdefault(TopicPartition(record.topic, record.partition), []).append(record)
        return records

    async def commit(self, offsets):
        self.commits.append(offsets)


class FakeProducer:
    def __init__(self) -> None:
        self.sent: list[tuple[str, bytes]] = []
        self.stopped = False

    async def start(self) -> None:
        return None

    async def stop(self) -> None:
        self.stopped = True

    async def send_and_wait(self, topic: str, value: bytes) -> None:
        self.sent.append((topic, value))


class RecordingConsumer(BaseConsumer):
    def __init__(self, messages: list[SimpleNamespace], group_id: str) -> None:
        # Skip BaseConsumer.__init__ so no real Kafka clients are created.
        self.group_id = group_id
        self.topic = "market_trades"
        self.consumer = FakeKafkaConsumer(messages)
        self.dlq_producer = FakeProducer()
        self.redis = None
        self._lag_task = None
        self.trades: list[Trade] = []
        self.started_hook = False
        self.stopped_hook = False

    # Answers that need a real Kafka.
    member, taken = True, False

    def is_member(self) -> bool:
        return self.member

    async def name_is_taken(self) -> bool:
        return self.taken

    async def process_trade(self, trade: Trade) -> None:
        self.trades.append(trade)

    async def on_start(self) -> None:
        self.started_hook = True

    async def on_stop(self) -> None:
        self.stopped_hook = True


def counter_value(counter, **labels) -> float:
    return counter.labels(**labels)._value.get()


def fake_db():
    return Mock(load_feed_state=Mock(return_value={}))


def test_run_fans_out_every_trade_in_a_message() -> None:
    message = MarketTradeMessage.from_trades(
        exchange="coinbase",
        trades=[make_trade("1", 100.0), make_trade("2", 101.0)],
    )
    consumer = RecordingConsumer(
        [kafka_message(message.model_dump_json().encode(), 0)],
        group_id="run_fanout",
    )

    asyncio.run(consumer.run())

    assert [trade.trade_id for trade in consumer.trades] == ["1", "2"]
    assert consumer.dlq_producer.sent == []
    assert (
        counter_value(
            messages_consumed_total,
            consumer_group="run_fanout",
            topic="market_trades",
            exchange="coinbase",
        )
        == 1
    )


def test_run_routes_malformed_messages_to_dlq_and_keeps_consuming() -> None:
    good = MarketTradeMessage.from_trades(
        exchange="coinbase",
        trades=[make_trade("ok", 100.0)],
    )
    consumer = RecordingConsumer(
        [
            kafka_message(b"not json", 0),
            kafka_message(json.dumps({"exchange": "kraken"}).encode(), 1),
            kafka_message(good.model_dump_json().encode(), 2),
        ],
        group_id="run_dlq",
    )

    asyncio.run(consumer.run())

    assert consumer.consumer.commits == [{TP: 3}]
    assert [trade.trade_id for trade in consumer.trades] == ["ok"]
    dlq_payloads = [json.loads(value) for _, value in consumer.dlq_producer.sent]
    assert [p["original_offset"] for p in dlq_payloads] == [0, 1]
    assert dlq_payloads[0]["exchange"] == "unknown"
    assert dlq_payloads[1]["exchange"] == "kraken"
    assert (
        counter_value(
            dlq_messages_total,
            consumer_group="run_dlq",
            topic="market_trades",
            error_type="ValidationError",
            exchange="kraken",
        )
        == 1
    )


def test_feed_state_is_read_in_order_and_is_not_a_trade() -> None:
    time = datetime(2026, 1, 1, tzinfo=UTC)
    lost = ConnectionLost(exchange="coinbase", start=None, end=time)
    mark = Watermark(exchange="coinbase", through=time)
    trades = MarketTradeMessage.from_trades(exchange="coinbase", trades=[make_trade("1", 100.0)])
    records = [
        kafka_message(record.model_dump_json().encode(), offset) for offset, record in enumerate([lost, trades, mark])
    ]

    class Reader(RecordingConsumer):
        async def process_feed_state(self, state) -> None:
            self.trades.append(state)

    reader = Reader(records, group_id="run_feed_state")
    asyncio.run(reader.run())
    assert reader.trades == [lost, trades.events[0].trades[0], mark]
    assert reader.dlq_producer.sent == []
    assert reader.consumer.commits == [{TP: 3}]


def test_feed_state_is_not_counted_as_a_consumed_message() -> None:
    """The dashboard compares this rate with the publish rate, which counts trades only."""
    where = dict(consumer_group="counting", topic="market_trades", exchange="coinbase")
    before = counter_value(messages_consumed_total, **where)

    async def run():
        consumer = BaseConsumer.__new__(BaseConsumer)
        consumer.group_id = "counting"
        time = datetime(2000, 1, 1, tzinfo=UTC)
        for item in (
            Watermark(exchange="coinbase", through=time),
            ConnectionLost(exchange="coinbase", start=None, end=time),
            MarketTradeMessage.from_trades(exchange="coinbase", trades=[make_trade("1", 1)]),
        ):
            assert await consumer._parse(kafka_message(item.model_dump_json().encode(), 0)) == item

    asyncio.run(run())
    assert counter_value(messages_consumed_total, **where) == before + 1


@pytest.mark.parametrize("worker", [TickerConsumer, RawConsumer, IndicatorEngineConsumer])
def test_every_worker_passes_over_feed_state(worker) -> None:
    async def run() -> None:
        consumer = worker(db=fake_db()) if worker is TickerConsumer else worker()
        consumer._offsets = OffsetTracker()
        consumer.dlq_producer = AsyncMock()
        consumer.redis = AsyncMock()
        consumer.consumer = AsyncMock(end_offsets=AsyncMock(return_value={TP: 2}))
        time = datetime(2026, 1, 1, tzinfo=UTC)
        states = [ConnectionLost(exchange="kraken", start=time, end=time), Watermark(exchange="kraken", through=time)]
        batch = [kafka_message(state.model_dump_json().encode(), offset) for offset, state in enumerate(states)]
        await consumer._process_batch({TP: batch})
        consumer.dlq_producer.send_and_wait.assert_not_awaited()
        consumer.consumer.commit.assert_awaited_once_with({TP: 2})
        assert consumer.redis.mock_calls == []

    asyncio.run(run())


def test_run_skips_tombstones_and_runs_lifecycle_hooks() -> None:
    consumer = RecordingConsumer([kafka_message(None, 0)], group_id="run_tombstone")

    asyncio.run(consumer.run())

    assert consumer.trades == []
    assert consumer.dlq_producer.sent == []
    assert consumer.started_hook and consumer.stopped_hook
    assert consumer.consumer.started and consumer.consumer.stopped
    assert consumer.dlq_producer.stopped


class FailingOnceConsumer(RecordingConsumer):
    async def process_trade(self, trade: Trade) -> None:
        if trade.trade_id == "boom":
            raise RuntimeError("redis unavailable")
        await super().process_trade(trade)


def test_sink_failure_stops_without_commit_or_dlq() -> None:
    failing = MarketTradeMessage.from_trades(exchange="coinbase", trades=[make_trade("boom", 1.0)])
    good = MarketTradeMessage.from_trades(exchange="coinbase", trades=[make_trade("after", 2.0)])
    consumer = FailingOnceConsumer(
        [
            kafka_message(failing.model_dump_json().encode(), 0),
            kafka_message(good.model_dump_json().encode(), 1),
        ],
        group_id="run_process_error",
    )

    with pytest.raises(RuntimeError, match="redis unavailable"):
        asyncio.run(consumer.run())

    assert consumer.trades == []
    assert consumer.dlq_producer.sent == []
    assert consumer.consumer.commits == []
    assert consumer.consumer.stopped and consumer.stopped_hook


TP = TopicPartition("market_trades", 0)


def test_failed_dlq_ack_prevents_commit() -> None:
    consumer = RecordingConsumer([kafka_message(b"[]", 1)], "failed_dlq")

    async def fail_ack(topic, value):
        raise TimeoutError("no ack")

    consumer.dlq_producer.send_and_wait = fail_ack
    with pytest.raises(TimeoutError, match="no ack"):
        asyncio.run(consumer.run())
    assert consumer.consumer.commits == []


def trade_record(trade_id, offset):
    msg = MarketTradeMessage.from_trades(exchange="coinbase", trades=[make_trade(trade_id, 2.0)])
    return kafka_message(msg.model_dump_json().encode(), offset)


class BufferedConsumer(RecordingConsumer):
    async def process_trade(self, trade):
        await super().process_trade(trade)
        self.defer_until_durable(trade.trade_id)

    async def on_batch_end(self):
        if not self.consumer.batches:
            self.mark_durable("minute")


def test_idle_flush_releases_only_durable_partitions() -> None:
    other = trade_record("other", 5)
    other.partition = 1
    consumer = BufferedConsumer([trade_record("minute", 10), trade_record("minute", 11), other], "idle")
    consumer.consumer.batches.extend([[], []])
    asyncio.run(consumer.run())
    assert consumer.consumer.commits == [{TP: 10, TopicPartition(TP.topic, 1): 5}, {TP: 12}]


def test_crash_replays_from_first_pending_offset() -> None:
    class Crash(BufferedConsumer):
        async def on_batch_end(self):
            if not self.consumer.batches:
                raise OSError("database down")

    records = [kafka_message(None, 0), trade_record("minute", 1), trade_record("minute", 2)]
    first = Crash(records, "crash")
    first.consumer.batches.append([])
    with pytest.raises(OSError, match="database down"):
        asyncio.run(first.run())
    assert first.consumer.commits == [{TP: 1}]
    restarted = BufferedConsumer(records[first.consumer.commits[-1][TP] :], "crash")
    asyncio.run(restarted.run())
    assert len(restarted.trades) == 2
    assert restarted.consumer.commits == [{TP: 3}]


def test_reassignment_during_sink_write_prevents_stale_commit() -> None:
    class Revoked(RecordingConsumer):
        async def process_trade(self, trade):
            await super().process_trade(trade)
            self.on_partitions_revoked({TP})

    consumer = Revoked([trade_record("1", 0), trade_record("2", 1)], "revoked")
    with pytest.raises(RuntimeError, match="assignment changed"):
        asyncio.run(consumer.run())
    assert consumer.consumer.commits == []
    assert [trade.trade_id for trade in consumer.trades] == ["1"]  # Stops at the first record.


class SlowConsumer(RecordingConsumer):
    """Kafka asks for the partition back while the first batch is being stored."""

    async def on_batch_end(self):
        if self.trades and not self.consumer.commits:
            self.handover = asyncio.create_task(self.consumer.listener.on_partitions_revoked({TP}))
            await asyncio.sleep(0.05)
            assert not self.handover.done()

    def on_revoke(self):
        self.commits_at_handover = list(self.consumer.commits)


def test_a_worker_finishes_and_commits_its_batch_before_it_lets_go():
    consumer = SlowConsumer([trade_record("1", 0), trade_record("2", 1)], "handover")
    consumer.consumer.batches.append([])

    async def run():
        await consumer.run()
        await consumer.handover

    asyncio.run(run())
    assert consumer.commits_at_handover == [{TP: 2}]


@pytest.mark.parametrize("taken", [False, True])
def test_a_worker_that_kafka_struck_off_stops_its_batch_at_once(taken):
    class StruckOff(RecordingConsumer):
        async def process_trade(self, trade):
            await super().process_trade(trade)
            self.member, self.taken = False, taken
            with suppress(asyncio.CancelledError):  # The listener's way to keep aiokafka from joining again.
                await self.consumer.listener.on_partitions_revoked({TP})
            await asyncio.sleep(0)

    consumer = StruckOff([trade_record("1", 0), trade_record("2", 1)], "struck_off")
    expected = "under the name 'west', so this one stops" if taken else "assignment changed"
    consumer.name = "west"
    with pytest.raises(RuntimeError, match=expected):
        asyncio.run(asyncio.wait_for(consumer.run(), 5))
    assert consumer.consumer.commits == []
    assert [trade.trade_id for trade in consumer.trades] == ["1"]
    assert consumer.consumer.stopped and consumer.stopped_hook


def test_a_refused_commit_names_the_worker_that_took_the_name():
    consumer = RecordingConsumer([trade_record("1", 0)], "refused_commit")
    consumer.name, consumer.taken = "west", True
    consumer.consumer.commit = AsyncMock(side_effect=CommitFailedError("rebalanced"))
    with pytest.raises(NameTaken, match="WORKER_NAME") as caught:
        asyncio.run(consumer.run())
    assert isinstance(caught.value.__cause__, CommitFailedError)


def test_a_batch_that_takes_too_long_is_dropped_without_a_commit(monkeypatch):
    monkeypatch.setattr("services.consumer.base_consumer.FINISH_BATCH_SECONDS", 0.01)
    consumer = SlowConsumer([trade_record("1", 0)], "handover_timeout")

    async def on_batch_end():
        asyncio.create_task(consumer.consumer.listener.on_partitions_revoked({TP}))
        await asyncio.sleep(0.1)

    consumer.on_batch_end = on_batch_end
    with pytest.raises(RuntimeError, match="assignment changed"):
        asyncio.run(consumer.run())
    assert consumer.consumer.commits == []


def run_ticker(monkeypatch, kafka, db):
    factory = Mock(return_value=kafka)
    monkeypatch.setattr(aiokafka, "AIOKafkaConsumer", factory)
    monkeypatch.setattr(aiokafka, "AIOKafkaProducer", lambda **kwargs: FakeProducer())
    monkeypatch.setattr(TickerConsumer, "name_is_taken", AsyncMock(return_value=False))
    asyncio.run(TickerConsumer(db=db).run())
    assert factory.call_args.kwargs["enable_auto_commit"] is False


class KafkaLog(FakeKafkaConsumer):
    """Like aiokafka, highwater() repeats the last fetch response and end_offsets() asks the broker.

    A stall is the gap between them: records reach the log while the worker is not reading.
    """

    def __init__(self, batches, end):
        super().__init__(batches[0])
        self.batches.extend(batches[1:])
        self.end = end
        self.fetched = 0

    def assignment(self):
        return {TP}

    async def getmany(self, **kwargs):
        batch = await super().getmany(**kwargs)
        self.fetched += len(batch.get(TP, ()))
        return batch

    def highwater(self, tp):
        return self.fetched

    async def committed(self, tp):
        return None

    async def end_offsets(self, partitions):
        return dict.fromkeys(partitions, self.end)


def test_minute_stays_open_while_kafka_holds_unread_trades_after_a_stall(monkeypatch):
    db = fake_db()
    kafka = KafkaLog([[trade_record("first", 0)], [trade_record("second", 1)], []], end=2)
    run_ticker(monkeypatch, kafka, db)
    [call] = db.insert_candle.call_args_list
    assert call.args[0]["trades"] == 2
    assert kafka.commits == [{TP: 0}, {TP: 2}]


def test_ticker_restart_rebuilds_unflushed_minute_before_commit(monkeypatch):
    db = fake_db()
    first, second = trade_record("first", 0), trade_record("second", 1)
    crashed = KafkaLog([[first]], end=2)
    run_ticker(monkeypatch, crashed, db)
    assert crashed.commits == [{TP: 0}]
    db.insert_candle.assert_not_called()
    restarted = KafkaLog([[first], [second]], end=2)
    run_ticker(monkeypatch, restarted, db)
    assert restarted.commits == [{TP: 0}, {TP: 2}]
    db.insert_candle.assert_called_once()
    assert db.insert_candle.call_args.args[0]["trades"] == 2


def feed_record(offset, seconds, exchange="coinbase", sent=None):
    trade = make_trade(str(offset), 2.0).model_copy(update={"exchange": exchange})
    trade.time += timedelta(seconds=seconds)
    message = MarketTradeMessage.from_trades(exchange=exchange, trades=[trade])
    record = kafka_message(message.model_dump_json().encode(), offset)
    if sent is not None:
        record.timestamp = int(make_trade("0", 1).time.timestamp() + sent) * 1000
    return record


def watermark_record(offset, seconds, exchange="coinbase", sent=None):
    record = feed_record(offset, seconds, exchange, sent)
    through = make_trade("0", 1).time + timedelta(seconds=seconds)
    record.value = Watermark(exchange=exchange, through=through).model_dump_json().encode()
    return record


def test_one_fast_venue_clock_does_not_close_the_minute_for_the_others(monkeypatch):
    db = fake_db()
    records = [
        feed_record(0, 0, sent=0),
        feed_record(1, 91, exchange="kraken", sent=1),  # Stamped 90 s ahead, within the allowed skew.
        feed_record(2, 2, sent=2),
        feed_record(3, 70, sent=70),
        watermark_record(4, 70, sent=70),
    ]
    run_ticker(monkeypatch, KafkaLog([records], end=6), db)
    [call] = db.insert_candle.call_args_list
    assert call.args[0]["exchange"] == "coinbase"
    assert call.args[0]["trades"] == 2


def test_a_watermark_closes_minutes_for_its_own_venue_only(monkeypatch):
    db = fake_db()
    records = [
        feed_record(0, 0, sent=0),
        feed_record(1, 0, exchange="kraken", sent=0),
        watermark_record(2, 70, exchange="kraken", sent=70),
        feed_record(3, 2, sent=71),
    ]
    run_ticker(monkeypatch, KafkaLog([records], end=5), db)
    [call] = db.insert_candle.call_args_list
    assert call.args[0]["exchange"] == "kraken"


@pytest.mark.parametrize("timestamp", [None, -1])
def test_event_time_closes_minutes_when_kafka_has_no_timestamp(monkeypatch, timestamp):
    db = fake_db()
    records = [feed_record(0, 0), feed_record(1, 70), watermark_record(2, 70)]
    for record in records:
        record.timestamp = timestamp
    run_ticker(monkeypatch, KafkaLog([records], end=4), db)
    db.insert_candle.assert_called_once()


def test_unanswered_end_offset_request_leaves_the_minute_for_replay(monkeypatch):
    db = fake_db()
    kafka = KafkaLog([[trade_record("first", 0)]], end=1)
    kafka.end_offsets = AsyncMock(side_effect=KafkaTimeoutError)
    with pytest.raises(KafkaTimeoutError):
        run_ticker(monkeypatch, kafka, db)
    db.insert_candle.assert_not_called()
    assert kafka.commits == []


def test_commit_failure_stops_before_next_poll():
    consumer = RecordingConsumer([trade_record("first", 0)], "commit_failure")
    consumer.consumer.batches.append([trade_record("second", 1)])

    async def fail_commit(offsets):
        assert offsets == {TP: 1}
        raise TimeoutError("commit failed")

    consumer.consumer.commit = fail_commit
    with pytest.raises(TimeoutError, match="commit failed"):
        asyncio.run(consumer.run())
    assert [trade.trade_id for trade in consumer.trades] == ["first"]
    assert consumer.dlq_producer.sent == []


def test_idle_revoke_drops_uncommitted_frontier():
    class ReassigningKafka(FakeKafkaConsumer):
        async def getmany(self, **kwargs):
            if len(self.batches) == 1:
                await self.listener.on_partitions_revoked({TP})
                self.listener.on_partitions_assigned({TP})
            return await super().getmany(**kwargs)

    consumer = BufferedConsumer([], "reassigned")
    consumer.consumer = ReassigningKafka([trade_record("unflushed", 5)])
    consumer.consumer.batches.append([trade_record("minute", 10)])
    asyncio.run(consumer.run())
    assert consumer.consumer.commits == [{TP: 5}, {TP: 11}]


def test_untrusted_exchange_labels_are_bounded_without_changing_business_data():
    good = trade_record("ok", 2)
    good.value = good.value.replace(b"coinbase", b"custom-feed")
    consumer = RecordingConsumer(
        [kafka_message(b'{"exchange":"untrusted"}', 0), kafka_message(b"\xff" * 180_000, 1), good],
        "bounded_labels",
    )
    asyncio.run(consumer.run())
    assert consumer.consumer.commits == [{TP: 3}]
    assert consumer.trades[0].exchange == "custom-feed"
    assert json.loads(consumer.dlq_producer.sent[0][1])["exchange"] == "untrusted"
    labels = dict(consumer_group=consumer.group_id, topic=TP.topic, exchange="unknown")
    assert counter_value(messages_consumed_total, **labels) == 1
    assert counter_value(dlq_messages_total, **labels, error_type="ValidationError") == 1


def test_future_trade_rejects_entire_record_on_replay_and_next_record_recovers():
    # Historical data would pass a wall-clock check today. Use the original Kafka time.
    valid = make_trade("first", 100)
    future = make_trade("future", 101)
    future.time = valid.time + timedelta(minutes=5, microseconds=1)
    mixed = MarketTradeMessage.from_trades(exchange="coinbase", trades=[valid, future], timestamp=valid.time)
    bad = kafka_message(mixed.model_dump_json().encode(), 0)
    bad.timestamp = int(valid.time.timestamp() * 1000)
    boundary = trade_record("boundary", 1)
    boundary.timestamp = bad.timestamp - 300_000

    for _ in range(2):
        consumer = RecordingConsumer([bad, boundary], "historical_replay")
        asyncio.run(consumer.run())
        assert [trade.trade_id for trade in consumer.trades] == ["boundary"]
        [(topic, raw)] = consumer.dlq_producer.sent
        assert topic == "market_trades.dlq"
        assert json.loads(raw)["original_offset"] == 0
        assert consumer.consumer.commits == [{TP: 2}]


@pytest.mark.parametrize("timestamp", [None, -1])
def test_missing_kafka_time_uses_wall_clock(timestamp):
    trade = make_trade("future", 100)
    trade.time = datetime.now(UTC) + timedelta(days=1)
    msg = MarketTradeMessage.from_trades(exchange="coinbase", trades=[trade])
    record = kafka_message(msg.model_dump_json().encode(), 0)
    record.timestamp = timestamp
    consumer = RecordingConsumer([record], "missing_time")
    asyncio.run(consumer.run())
    assert not consumer.trades
    assert len(consumer.dlq_producer.sent) == 1
    assert consumer.consumer.commits == [{TP: 1}]


@pytest.mark.parametrize("field", ["trade", "envelope"])
def test_utc_conversion_overflow_goes_to_dlq(field):
    record = trade_record("overflow", 0)
    payload = json.loads(record.value)
    invalid = "0001-01-01T00:00:00+01:00"
    if field == "trade":
        payload["events"][0]["trades"][0]["time"] = invalid
    else:
        payload["timestamp"] = invalid
    record.value = json.dumps(payload).encode()
    consumer = RecordingConsumer([record, trade_record("after", 1)], "utc_overflow")
    asyncio.run(consumer.run())
    assert [trade.trade_id for trade in consumer.trades] == ["after"]
    assert len(consumer.dlq_producer.sent) == 1
    assert consumer.consumer.commits == [{TP: 2}]
