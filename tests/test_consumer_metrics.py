import asyncio

import pytest
from aiokafka import TopicPartition
from prometheus_client import REGISTRY

from services.consumer.base_consumer import BaseConsumer
from services.consumer.metrics import consumer_lag
from services.market_data.models import Trade


class DummyConsumer(BaseConsumer):
    async def process_trade(self, trade: Trade) -> None:
        return None


class FakeKafkaConsumer:
    def __init__(self) -> None:
        self._assignments = {
            TopicPartition("market_trades", 0),
            TopicPartition("market_trades", 1),
        }
        self._end_offsets = {
            TopicPartition("market_trades", 0): 10,
            TopicPartition("market_trades", 1): 3,
        }
        self._positions = {
            TopicPartition("market_trades", 0): 7,
            TopicPartition("market_trades", 1): 3,
        }

    def assignment(self) -> set[TopicPartition]:
        return self._assignments

    async def end_offsets(
        self,
        assignments: set[TopicPartition],
    ) -> dict[TopicPartition, int]:
        return {assignment: self._end_offsets[assignment] for assignment in assignments}

    async def position(self, partition: TopicPartition) -> int:
        return self._positions[partition]


def test_update_lag_metrics_uses_end_offsets_and_positions() -> None:
    consumer = DummyConsumer.__new__(DummyConsumer)
    consumer.group_id = "test_group"
    consumer.consumer = FakeKafkaConsumer()

    asyncio.run(consumer.update_lag_metrics())

    assert (
        consumer_lag.labels(
            consumer_group="test_group",
            topic="market_trades",
            partition="0",
        )._value.get()
        == 3
    )
    assert (
        consumer_lag.labels(
            consumer_group="test_group",
            topic="market_trades",
            partition="1",
        )._value.get()
        == 0
    )


def test_extract_exchange_handles_malformed_raw_payload() -> None:
    assert DummyConsumer.extract_exchange(b'{"exchange":"unknown","broken":true') == "unknown"


def test_batch_telemetry_samples_each_partition_and_releases_pins(monkeypatch):
    from datetime import UTC, datetime
    from types import SimpleNamespace
    from unittest.mock import AsyncMock

    from services.consumer.offsets import OffsetTracker
    from services.market_data.models import MarketTradeMessage

    def sample(name):
        return REGISTRY.get_sample_value("consumer_" + name, {"consumer_group": consumer.group_id})

    def record(offset, timestamp):
        trade = Trade(
            exchange="coinbase",
            product_id="BTC-USD",
            trade_id=str(offset),
            price=100,
            size=1,
            side="BUY",
            time=datetime.fromtimestamp(timestamp, UTC),
        )
        msg = MarketTradeMessage.from_trades(exchange="coinbase", trades=[trade, trade])
        return SimpleNamespace(value=msg.model_dump_json().encode(), offset=offset, topic="market_trades")

    class Buffered(DummyConsumer):
        async def process_trade(self, trade):
            self.defer_until_durable("open")

    consumer = Buffered.__new__(Buffered)
    consumer.group_id = "sampled_batch"
    consumer.consumer = FakeKafkaConsumer()
    consumer.consumer.highwater = lambda tp: 100
    consumer.consumer.commit = AsyncMock()
    consumer._offsets = OffsetTracker()
    first, second = sorted(consumer.consumer.assignment())
    monkeypatch.setattr("services.consumer.base_consumer.time", lambda: 1000)
    batch = {
        first: [SimpleNamespace(value=None, offset=0), record(1, 990), record(2, 5)],
        second: [record(8, 1002)],
    }
    asyncio.run(consumer._process_batch(batch))
    assert sample("event_age_seconds_count") == 2
    assert sample("event_age_seconds_sum") == 10
    assert sample("future_events_total") == 1
    assert sample("batch_duration_seconds_count") == 1
    assert sample("commit_duration_seconds_count") == 1
    assert sample("pinned_offsets") == 3

    asyncio.run(consumer._process_batch({}))
    assert sample("pinned_offsets") == 3
    assert sample("commit_duration_seconds_count") == 1
    consumer.mark_durable("open")
    asyncio.run(consumer._process_batch({}))
    assert sample("pinned_offsets") == 0
    assert sample("commit_duration_seconds_count") == 2
    assert sample("batch_duration_seconds_count") == 1
    assert sample("event_age_seconds_count") == 2


@pytest.mark.parametrize("interrupted", ["end_offsets", "position"])
def test_revoke_drops_lag_and_invalidates_outstanding_samples(monkeypatch, interrupted):
    consumer = DummyConsumer.__new__(DummyConsumer)
    consumer.group_id = f"rebalance_{interrupted}"
    kafka = consumer.consumer = FakeKafkaConsumer()
    tp = TopicPartition("market_trades", 0)
    kafka._assignments = {tp}
    labels = {"consumer_group": consumer.group_id, "topic": tp.topic, "partition": "0"}
    asyncio.run(consumer.update_lag_metrics())
    assert REGISTRY.get_sample_value("consumer_lag", labels) == 3

    original = getattr(kafka, interrupted)

    async def rebalance(arg):
        result = await original(arg)
        consumer.on_partitions_revoked({tp})
        assert REGISTRY.get_sample_value("consumer_lag", labels) is None
        # Kafka may still expose the old assignment until the join completes.
        await consumer.update_lag_metrics()
        consumer.on_partitions_assigned({tp})
        return result

    with monkeypatch.context() as patch:
        patch.setattr(kafka, interrupted, rebalance)
        asyncio.run(consumer.update_lag_metrics())
    assert REGISTRY.get_sample_value("consumer_lag", labels) is None
    kafka._positions[tp] = 10
    asyncio.run(consumer.update_lag_metrics())
    assert REGISTRY.get_sample_value("consumer_lag", labels) == 0
