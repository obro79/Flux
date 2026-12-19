import asyncio
from datetime import UTC, datetime
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from aiokafka import TopicPartition
from prometheus_client import REGISTRY

from services.consumer.base_consumer import METRIC_EXCHANGES, BaseConsumer
from services.consumer.indicator_consumer import IndicatorEngineConsumer
from services.consumer.raw_consumer import RawConsumer
from services.market_data.dedup import RecentTrades
from services.market_data.models import Trade


def sample(metric, group, **labels):
    return REGISTRY.get_sample_value(metric, {"consumer_group": group, **labels})


@pytest.mark.parametrize("cls,group", [(RawConsumer, "raw_consumer"), (IndicatorEngineConsumer, "indicator_engine")])
def test_conflict_metrics_exist_before_the_first_observation(cls, group):
    with patch.object(BaseConsumer, "__init__", return_value=None):
        cls()
    for exchange in METRIC_EXCHANGES | {"unknown"}:
        assert sample("snapshot_trades_total", group, exchange=exchange, result="conflict") is not None


def test_snapshot_metrics_count_skips_evictions_and_failed_writes_once():
    group = "snapshot_telemetry_test"
    with patch.object(BaseConsumer, "__init__", return_value=None):
        worker = RawConsumer()
    worker.group_id = group
    worker.recent = RecentTrades(capacity=2)
    worker.redis = AsyncMock()
    worker._processing = True
    first = Trade(
        exchange="custom-feed",
        product_id="BTC-USD",
        trade_id="a",
        price=100,
        size=1,
        side="BUY",
        time=datetime(2026, 1, 1, tzinfo=UTC),
    )

    async def run():
        for update in (
            first,
            first,
            first.model_copy(update={"size": 4}),
            first.model_copy(update={"trade_id": "b"}),
            first.model_copy(update={"trade_id": "c"}),
        ):
            await worker.process_trade(update)
        worker.redis.mset.side_effect = OSError("offline")
        with pytest.raises(OSError):
            await worker.on_batch_end()
        worker.redis.mset.side_effect = None
        await worker.on_batch_end()
        await worker.on_batch_end()

    asyncio.run(run())
    for result, count in {"new": 3, "duplicate": 1, "conflict": 1}.items():
        assert sample("snapshot_trades_total", group, exchange="unknown", result=result) == count
    assert sample("snapshot_trades_total", group, exchange=first.exchange, result="new") is None
    assert sample("snapshot_write_duration_seconds_count", group) == 2
    assert sample("snapshot_dedup_entries", group) == 2
    assert sample("snapshot_dedup_evictions_total", group) == 1
    worker.on_revoke()
    assert sample("snapshot_dedup_entries", group) == 0
    assert sample("snapshot_dedup_evictions_total", group) == 1


def test_revocation_during_pipeline_entry_prevents_transaction_execution():
    with patch.object(BaseConsumer, "__init__", return_value=None):
        worker = IndicatorEngineConsumer()
    worker._processing = True

    worker.group_id = "revoked_pipeline_test"
    worker.redis = MagicMock()
    pipeline = worker.redis.pipeline.return_value
    pipeline.execute = AsyncMock()

    async def enter_pipeline():
        worker.on_partitions_revoked({TopicPartition("market_trades", 0)})
        return pipeline

    pipeline.__aenter__.side_effect = enter_pipeline
    with pytest.raises(RuntimeError, match="assignment changed"):
        asyncio.run(worker.publish_to_redis({}, ["indicator:coinbase:BTC-USD:rsi_14"]))
    pipeline.execute.assert_not_awaited()
