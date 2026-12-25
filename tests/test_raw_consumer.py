import asyncio
from datetime import UTC, datetime
from unittest.mock import AsyncMock, patch

import pytest

from services.consumer.raw_consumer import RawConsumer
from services.market_data.models import Trade


def sample(price, exchange="coinbase"):
    return Trade(
        exchange=exchange,
        product_id="BTC-USD",
        trade_id=str(price),
        price=price,
        size=1.5,
        time=datetime.now(UTC),
        side="BUY",
    )


def test_coalesces_snapshots_across_markets_before_commit():
    async def run():
        with patch("services.consumer.base_consumer.BaseConsumer.__init__", return_value=None):
            worker = RawConsumer()
        worker.group_id = "raw_consumer"
        worker.redis = AsyncMock()
        for price in range(1, 500):
            await worker.process_trade(sample(price))
        await worker.process_trade(sample(100, "bitstamp"))
        worker.redis.mset.assert_not_awaited()
        worker.redis.mset.side_effect = OSError("offline")
        with pytest.raises(OSError):
            await worker.on_batch_end()
        worker.redis.mset.reset_mock(side_effect=True)
        await worker.on_batch_end()
        await worker.on_batch_end()
        worker.redis.mset.assert_awaited_once_with(
            {
                "crypto:coinbase:BTC-USD:price": 499,
                "crypto:coinbase:BTC-USD:last_size": 1.5,
                "crypto:bitstamp:BTC-USD:price": 100,
                "crypto:bitstamp:BTC-USD:last_size": 1.5,
            }
        )
        await worker.process_trade(sample(500))
        worker.on_revoke()
        await worker.on_batch_end()
        assert worker.redis.mset.await_count == 1

    asyncio.run(run())


def test_repeated_id_cannot_replace_latest_raw_snapshot():
    with patch("services.consumer.base_consumer.BaseConsumer.__init__", return_value=None):
        worker = RawConsumer()
    worker.group_id = "raw_repeat_test"
    worker.redis = AsyncMock()
    first, second = sample(100), sample(200)
    for update in (first, second, first, first.model_copy(update={"price": 900})):
        asyncio.run(worker.process_trade(update))
        asyncio.run(worker.on_batch_end())
    assert worker.redis.mset.await_count == 2
    worker.redis.mset.assert_awaited_with(
        {
            "crypto:coinbase:BTC-USD:price": 200,
            "crypto:coinbase:BTC-USD:last_size": 1.5,
        }
    )
    worker.on_revoke()
    asyncio.run(worker.process_trade(first))
    asyncio.run(worker.on_batch_end())
    assert worker.redis.mset.await_count == 3
