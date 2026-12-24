import asyncio
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

import pytest
from aiokafka import TopicPartition
from prometheus_client import REGISTRY
from tenacity import RetryError, stop_after_attempt, wait_none

from services.consumer.base_consumer import BaseConsumer
from services.consumer.indicator_consumer import IndicatorEngineConsumer
from services.consumer.indicators import DefaultMoments, RollingMoments, RunningRSI, RunningSMA
from services.consumer.offsets import OffsetTracker
from services.market_data.indicator_catalog import INDICATORS
from services.market_data.models import MarketTradeMessage, Trade


class FakePipeline:
    def __init__(self, db):
        self.db = db
        self.values = {}
        self.missing = ()

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        pass

    def mset(self, values):
        self.values = values

    def delete(self, *keys):
        self.missing = keys

    async def execute(self):
        self.db.transactions += 1
        if self.values:
            await self.db.mset(self.values)
        if self.missing:
            self.db.deletes += 1
            for key in self.missing:
                self.db.store.pop(key, None)


class FakeRedis:
    def __init__(self):
        self.store = {}
        self.transactions = self.msets = self.deletes = 0

    def pipeline(self, *, transaction):
        assert transaction
        return FakePipeline(self)

    async def mset(self, values):
        self.msets += 1
        self.store.update(values)


def make_engine(*, use_catalog=False) -> IndicatorEngineConsumer:
    with patch.object(BaseConsumer, "__init__", return_value=None):
        engine = IndicatorEngineConsumer(use_catalog=use_catalog)
    engine.group_id = "indicator_engine_test"
    engine.redis = FakeRedis()
    engine.consumer = SimpleNamespace(assignment=Mock(return_value=set()), commit=AsyncMock())
    engine._offsets = OffsetTracker()
    if not use_catalog:
        engine.add_indicator("sma_2", RunningSMA, window_size=2)
        engine.add_indicator("rsi_2", RunningRSI, window_size=2)
    return engine


def trade(exchange: str, price: float) -> Trade:
    return Trade(
        exchange=exchange,
        trade_id=f"{exchange}-{price}",
        product_id="BTC-USD",
        price=price,
        size=1.0,
        side="BUY",
        time=datetime(2026, 4, 13, 22, 40, tzinfo=UTC),
    )


def test_indicators_are_written_per_exchange_and_product() -> None:
    engine = make_engine()

    asyncio.run(engine.process_trade(trade("coinbase", 100.0)))
    asyncio.run(engine.process_trade(trade("kraken", 200.0)))
    asyncio.run(engine.process_trade(trade("coinbase", 102.0)))

    store = engine.redis.store
    assert store["indicator:coinbase:BTC-USD:sma_2"] == 101.0
    assert store["indicator:kraken:BTC-USD:sma_2"] == 200.0


def test_warming_indicators_are_not_written() -> None:
    engine = make_engine()

    asyncio.run(engine.process_trade(trade("coinbase", 100.0)))

    assert "indicator:coinbase:BTC-USD:rsi_2" not in engine.redis.store


def test_each_product_gets_independent_indicator_state() -> None:
    engine = make_engine()

    coinbase = engine.get_indicators("coinbase:BTC-USD")
    kraken = engine.get_indicators("kraken:BTC-USD")

    assert coinbase["sma_2"] is not kraken["sma_2"]
    assert engine.get_indicators("coinbase:BTC-USD") is coinbase


def batch():
    records = []
    for offset, exchange in enumerate(("coinbase", "kraken")):
        trades = [trade(exchange, 100.0 + 50 * offset + i) for i in range(40)]
        message = MarketTradeMessage.from_trades(exchange=exchange, trades=trades)
        records.append(
            SimpleNamespace(
                topic="market_trades", offset=offset, timestamp=None, value=message.model_dump_json().encode()
            )
        )
    return {TopicPartition("market_trades", 0): records}


def test_catalog_reports_the_active_statistics_backend():
    make_engine(use_catalog=True)
    expected = "python" if DefaultMoments is RollingMoments else "rust"
    assert REGISTRY.get_sample_value("indicator_moments_info", {"backend": expected}) == 1


def test_catalog_advances_every_trade_and_coalesces_both_markets():
    engine = make_engine(use_catalog=True)
    asyncio.run(engine._process_batch(batch()))
    db = engine.redis
    assert (db.msets, db.deletes, db.transactions) == (1, 0, 0)
    assert set(db.store) == {
        f"indicator:{exchange}:BTC-USD:{name}" for exchange in ("coinbase", "kraken") for name in INDICATORS
    }
    assert db.store["indicator:coinbase:BTC-USD:sma_5"] == 137
    assert db.store["indicator:kraken:BTC-USD:sma_5"] == 187
    assert db.store["indicator:coinbase:BTC-USD:macd"] == pytest.approx(7)
    engine.consumer.commit.assert_awaited_once_with({TopicPartition("market_trades", 0): 2})
    asyncio.run(engine.on_batch_end())
    assert db.msets == 1


def test_reassignment_removes_stale_warmed_fields_on_next_snapshot():
    engine = make_engine(use_catalog=True)
    asyncio.run(engine._process_batch(batch()))
    engine.on_revoke()
    asyncio.run(engine.process_trade(trade("coinbase", 42.0)))
    db = engine.redis
    assert (db.msets, db.deletes, db.transactions) == (2, 1, 1)
    assert {k: v for k, v in db.store.items() if "coinbase" in k} == {
        "indicator:coinbase:BTC-USD:sma_5": 42,
        "indicator:coinbase:BTC-USD:ema_12": 42,
    }
    assert db.store["indicator:kraken:BTC-USD:macd"] == pytest.approx(7)


def test_failed_redis_batch_never_commits(monkeypatch):
    engine = make_engine(use_catalog=True)
    engine.redis.mset = AsyncMock(side_effect=ConnectionError("unavailable"))
    monkeypatch.setattr(engine.publish_to_redis.retry, "wait", wait_none())
    monkeypatch.setattr(engine.publish_to_redis.retry, "stop", stop_after_attempt(2))
    with pytest.raises(RetryError):
        asyncio.run(engine._process_batch(batch()))
    assert engine.redis.mset.await_count == 2
    engine.consumer.commit.assert_not_awaited()


def test_duplicate_and_conflicting_trades_do_not_advance_indicator_windows():
    engine = make_engine()
    engine.add_indicator("sma_3", RunningSMA, window_size=3)
    first = trade("coinbase", 10.0)
    second = trade("coinbase", 20.0)
    conflict = first.model_copy(update={"price": 1000})
    tp = TopicPartition("market_trades", 0)

    def apply(offset, trades):
        message = MarketTradeMessage.from_trades(exchange="coinbase", trades=trades)
        record = SimpleNamespace(
            topic=tp.topic, offset=offset, timestamp=None, value=message.model_dump_json().encode()
        )
        asyncio.run(engine._process_batch({tp: [record]}))

    apply(0, [first, second])
    apply(1, [first, conflict])
    assert engine.redis.msets == 1
    assert engine.redis.store["indicator:coinbase:BTC-USD:sma_3"] == 15
    assert "indicator:coinbase:BTC-USD:rsi_2" not in engine.redis.store
    engine.consumer.commit.assert_awaited_with({tp: 2})

    apply(2, [trade("coinbase", 30.0)])
    assert engine.redis.store["indicator:coinbase:BTC-USD:sma_3"] == 20
    engine.on_revoke()
    apply(3, [first])
    assert engine.redis.store["indicator:coinbase:BTC-USD:sma_3"] == 10
    assert "indicator:coinbase:BTC-USD:rsi_2" not in engine.redis.store


@pytest.mark.parametrize("revoke_during", ["write", "backoff"])
def test_revocation_stops_redis_retries_before_the_next_write(monkeypatch, revoke_during):
    engine = make_engine(use_catalog=True)
    records = batch()

    async def fail_first_write(values):
        if engine.redis.mset.await_count > 1:
            engine.redis.store.update(values)
            return
        if revoke_during == "write":
            engine.on_partitions_revoked(set(records))
        raise OSError("Redis disconnected")

    async def backoff(seconds):
        engine.on_partitions_revoked(set(records))

    engine.redis.mset = AsyncMock(side_effect=fail_first_write)
    sleep = AsyncMock(side_effect=backoff)
    monkeypatch.setattr(engine.publish_to_redis.retry, "sleep", sleep)
    with pytest.raises(RuntimeError, match="assignment changed"):
        asyncio.run(engine._process_batch(records))
    assert sleep.await_count == (1 if revoke_during == "backoff" else 0)
    engine.redis.mset.assert_awaited_once()
    engine.consumer.commit.assert_not_awaited()
