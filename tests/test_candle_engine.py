from datetime import datetime, timedelta, timezone
from itertools import permutations

import pytest

from services.market_data.candles import CandleAggregator
from services.market_data.models import Trade

START = datetime(2025, 1, 1, tzinfo=timezone.utc)


def trade(trade_id="1", seconds=0, **kwargs):
    values = dict(exchange="coinbase", product_id="BTC-USD", size=1, price=100, side="BUY")
    values.update(kwargs)
    return Trade(trade_id=trade_id, time=START + timedelta(seconds=seconds), **values)


def test_id_scope_and_first_payload_wins():
    engine = CandleAggregator()
    assert engine.add_trade(trade()) == "accepted"
    assert engine.add_trade(trade(seconds=59, price=1, size=100)) == "duplicate"
    assert engine.add_trade(trade(seconds=60)) == "accepted"
    assert engine.add_trade(trade(exchange="kraken")) == "accepted"
    assert engine.add_trade(trade(product_id="ETH-USD")) == "accepted"
    rows = engine.flush_all()
    assert len(rows) == 4
    for row in rows:
        assert row["volume"] == row["trades"] == 1
        assert row["high"] == row["low"] == row["vwap"] == 100
    assert not engine.buffers
    assert engine.flush_all() == []
    assert engine.add_trade(trade("new")) == "late"


def test_equal_times_use_lexical_ids_in_every_arrival_order():
    trades = [trade("2", price=60), trade("10", price=90, size=3), trade("11", price=40)]
    for sequence in permutations(trades):
        engine = CandleAggregator()
        for item in sequence:
            engine.add_trade(item)
        assert engine.flush_all() == [
            dict(
                exchange="coinbase",
                product_id="BTC-USD",
                timestamp=START,
                open=90,
                close=60,
                high=90,
                low=40,
                volume=5,
                trades=3,
                vwap=74,
            )
        ]


def test_monotonic_watermark_includes_empty_minutes_and_exact_boundary():
    engine = CandleAggregator(grace_period=timedelta(milliseconds=100))
    deadline = START + timedelta(minutes=1, milliseconds=100)
    engine.add_trade(trade())
    assert engine.flush_ready(deadline - timedelta(microseconds=1)) == []
    assert engine.add_trade(trade("2")) == "accepted"
    assert engine.flush_ready(deadline)[0]["trades"] == 2
    assert engine.flush_ready(START) == []
    assert engine.add_trade(trade()) == "late"
    assert engine.add_trade(trade(exchange="kraken")) == "late"
    assert engine.add_trade(trade(seconds=60)) == "accepted"


def test_backfill_releases_old_dedup_state():
    engine = CandleAggregator()
    for index in range(1000):
        assert engine.add_trade(trade(seconds=index * 60)) == "accepted"
        engine.flush_ready(START + timedelta(minutes=index, seconds=5))
        assert len(engine.buffers) == 1
    assert len(engine.flush_all()) == 1
    assert not engine.buffers


def test_negative_grace_invalid():
    with pytest.raises(ValueError):
        CandleAggregator(timedelta(seconds=-1))


def test_snapshot_is_detached_and_does_not_close_the_minute():
    engine = CandleAggregator()
    first = trade(seconds=40)
    engine.add_trade(first)
    snapshot = engine.snapshot(first)
    assert snapshot["timestamp"] == START
    assert engine.add_trade(trade("2", seconds=20, price=90)) == "accepted"
    assert snapshot["open"] == 100
    snapshot["close"] = 0
    (final,) = engine.flush_all()
    assert final["open"] == 90
    assert final["close"] == 100


def test_cutoff_before_first_representable_minute_keeps_bucket_open():
    engine = CandleAggregator()
    start = datetime.min.replace(tzinfo=timezone.utc)
    engine.add_trade(trade().model_copy(update={"time": start}))
    assert engine.flush_ready(start) == []
    assert engine.flush_ready(start + timedelta(seconds=65))[0]["timestamp"] == start
