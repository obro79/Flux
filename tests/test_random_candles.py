"""Random feeds, kills and restarts against a simple reference. See scripts/random_candles.py."""

import os

import pytest

from scripts.random_candles import FakeTable, try_seed, try_seeds
from services.consumer.ticker_consumer import TickerConsumer

RUNS = int(os.getenv("FLUX_RANDOM_RUNS", "300"))


def test_no_wrong_candle_claims_to_be_complete():
    total = try_seeds(range(RUNS))
    # The runs must be able to fail: candles that are wrong, and most of them not.
    assert total["wrong and marked"] > RUNS / 4
    assert total["complete"] > total["candles"] / 2
    assert total["kills"] > RUNS and total["pauses"] > RUNS / 10
    assert total["runs without trouble"] > RUNS / 20


def replace_always(self, candle):
    self.by_key[self._key(candle)] = self._new(candle)


def ignore_late(self, candle, offsets):
    self.by_key.setdefault(self._key(candle), self._new(candle))


async def ignore_missing_records(self, partition, records):
    self._offsets.processed[partition] = records[0].offset
    await TickerConsumer._real_process(self, partition, records)


def bounds_before_candles(self, gaps, candles, late, bounds):
    for bound in bounds:
        self.db.save_feed_state(*bound)
    TickerConsumer._real_write(self, gaps, candles, late, [])


@pytest.mark.parametrize(
    ("owner", "name", "broken"),
    [
        (FakeTable, "insert_candle", replace_always),
        (FakeTable, "add_late_trades", ignore_late),
        (FakeTable, "insert_gap", lambda *args: None),
        (TickerConsumer, "_write", bounds_before_candles),
        (TickerConsumer, "defer_until_durable", lambda *args: None),
        (TickerConsumer, "_doubt_everyone", lambda *args: None),
        (TickerConsumer, "_process_partition", ignore_missing_records),
    ],
)
def test_the_check_notices_a_broken_rule(monkeypatch, owner, name, broken):
    monkeypatch.setattr(TickerConsumer, "_real_write", TickerConsumer._write, raising=False)
    monkeypatch.setattr(TickerConsumer, "_real_process", TickerConsumer._process_partition, raising=False)
    monkeypatch.setattr(owner, name, broken)
    with pytest.raises(AssertionError, match="seed"):
        for seed in range(2000):
            try_seed(seed, FakeTable())
