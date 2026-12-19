import math
import random
import statistics

import pytest

from services.consumer.indicators import IndicatorSet, RollingMoments
from services.market_data.indicator_catalog import INDICATORS


def test_first_available_trade_and_constant_price():
    first = {
        "sma_5": 1,
        "rsi_14": 15,
        "ema_12": 1,
        "bb_lower_20": 20,
        "bb_middle_20": 20,
        "bb_upper_20": 20,
        "macd": 26,
        "macd_signal": 34,
        "macd_histogram": 34,
        "volatility_20": 21,
    }
    engine = IndicatorSet()
    assert tuple(first) == INDICATORS
    for i in range(1, 41):
        result = engine.add(42)
        assert tuple(result) == INDICATORS
        assert {k for k, v in result.items() if v is not None} == {k for k, n in first.items() if n <= i}
    assert list(result.values()) == [42, 100, 42, 42, 42, 42, 0, 0, 0, 0]


def batch_ema(values, period):
    seed = statistics.fmean(values[:period])
    decay = (period - 1) / (period + 1)
    tail = values[period:]
    return seed * decay ** len(tail) + (1 - decay) * math.fsum(
        value * decay**i for i, value in enumerate(reversed(tail))
    )


def test_catalog_matches_batch_references():
    rng = random.Random(5)
    engine = IndicatorSet()
    prices = []
    macds = []
    for _ in range(160):
        price = rng.uniform(75, 150)
        prices.append(price)
        result = engine.add(price)
        assert result["sma_5"] == pytest.approx(statistics.fmean(prices[-5:]))
        fast = batch_ema(prices, 12) if len(prices) >= 12 else price
        assert result["ema_12"] == pytest.approx(fast)
        if len(prices) >= 20:
            mean = statistics.fmean(prices[-20:])
            spread = 2 * statistics.pstdev(prices[-20:])
            assert result["bb_middle_20"] == pytest.approx(mean)
            assert result["bb_lower_20"] == pytest.approx(mean - spread)
            assert result["bb_upper_20"] == pytest.approx(mean + spread)
        if len(prices) >= 21:
            returns = [math.log(b / a) for a, b in zip(prices[-21:-1], prices[-20:], strict=True)]
            assert result["volatility_20"] == pytest.approx(statistics.pstdev(returns), abs=1e-13)
        if len(prices) >= 26:
            macds.append(fast - batch_ema(prices, 26))
            assert result["macd"] == pytest.approx(macds[-1], abs=1e-12)
        if len(macds) >= 9:
            signal = batch_ema(macds, 9)
            assert result["macd_signal"] == pytest.approx(signal, abs=1e-12)
            assert result["macd_histogram"] == pytest.approx(macds[-1] - signal, abs=1e-12)


def test_small_spread_after_large_rolling_changes():
    moments = RollingMoments(20)
    prices = [1e14, 1e-8] + [1e9 + i * 0.000001 for i in range(20)]
    for price in prices:
        result = moments.add(price)
    assert result[1] == pytest.approx(statistics.pstdev(prices[-20:]), rel=1e-14)
    for _ in range(20):
        result = moments.add(123.456)
    assert result == (123.456, 0.0)


@pytest.mark.parametrize("price", [0, -1, math.inf, math.nan])
def test_invalid_price_does_not_change_state(price):
    engine = IndicatorSet()
    with pytest.raises(ValueError):
        engine.add(price)
    assert engine.add(4) == IndicatorSet().add(4)
