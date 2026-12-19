"""Differential checks for the optional Rust wheel."""

import math
import random

import pytest

from services.consumer.indicators import IndicatorSet, RollingMoments

native = pytest.importorskip("flux_native")


def test_indicator_set_uses_native_windows_and_matches_python():
    default = IndicatorSet()
    assert isinstance(default._prices, native.RollingMoments)
    assert isinstance(default._returns, native.RollingMoments)

    python = IndicatorSet(moments_factory=RollingMoments)
    assert isinstance(python._prices, RollingMoments)
    assert isinstance(python._returns, RollingMoments)
    rust = IndicatorSet(moments_factory=native.RollingMoments)
    rng = random.Random(42)
    prices = [rng.uniform(50_000, 60_000) for _ in range(150)] + [55_000.0] * 25
    for price in prices:
        expected = python.add(price)
        assert rust.add(price) == pytest.approx(expected, rel=1e-13, abs=1e-15)
        assert default.add(price) == pytest.approx(expected, rel=1e-13, abs=1e-15)


@pytest.mark.parametrize("size", [2, 20])
def test_spread_survives_outlier_eviction_and_adjacent_floats(size):
    python = RollingMoments(size)
    rust = native.RollingMoments(size)
    price = 1e12
    adjacent = math.nextafter(price, math.inf)
    for value in [1e14] + [price, adjacent] * size + [price] * size:
        expected = python.add(value)
        actual = rust.add(value)
        if expected is None:
            assert actual is None
        else:
            assert actual == pytest.approx(expected, rel=1e-14, abs=0)


@pytest.mark.parametrize("factory", [RollingMoments, native.RollingMoments])
def test_invalid_inputs_leave_window_intact(factory):
    for size in (0, -1):
        with pytest.raises(ValueError):
            factory(size)
    window = factory(2)
    assert window.add(-1.0) is None
    for value in (math.nan, math.inf, -math.inf):
        with pytest.raises(ValueError):
            window.add(value)
    assert window.add(1.0) == (0.0, 1.0)


@pytest.mark.parametrize("scale", [1e-300, 1e154, 1e250])
def test_finite_spread_when_squared_differences_exceed_float_range(scale):
    for factory in (RollingMoments, native.RollingMoments):
        window = factory(20)
        for price in [scale, 2 * scale] * 10:
            result = window.add(price)
        assert result == pytest.approx((1.5 * scale, 0.5 * scale), rel=1e-14, abs=0)
