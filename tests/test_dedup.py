import pytest

from services.market_data.dedup import RecentTrades
from services.market_data.models import Trade


def trade(**overrides) -> Trade:
    fields = dict(
        exchange="coinbase",
        product_id="BTC-USD",
        trade_id="42",
        time="2026-01-01T00:00:59.999999Z",
        price=100,
        size=2,
        side="BUY",
    )
    return Trade(**(fields | overrides))


@pytest.mark.parametrize("capacity", [0, -1, True, 1.5, "2"])
def test_capacity_must_be_positive_integer(capacity):
    with pytest.raises(ValueError, match="capacity"):
        RecentTrades(capacity)


def test_identity_scopes_and_utc_minute_boundary():
    cache = RecentTrades()
    assert cache.capacity == 65_536
    assert cache.observe(trade()) == "new"
    assert cache.observe(trade(time="2025-12-31T16:00:59.999999-08:00")) == "duplicate"
    assert cache.observe(trade(time="2025-12-31T16:01:00-08:00")) == "new"
    assert cache.observe(trade(exchange="kraken")) == "new"
    assert cache.observe(trade(product_id="ETH-USD")) == "new"
    assert cache.observe(trade(trade_id="042")) == "new"
    assert len(cache) == 5


@pytest.mark.parametrize(
    "change", [{"price": 99}, {"size": 1}, {"side": "SELL"}, {"time": "2026-01-01T00:00:59.999998Z"}]
)
def test_conflicts_never_replace_first_payload(change):
    cache = RecentTrades(1)
    original = trade()
    assert cache.observe(original) == "new"
    original.price = 123  # The cache must not retain the mutable model.
    assert cache.observe(trade(**change)) == "conflict"
    assert cache.observe(trade(**change)) == "conflict"
    assert cache.observe(trade()) == "duplicate"
    assert len(cache) == 1
    assert cache.evictions == 0


def test_shared_fifo_does_not_refresh_or_retain_evicted_payloads():
    cache = RecentTrades(2)
    assert cache.observe(trade()) == "new"
    assert cache.observe(trade(exchange="kraken")) == "new"
    assert cache.observe(trade()) == "duplicate"
    assert cache.observe(trade(size=9)) == "conflict"
    assert cache.observe(trade(product_id="ETH-USD")) == "new"
    assert cache.observe(trade(exchange="kraken")) == "duplicate"
    assert cache.observe(trade(size=9)) == "new"
    assert cache.observe(trade()) == "conflict"
    assert len(cache) == cache.capacity == 2
    assert cache.evictions == 2
    cache.clear()
    assert len(cache) == cache.evictions == 0
    assert cache.observe(trade()) == "new"
