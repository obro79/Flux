from datetime import UTC, datetime

import pytest

from scripts import local_integration_smoke as smoke
from services.market_data.candles import CandleAggregator
from services.market_data.models import MarketTradeMessage

MINUTE = datetime(2026, 1, 1, tzinfo=UTC)
PRODUCT = "SMOKE-current"


def test_smoke_matches_its_own_sealed_candle(monkeypatch):
    message = MarketTradeMessage.model_validate_json(smoke.smoke_payload(PRODUCT, MINUTE))
    engine = CandleAggregator()
    for trade in message.events[0].trades:
        engine.add_trade(trade)
    assert not engine.flush_ready(MINUTE.replace(minute=1, second=4))
    (row,) = engine.flush_ready(MINUTE.replace(minute=1, second=5))
    row["timestamp"] = row["timestamp"].isoformat().replace("+00:00", "Z")
    monkeypatch.setattr(smoke, "request_json", lambda url: (200, [row]))
    assert smoke.candle_available(PRODUCT, MINUTE)


@pytest.mark.parametrize(
    "change",
    [
        dict(product_id="SMOKE-old"),
        dict(timestamp="2025-12-31T23:59:00Z"),
        dict(volume=5),
        dict(close=90),
        dict(vwap=None),
        dict(trades=2),
    ],
)
def test_smoke_rejects_stale_or_incorrect_rows(monkeypatch, change):
    row = dict(
        exchange="smoke",
        product_id=PRODUCT,
        timestamp=MINUTE.isoformat(),
        open=100,
        high=110,
        low=90,
        close=110,
        volume=4,
        trades=3,
        vwap=102.5,
    )
    monkeypatch.setattr(smoke, "request_json", lambda url: (200, [row | change]))
    assert not smoke.candle_available(PRODUCT, MINUTE)


def test_dlq_counts_only_smoke_traffic(monkeypatch):
    metrics = 'dlq_messages_total{exchange="smoke"} 1\ndlq_messages_total{exchange="kraken"} 3\n'
    monkeypatch.setattr(smoke, "request_text", lambda url: (200, metrics))
    assert smoke.dlq_total() == 1
