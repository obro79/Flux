from services.ingestion.exchanges.normalizers import (
    normalize_coinbase_message,
    normalize_kraken_message,
)


def test_normalize_coinbase_message_builds_shared_schema() -> None:
    payload = {
        "channel": "market_trades",
        "timestamp": "2026-04-13T22:37:22.952905057Z",
        "events": [
            {
                "type": "update",
                "trades": [
                    {
                        "product_id": "BTC-USD",
                        "trade_id": "1000273158",
                        "price": "74214",
                        "size": "0.0173",
                        "time": "2026-04-13T22:37:22.888019Z",
                        "side": "buy",
                    }
                ],
            }
        ],
    }

    message = normalize_coinbase_message(payload)

    assert message is not None
    assert message.exchange == "coinbase"
    trade = message.events[0].trades[0]
    assert trade.exchange == "coinbase"
    assert trade.side == "BUY"
    assert trade.product_id == "BTC-USD"


def test_normalize_kraken_message_builds_shared_schema() -> None:
    payload = {
        "channel": "trade",
        "type": "update",
        "timestamp": "2026-04-13T22:37:22.952905057Z",
        "symbol": "BTC/USD",
        "data": [
            {
                "symbol": "BTC/USD",
                "side": "sell",
                "trade_id": 42,
                "price": 74214.1,
                "qty": 0.5,
                "timestamp": "2026-04-13T22:37:22.888019Z",
            }
        ],
    }

    message = normalize_kraken_message(
        payload,
        symbol_map={"BTC/USD": "BTC-USD"},
    )

    assert message is not None
    assert message.exchange == "kraken"
    trade = message.events[0].trades[0]
    assert trade.exchange == "kraken"
    assert trade.product_id == "BTC-USD"
    assert trade.trade_id == "42"
    assert trade.side == "SELL"


def test_kraken_maps_each_symbol_and_uses_latest_row_time() -> None:
    row = {"trade_id": 7, "price": 3, "qty": 2, "timestamp": "2026-01-01T00:00:01Z", "side": "buy"}
    message = normalize_kraken_message(
        {
            "channel": "trade",
            "type": "update",
            "data": [
                dict(row, symbol="BTC/USD"),
                dict(row, symbol="ABC/USD"),
                dict(row, symbol="ETH/USD", price="NaN"),
                dict(row, symbol="ETH/USD", timestamp="2026-01-01T00:00:00Z"),
            ],
        },
        symbol_map={"BTC/USD": "BTC-USD", "ETH/USD": "ETH-USD"},
    )
    assert message is not None
    trades = message.events[0].trades
    assert [t.product_id for t in trades] == ["BTC-USD", "ETH-USD"]
    assert message.timestamp == trades[0].time
    assert trades[0].taker_side == "BUY"


def test_coinbase_preserves_event_types_and_maker_side() -> None:
    row = {
        "product_id": "ETH-USD",
        "trade_id": "10",
        "price": "12",
        "size": "2",
        "time": "2026-01-01T00:00:00Z",
        "side": "SELL",
    }
    payload = {
        "channel": "market_trades",
        "timestamp": row["time"],
        "events": [
            {"type": "snapshot", "trades": [row]},
            {"type": "update", "trades": [{}, dict(row, trade_id=None), dict(row, trade_id="11")]},
        ],
    }
    message = normalize_coinbase_message(payload)
    assert message is not None
    assert [event.type for event in message.events] == ["snapshot", "update"]
    (trade,) = message.events[1].trades
    assert trade.side == "SELL"
    assert trade.taker_side == "BUY"
    assert normalize_coinbase_message(dict(payload, channel="subscriptions")) is None
