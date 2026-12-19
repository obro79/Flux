import asyncio
import json
from datetime import UTC, datetime
from unittest.mock import MagicMock

import psycopg2
import pytest
from redis.exceptions import RedisError

from services.observatory import outputs as source
from services.products import PRODUCTS

MARKETS = [(venue, product) for venue in ("coinbase", "kraken", "bitstamp", "bitfinex") for product in PRODUCTS]


@pytest.fixture
def stores(monkeypatch):
    monkeypatch.setenv("REDIS_URL", "redis://:SECRET@127.0.0.1:16479/2")
    monkeypatch.setenv("DATABASE_URL", "postgresql://flux:SECRET@127.0.0.1:15532/postgres")
    redis = MagicMock()
    monkeypatch.setattr(source.redis, "Redis", redis)
    client = redis.return_value.__aenter__.return_value
    client.mget.return_value = [b"123.5", b"3", b"120", b"0", b"118"] * len(MARKETS)
    connect = MagicMock()
    monkeypatch.setattr(source.psycopg2, "connect", connect)
    cursor = connect.return_value.cursor.return_value.__enter__.return_value
    cursor.fetchone.return_value = (
        "bitstamp",
        "ETH-USD",
        datetime(2026, 1, 1, tzinfo=UTC),
        100.0,
        104.0,
        99.0,
        103.0,
        12.0,
        102.0,
        8,
    )
    return redis, client, connect, cursor


def test_outputs_read_all_markets_and_latest_persisted_candle(stores):
    redis, client, connect, cursor = stores
    snapshot = asyncio.run(source.outputs())
    assert [(m["venue"], m["asset"]) for m in snapshot["markets"]] == MARKETS
    assert snapshot["markets"][0] == {
        "venue": "coinbase",
        "asset": "BTC-USD",
        "price": 123.5,
        "size": 3,
        "sma5": 120,
        "rsi14": 0,
        "ema12": 118,
        "time": None,
    }
    assert snapshot["candle"] == {
        "venue": "bitstamp",
        "asset": "ETH-USD",
        "time": 1767225600000,
        "open": 100,
        "high": 104,
        "low": 99,
        "close": 103,
        "volume": 12,
        "vwap": 102,
        "trades": 8,
    }
    assert redis.call_args.kwargs["db"] == 2
    client.mget.assert_awaited_once()
    keys = client.mget.await_args.args[0]
    assert len(set(keys)) == 5 * len(MARKETS)
    assert keys[-5:] == [
        "crypto:bitfinex:DOT-USD:price",
        "crypto:bitfinex:DOT-USD:last_size",
        "indicator:bitfinex:DOT-USD:sma_5",
        "indicator:bitfinex:DOT-USD:rsi_14",
        "indicator:bitfinex:DOT-USD:ema_12",
    ]
    assert "default_transaction_read_only=on" in connect.call_args.kwargs["options"]
    venues, products = cursor.execute.call_args.args[1]
    assert list(zip(venues, products, strict=True)) == MARKETS
    connect.return_value.close.assert_called_once()
    assert "SECRET" not in json.dumps(snapshot, allow_nan=False)


def test_unknown_values_are_not_fabricated(stores):
    _, client, _, cursor = stores
    client.mget.return_value = [b"3", None, b"nan", b"101", b"bad"] + [b"inf"] * (5 * (len(MARKETS) - 1))
    cursor.fetchone.return_value = None
    assert asyncio.run(source.outputs()) == {
        "markets": [
            {
                "venue": "coinbase",
                "asset": "BTC-USD",
                "price": 3,
                "size": None,
                "sma5": None,
                "rsi14": None,
                "ema12": None,
                "time": None,
            }
        ],
        "candle": None,
    }


def test_store_failures_are_independent(stores):
    _, client, connect, _ = stores
    client.mget.side_effect = RedisError("SECRET")
    snapshot = asyncio.run(source.outputs())
    assert snapshot["markets"] == [] and snapshot["candle"]["trades"] == 8
    client.mget.side_effect = None
    connect.side_effect = psycopg2.OperationalError("SECRET")
    snapshot = asyncio.run(source.outputs())
    assert snapshot["candle"] is None and len(snapshot["markets"]) == len(MARKETS)
    assert "SECRET" not in json.dumps(snapshot)


def test_stalled_redis_does_not_block_candle(stores, monkeypatch):
    async def stall(keys):
        await asyncio.Future()

    _, client, _, _ = stores
    client.mget.side_effect = stall
    monkeypatch.setattr(source, "_TIMEOUT", 0.1)
    snapshot = asyncio.run(source.outputs())
    assert snapshot["markets"] == [] and snapshot["candle"]["open"] == 100


def test_only_loopback_connections(stores, monkeypatch):
    redis, _, connect, _ = stores
    monkeypatch.setenv("DATABASE_URL", "host=localhost hostaddr=192.0.2.1")
    monkeypatch.setenv("REDIS_URL", "redis://localhost?host=example.com")
    assert asyncio.run(source.outputs()) == {"markets": [], "candle": None}
    redis.assert_not_called()
    connect.assert_not_called()


@pytest.mark.parametrize("asset", ["DOT-USD", "DOGE-USD", "UNLISTED-USD"])
def test_candle_allowlist_uses_live_products_only(stores, asset):
    _, _, _, cursor = stores
    row = cursor.fetchone.return_value
    cursor.fetchone.return_value = (row[0], asset, *row[2:])
    candle = asyncio.run(source.outputs())["candle"]
    if asset == "UNLISTED-USD":
        assert candle is None
    else:
        assert candle["asset"] == asset
