import asyncio
import json
from datetime import UTC, datetime
from threading import get_ident
from unittest.mock import Mock

import pytest
from fastapi import FastAPI

from services.api.routes.candles import router


def request(query="", resolution="1m", product="BTC-USD"):
    app = FastAPI()
    app.include_router(router, prefix="/candles")
    main_thread = get_ident()

    def read(*args, **kwargs):
        assert get_ident() != main_thread
        return [
            {
                "exchange": "coinbase",
                "product_id": "BTC-USD",
                "timestamp": datetime(2026, 4, 13, 22, 30, tzinfo=UTC),
                "open": 100,
                "high": 101,
                "low": 99,
                "close": 100.5,
                "volume": 0.5,
                "trades": 7,
                "vwap": 100.25,
                "complete": False,
                "late_trades": 3,
                "reasons": ["gap", "late"],
            }
        ]

    db = app.state.db = Mock()
    db.get_candles.side_effect = read
    messages = []

    async def send(message):
        messages.append(message)

    async def receive():
        return {"type": "http.request", "body": b""}

    scope = {
        "type": "http",
        "method": "GET",
        "path": f"/candles/{product}/{resolution}",
        "query_string": query.encode(),
        "headers": [],
    }
    asyncio.run(app(scope, receive, send))
    return messages[0]["status"], json.loads(messages[1]["body"]), db.get_candles


def test_get_candles_returns_1m_rows():
    status, rows, read = request()
    assert status == 200
    assert rows[0]["trades"] == 7 and rows[0]["vwap"] == 100.25
    assert rows[0]["complete"] is False
    assert rows[0]["reasons"] == ["gap", "late"] and rows[0]["late_trades"] == 3
    read.assert_called_once_with("BTC-USD", 100, exchange="coinbase", resolution="1m", before=None)


@pytest.mark.parametrize("resolution", ["5m", "15m", "1h"])
def test_cursor_normalized_to_utc(resolution):
    status, _, read = request("exchange=kraken&limit=1&before=2026-04-13T15:00:00-07:00", resolution)
    assert status == 200
    read.assert_called_once_with(
        "BTC-USD", 1, exchange="kraken", resolution=resolution, before=datetime(2026, 4, 13, 22, tzinfo=UTC)
    )
    assert read.call_args.kwargs["before"].tzinfo is UTC


@pytest.mark.parametrize(
    "query",
    [
        "limit=-1",
        "limit=0",
        "limit=1001",
        "before=bad",
        "before=0001-01-01T00:00:00%2B08:00",
        "before=2026-04-13T15:00:00",
    ],
)
def test_invalid_request(query):
    status, _, read = request(query)
    assert status == 422
    read.assert_not_called()


def test_get_candles_rejects_unsupported_resolution():
    status, _, read = request(resolution="2m")
    assert status == 400
    read.assert_not_called()


@pytest.mark.parametrize("market", [{"product": "BTC\0"}, {"query": "exchange=a%00"}])
def test_nul_byte_in_a_market_name_is_a_client_error(market):
    # psycopg2 raises a plain ValueError for NUL, which used to escape as a 500.
    status, _, read = request(**market)
    assert status == 422
    read.assert_not_called()
