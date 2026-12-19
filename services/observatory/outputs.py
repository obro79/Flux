"""Small read-only samples of the actual local Redis and PostgreSQL outputs."""

import asyncio
import math
import os
from contextlib import closing
from datetime import datetime
from itertools import batched, product
from urllib.parse import unquote, urlsplit

import psycopg2
import redis.asyncio as redis
from redis.exceptions import RedisError

from services.products import PRODUCTS

_VENUES = ("coinbase", "kraken", "bitstamp", "bitfinex")
_MARKETS = tuple(product(_VENUES, PRODUCTS))
_LOOPBACK = {"localhost": "127.0.0.1", "127.0.0.1": "127.0.0.1", "::1": "::1"}
_TIMEOUT = 0.8

# A backwards scan of the primary key per market avoids sorting the entire history.
_LATEST = """
    SELECT exchange, product_id, timestamp, open, high, low, close, volume, vwap, trades
    FROM unnest(%s::text[], %s::text[]) AS market(venue, asset)
    CROSS JOIN LATERAL (
        SELECT * FROM candles_1m
        WHERE exchange = market.venue AND product_id = market.asset
        ORDER BY timestamp DESC LIMIT 1
    ) AS candle
    ORDER BY timestamp DESC, exchange, product_id LIMIT 1
"""


def _number(raw, *, allow_zero=False):
    try:
        value = float(raw)
    except (ValueError, TypeError, OverflowError):
        return None
    return value if math.isfinite(value) and (value > 0 or allow_zero and value == 0) else None


async def _markets() -> list[dict]:
    url = os.getenv("REDIS_URL", "")
    parsed = urlsplit(url)
    if parsed.scheme != "redis" or parsed.hostname not in _LOOPBACK or parsed.query or parsed.fragment:
        return []
    keys = []
    for venue, asset in _MARKETS:
        market = f"{venue}:{asset}"
        keys.extend(f"crypto:{market}:{field}" for field in ("price", "last_size"))
        keys.extend(f"indicator:{market}:{field}" for field in ("sma_5", "rsi_14", "ema_12"))

    async with redis.Redis(
        host=_LOOPBACK[parsed.hostname],
        port=parsed.port or 6379,
        username=unquote(parsed.username) if parsed.username else None,
        password=unquote(parsed.password) if parsed.password else None,
        db=int(parsed.path.removeprefix("/") or 0),
        socket_timeout=0.5,
        socket_connect_timeout=0.5,
    ) as client:
        values = await client.mget(keys)

    rows = []
    for (venue, asset), (price, size, sma, rsi, ema) in zip(_MARKETS, batched(values, 5), strict=True):
        if (price := _number(price)) is None:
            continue
        rsi = _number(rsi, allow_zero=True)
        rows.append(
            {
                "venue": venue,
                "asset": asset,
                "price": price,
                "size": _number(size),
                "sma5": _number(sma),
                "rsi14": rsi if rsi is not None and rsi <= 100 else None,
                "ema12": _number(ema),
                "time": None,  # The raw writer does not persist a trade timestamp.
            }
        )
    return rows


def _candle() -> dict | None:
    dsn = psycopg2.extensions.parse_dsn(os.getenv("DATABASE_URL", ""))
    host = _LOOPBACK.get(dsn.get("host"))
    if not host or "service" in dsn or "hostaddr" in dsn:
        return None
    dsn.update(hostaddr=host, connect_timeout=2, options="-c default_transaction_read_only=on -c statement_timeout=500")
    with closing(psycopg2.connect(**dsn)) as db, db.cursor() as cursor:
        venues, assets = zip(*_MARKETS, strict=True)
        cursor.execute(_LATEST, (list(venues), list(assets)))
        row = cursor.fetchone()
    if not row:
        return None
    venue, asset, timestamp, op, high, low, close, volume, vwap, trades = row
    if (venue, asset) not in _MARKETS or not isinstance(timestamp, datetime) or timestamp.utcoffset() is None:
        return None
    op, high, low, close = map(_number, (op, high, low, close))
    volume = _number(volume, allow_zero=True)
    if None in (op, high, low, close, volume) or high < max(op, close) or low > min(op, close):
        return None
    return {
        "venue": venue,
        "asset": asset,
        "time": int(timestamp.timestamp() * 1000),
        "open": op,
        "high": high,
        "low": low,
        "close": close,
        "volume": volume,
        "vwap": _number(vwap),
        "trades": trades if isinstance(trades, int) and trades >= 0 else None,
    }


async def _sample(operation, fallback):
    try:
        async with asyncio.timeout(_TIMEOUT):
            return await operation
    except (RedisError, psycopg2.Error, OSError, ValueError, OverflowError, TypeError):
        return fallback


async def outputs() -> dict:
    markets, candle = await asyncio.gather(_sample(_markets(), []), _sample(asyncio.to_thread(_candle), None))
    return {"markets": markets, "candle": candle}
