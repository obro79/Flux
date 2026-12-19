import asyncio
import json
from threading import Event, get_ident
from unittest.mock import AsyncMock, Mock

import psycopg2
from starlette.datastructures import State

from services.api.main import RequestLimiter, app, lifespan
from services.api.routes.health import Readiness


async def get(path):
    messages = []

    async def send(message):
        messages.append(message)

    async def receive():
        await asyncio.Future()

    scope = {
        "type": "http",
        "method": "GET",
        "path": path,
        "query_string": b"",
        "headers": [],
        "client": ("127.0.0.1", 15000),
    }
    await app(scope, receive, send)
    headers = dict(messages[0]["headers"])
    body = b"".join(message["body"] for message in messages[1:])
    return messages[0]["status"], headers, body


def test_lifespan_health_and_http_errors(monkeypatch):
    async def run():
        redis = AsyncMock()
        redis.ping.side_effect = ConnectionError("secret password")
        db = Mock()
        db.ping.return_value = False
        db.get_candles.side_effect = psycopg2.OperationalError("secret host")
        database = Mock(return_value=db)
        monkeypatch.setattr(app, "state", State())
        monkeypatch.setattr("services.api.main.redis.from_url", Mock(return_value=redis))
        monkeypatch.setattr("services.api.main.Database", database)
        async with lifespan(app):
            database.assert_called_once_with(read_only=True)
            app.state.limiter = RequestLimiter(limit=1)
            status, headers, body = await get("/candles/BTC-USD/1m")
            assert status == 503 and headers[b"retry-after"] == b"1"
            assert json.loads(body) == {"detail": "Candle storage unavailable"}
            status, headers, _ = await get("/markets")
            assert status == 429 and 0 < int(headers[b"retry-after"]) <= 60
            status, _, body = await get("/health")
            assert status == 200 and json.loads(body) == {"status": "ok"}
            redis.ping.assert_not_awaited()
            db.ping.assert_not_called()
            status, headers, body = await get("/ready")
            assert status == 503 and headers[b"cache-control"] == b"no-store"
            assert json.loads(body) == {"status": "degraded", "checks": {"redis": False, "postgres": False}}
            redis.ping.side_effect = None
            redis.ping.return_value = db.ping.return_value = True
            app.state.readiness = Readiness(redis, db)
            status, _, body = await get("/ready")
            assert status == 200
            assert json.loads(body) == {"status": "ok", "checks": {"redis": True, "postgres": True}}
        db.disconnect.assert_called_once()
        redis.aclose.assert_awaited_once()

    asyncio.run(run())


def test_concurrent_probes_share_one_check_and_run_in_parallel():
    async def run():
        db_started = asyncio.Event()
        redis_started = Event()
        loop = asyncio.get_running_loop()
        owner = get_ident()

        def ping_db():
            assert get_ident() != owner
            loop.call_soon_threadsafe(db_started.set)
            return redis_started.wait(1)

        async def ping_redis():
            await db_started.wait()
            redis_started.set()
            return True

        db = Mock()
        db.ping.side_effect = ping_db
        redis = AsyncMock()
        redis.ping.side_effect = ping_redis
        readiness = Readiness(redis, db)
        snapshots = await asyncio.gather(*(readiness.check() for _ in range(50)))
        assert snapshots == [{"redis": True, "postgres": True}] * 50
        redis.ping.assert_awaited_once()
        db.ping.assert_called_once()

    asyncio.run(run())


def test_timeout_reports_only_failed_dependency_and_recovers():
    async def run():
        release = Event()
        db = Mock()
        db.ping.side_effect = lambda: release.wait(2)
        redis = AsyncMock()
        redis.ping.return_value = True
        readiness = Readiness(redis, db, timeout=0.05, ttl=0)
        try:
            async with asyncio.timeout(0.5):
                assert await readiness.check() == {"redis": True, "postgres": False}
        finally:
            release.set()
        db.ping.side_effect = None
        db.ping.return_value = True
        redis.ping.side_effect = asyncio.Event().wait
        async with asyncio.timeout(0.5):
            assert await readiness.check() == {"redis": False, "postgres": True}

    asyncio.run(run())


def test_limiter_bounds_client_count_and_expires_requests():
    limiter = RequestLimiter(limit=2, capacity=2)
    assert limiter.retry_after("a", 0) == limiter.retry_after("b", 0) == 0
    assert limiter.retry_after("a", 1) == limiter.retry_after("c", 1) == 0
    assert list(limiter._clients) == ["a", "c"]
    assert limiter.retry_after("a", 2.5) == 58
    assert limiter.retry_after("a", 60) == 0
    assert limiter.retry_after("a", 60) == 1
    for i in range(10000):
        limiter.retry_after(str(i), 61)
    assert len(limiter._clients) == 2
    disabled = RequestLimiter(limit=0)
    assert disabled.retry_after("a", 0) == 0
    assert not disabled._clients
