import asyncio
import json
from unittest.mock import AsyncMock, Mock

import pytest
from starlette.datastructures import State

from scripts import readiness_smoke as smoke
from services.api.routes.health import Readiness


@pytest.mark.parametrize(
    ("database_url", "redis_url"),
    [
        ("postgresql://remote/db", "redis://127.0.0.1"),
        ("postgresql://127.0.0.1/db?hostaddr=10.0.0.1", "redis://127.0.0.1"),
        ("postgresql://127.0.0.1/db", "redis://localhost"),
        ("postgresql://127.0.0.1/db", "redis://127.0.0.1?host=remote"),
    ],
)
def test_refuses_remote_and_overrides_before_binding(database_url, redis_url, monkeypatch):
    async def run():
        bind = Mock(side_effect=AssertionError("unexpected socket"))
        with monkeypatch.context() as ctx:
            ctx.setattr(smoke.socket, "socket", bind)
            with pytest.raises(ValueError):
                await smoke.run(database_url, redis_url)
        bind.assert_not_called()

    asyncio.run(run())


def test_five_stages_through_real_asgi_routes(monkeypatch):
    healthy_redis, failed_redis = AsyncMock(), AsyncMock()
    healthy_db, failed_db = Mock(), Mock()
    healthy_redis.ping.return_value = healthy_db.ping.return_value = True
    failed_redis.ping.side_effect = failed_db.ping.side_effect = ConnectionError("secret host")
    probe = Readiness(healthy_redis, healthy_db, ttl=0)
    monkeypatch.setattr(smoke.app, "state", State(dict(redis=healthy_redis, db=healthy_db, readiness=probe)))
    result = asyncio.run(smoke.exercise(failed_redis, failed_db))
    assert [row["ready"] for row in result["observations"]] == [200, 503, 200, 503, 200]
    assert all(row["health"] == 200 for row in result["observations"])
    assert "secret" not in json.dumps(result)
    assert probe.redis is healthy_redis and probe.db is healthy_db
    failed_redis.ping.assert_awaited_once()
    failed_db.ping.assert_called_once()


def test_harness_rejects_false_positive_without_echoing_body(monkeypatch):
    monkeypatch.setattr(smoke.app, "state", State(dict(redis=None, db=None, readiness=Readiness(None, None))))
    monkeypatch.setattr(smoke, "get", AsyncMock(return_value=(503, {"error": "secret password"})))
    with pytest.raises(RuntimeError, match="baseline") as exc:
        asyncio.run(smoke.exercise(None, None))
    assert "secret" not in str(exc.value)
