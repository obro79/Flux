"""Check real ASGI health and readiness against disposable loopback Redis and PostgreSQL."""

import argparse
import asyncio
import json
import os
import socket
from unittest.mock import patch

from scripts.websocket_smoke import HOST, local_database, local_redis, validate_redis_url
from services.api.main import app, lifespan
from services.database.database import Database


class UnexpectedResponse(RuntimeError):
    """Safe diagnostic containing only the stage and HTTP status codes."""


async def get(path):
    messages = []

    async def send(message):
        messages.append(message)

    async def receive():
        await asyncio.Future()  # No client disconnect during this request.

    scope = {"type": "http", "method": "GET", "path": path, "query_string": b"", "headers": []}
    async with asyncio.timeout(3):
        await app(scope, receive, send)
    return messages[0]["status"], json.loads(b"".join(m["body"] for m in messages[1:]))


async def exercise(failed_redis, failed_db):
    probe = app.state.readiness
    observations = []
    for phase, unavailable in (
        ("baseline", None),
        ("redis_down", "redis"),
        ("redis_recovered", None),
        ("postgres_down", "postgres"),
        ("postgres_recovered", None),
    ):
        if observations:
            await asyncio.sleep(probe.ttl)
        # Redirect only the readiness probe. Keep the original app and its clients alive.
        with patch.multiple(
            probe,
            redis=failed_redis if unavailable == "redis" else app.state.redis,
            db=failed_db if unavailable == "postgres" else app.state.db,
        ):
            health = await get("/health")
            status, body = await get("/ready")
        checks = {name: name != unavailable for name in ("redis", "postgres")}
        expected = {"status": "degraded" if unavailable else "ok", "checks": checks}
        if health != (200, {"status": "ok"}) or status != (503 if unavailable else 200) or body != expected:
            raise UnexpectedResponse(f"Unexpected response during {phase} (health {health[0]}, ready {status})")
        observations.append({"phase": phase, "health": health[0], "ready": status, "checks": checks})
    return {
        "scope": "One ASGI lifespan. Readiness clients redirected to a non-listening loopback port, then restored.",
        "observations": observations,
    }


async def run(database_url, redis_url):
    env = {"DATABASE_URL": local_database(database_url), "REDIS_URL": validate_redis_url(redis_url)}
    with socket.socket() as reserved, patch.dict(os.environ, env):
        reserved.bind((HOST, 0))  # Hold the port without listening so connections are refused.
        port = reserved.getsockname()[1]
        with patch.dict(os.environ, DATABASE_URL=local_database(f"postgresql://{HOST}:{port}/postgres")):
            failed_db = Database(read_only=True)
        try:
            async with lifespan(app), local_redis(f"redis://{HOST}:{port}") as failed_redis:
                return await exercise(failed_redis, failed_db)
        finally:
            failed_db.disconnect()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--redis-url", default="redis://127.0.0.1:6379")
    parser.add_argument("--database-url", default="postgresql://postgres:postgres@127.0.0.1:5432/postgres")
    args = parser.parse_args()
    try:
        print(json.dumps(asyncio.run(run(args.database_url, args.redis_url)), indent=2))
    except UnexpectedResponse as exc:
        raise SystemExit(str(exc)) from None
    except Exception as exc:
        # DSN parser and driver errors can include passwords.
        raise SystemExit(f"Readiness smoke failed ({type(exc).__name__}). Check loopback URLs and schema.") from None
