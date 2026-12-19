import asyncio
import time
from collections.abc import Awaitable, Callable

from fastapi import APIRouter, Request, Response

router = APIRouter()


class Readiness:
    """Share one bounded dependency check across concurrent requests in this worker."""

    def __init__(self, redis, db, *, timeout: float = 1.0, ttl: float = 1.0):
        self.redis = redis
        self.db = db
        self.timeout = timeout
        self.ttl = ttl
        self._lock = asyncio.Lock()
        self._expires = 0.0
        self._checks: dict[str, bool] = {}

    async def _probe(self, ping: Callable[[], Awaitable[bool]]) -> bool:
        try:
            async with asyncio.timeout(self.timeout):
                return bool(await ping())
        except Exception:
            # Drivers may include credentials and topology in exception text.
            return False

    async def check(self) -> dict[str, bool]:
        async with self._lock:
            if time.monotonic() >= self._expires:
                redis, postgres = await asyncio.gather(
                    self._probe(self.redis.ping),
                    self._probe(lambda: asyncio.to_thread(self.db.ping)),
                )
                self._checks = {"redis": redis, "postgres": postgres}
                self._expires = time.monotonic() + self.ttl
            return self._checks


@router.get("/health")
async def health() -> dict[str, str]:
    return {"status": "ok"}


@router.get("/ready", responses={503: {"description": "Redis or PostgreSQL unavailable"}})
async def ready(request: Request, response: Response) -> dict[str, object]:
    """Check the Redis connection and PostgreSQL candle schema concurrently."""
    checks = await request.app.state.readiness.check()
    healthy = all(checks.values())
    response.status_code = 200 if healthy else 503
    response.headers["Cache-Control"] = "no-store"
    return {"status": "ok" if healthy else "degraded", "checks": checks}
