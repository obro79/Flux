import math
import os
import time
from collections import OrderedDict, deque
from contextlib import asynccontextmanager

import redis.asyncio as redis
from fastapi import FastAPI
from prometheus_fastapi_instrumentator import Instrumentator
from starlette.concurrency import run_in_threadpool
from starlette.requests import Request
from starlette.responses import Response

from services.api.fanout import MarketFanout
from services.api.routes.candles import router as candles_router
from services.api.routes.crypto import router as crypto_router
from services.api.routes.health import Readiness
from services.api.routes.health import router as health_router
from services.api.routes.indicators import router as indicators_router
from services.api.routes.markets import router as markets_router
from services.config import redis_url
from services.database.database import Database

RATE_LIMIT_PER_MINUTE = int(os.getenv("RATE_LIMIT_PER_MINUTE", "120"))
RATE_LIMIT_PATH_PREFIXES = ("/candles", "/crypto", "/indicators", "/markets", "/docs", "/openapi.json")


class RequestLimiter:
    """Sliding one-minute window with one bounded LRU of clients per worker."""

    def __init__(self, limit: int, capacity: int = 4096):
        self.limit = limit
        self.capacity = capacity
        self._clients: OrderedDict[str, deque[float]] = OrderedDict()

    def retry_after(self, client: str, now: float) -> int:
        if self.limit <= 0:
            return 0
        times = self._clients.get(client)
        if times is None:
            if len(self._clients) >= self.capacity:
                self._clients.popitem(last=False)
            times = self._clients[client] = deque()
        else:
            self._clients.move_to_end(client)
            while times and times[0] <= now - 60:
                times.popleft()
        if len(times) >= self.limit:
            return max(1, math.ceil(times[0] + 60 - now))
        times.append(now)
        return 0


@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.limiter = RequestLimiter(RATE_LIMIT_PER_MINUTE)
    app.state.redis = redis.from_url(redis_url())
    app.state.fanout = MarketFanout(app.state.redis)
    try:
        app.state.db = await run_in_threadpool(Database, read_only=True)
        app.state.readiness = Readiness(app.state.redis, app.state.db)
        try:
            yield
        finally:
            await run_in_threadpool(app.state.db.disconnect)
    finally:
        await app.state.fanout.aclose()
        await app.state.redis.aclose()


app: FastAPI = FastAPI(lifespan=lifespan)


@app.middleware("http")
async def rate_limit_public_api(request: Request, call_next):
    if request.url.path.startswith(RATE_LIMIT_PATH_PREFIXES):
        client = request.client.host if request.client else "unknown"
        delay = request.app.state.limiter.retry_after(client, time.monotonic())
        if delay:
            return Response("rate limit exceeded", status_code=429, headers={"Retry-After": str(delay)})
    return await call_next(request)


Instrumentator().instrument(app).expose(app)

app.include_router(health_router)
app.include_router(markets_router)
app.include_router(candles_router, prefix="/candles")
app.include_router(crypto_router, prefix="/crypto")
app.include_router(indicators_router, prefix="/indicators")
