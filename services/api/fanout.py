"""One Redis snapshot per active market per API process, shared by both WS routes."""

import asyncio
import json
import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass

from fastapi import WebSocket, WebSocketDisconnect
from prometheus_client import Counter, Gauge
from redis.asyncio import Redis
from starlette.websockets import WebSocketState

from services.config import supported_exchanges, supported_products
from services.market_data.indicator_catalog import INDICATORS

logger = logging.getLogger(__name__)

POLLERS = Gauge("flux_ws_pollers", "Active market polling tasks")
SUBSCRIBERS = Gauge("flux_ws_subscribers", "Active market subscriptions")
POLLS = Counter("flux_ws_polls_total", "Market snapshot read attempts")
ERRORS = Counter("flux_ws_poll_errors_total", "Market snapshot failures")
REPLACED = Counter("flux_ws_replaced_frames_total", "Queued snapshots superseded before delivery")

RAW = ("price", "last_size")
FIELDS = RAW + INDICATORS
type Inbox = asyncio.Queue[str | int]  # JSON frame or terminal WebSocket close code


@dataclass
class _Market:
    subscribers: dict[Inbox, bool]  # True for indicators-only
    task: asyncio.Task[None]


def _offer(inbox: Inbox, frame: str | int) -> None:
    if inbox.full():
        inbox.get_nowait()
        REPLACED.inc()
    inbox.put_nowait(frame)


class MarketFanout:
    """Owned by one app lifespan. Registry mutations never yield to another task."""

    def __init__(self, redis: Redis, interval: float = 0.05):
        self.redis = redis
        self.interval = interval
        self._markets: dict[tuple[str, str], _Market] = {}
        self._closed = False

    @asynccontextmanager
    async def subscribe(self, exchange: str, product: str, *, indicators_only: bool) -> AsyncIterator[Inbox]:
        if self._closed:
            raise RuntimeError("Market fanout closed")
        key = exchange, product
        market = self._markets.get(key)
        if market is None:
            subscribers: dict[Inbox, bool] = {}
            task = asyncio.create_task(self._poll(exchange, product, subscribers))
            market = self._markets[key] = _Market(subscribers, task)
        inbox = asyncio.Queue(maxsize=1)
        market.subscribers[inbox] = indicators_only
        SUBSCRIBERS.inc()
        try:
            yield inbox
        finally:
            SUBSCRIBERS.dec()
            del market.subscribers[inbox]
            if not market.subscribers and self._markets.get(key) is market:
                del self._markets[key]
                market.task.cancel()
                await asyncio.gather(market.task, return_exceptions=True)

    async def _poll(self, exchange: str, product: str, subscribers: dict[Inbox, bool]) -> None:
        key = f"{exchange}:{product}"
        keys = [f"crypto:{key}:{name}" for name in RAW] + [f"indicator:{key}:{name}" for name in INDICATORS]
        POLLERS.inc()
        try:
            while True:
                POLLS.inc()
                async with asyncio.timeout(5):
                    values = await self.redis.mget(keys)
                snapshot = {name: float(value) for name, value in zip(FIELDS, values, strict=True) if value is not None}
                full = json.dumps(snapshot, allow_nan=False)
                indicators = json.dumps({name: snapshot[name] for name in INDICATORS if name in snapshot})
                for inbox, indicators_only in subscribers.items():
                    _offer(inbox, indicators if indicators_only else full)
                await asyncio.sleep(self.interval)
        except Exception:
            ERRORS.inc()
            logger.exception("Market snapshot failed for %s", key)
            self._markets.pop((exchange, product), None)
            for inbox in subscribers:
                _offer(inbox, 1011)
        finally:
            POLLERS.dec()

    async def aclose(self) -> None:
        self._closed = True
        markets = list(self._markets.values())
        self._markets.clear()
        for market in markets:
            market.task.cancel()
            for inbox in market.subscribers:
                _offer(inbox, 1001)
        await asyncio.gather(*(market.task for market in markets), return_exceptions=True)


async def _wait_for_disconnect(socket: WebSocket) -> None:
    while (await socket.receive())["type"] != "websocket.disconnect":
        pass


async def _send(socket: WebSocket, inbox: Inbox) -> None:
    while True:
        frame = await inbox.get()
        # receive() can observe a disconnect in the same loop turn as this
        # snapshot, before asyncio.wait wakes the parent to cancel the sender.
        if socket.client_state is WebSocketState.DISCONNECTED:
            return
        if isinstance(frame, int):
            await socket.close(code=frame)
            return
        await socket.send_text(frame)


async def stream_market(socket: WebSocket, product: str, *, indicators_only: bool) -> None:
    exchange = socket.query_params.get("exchange", "coinbase")
    await socket.accept()
    if exchange not in supported_exchanges() or product not in supported_products():
        await socket.close(code=1008, reason="Unsupported exchange or product")
        return

    hub: MarketFanout = socket.app.state.fanout
    async with hub.subscribe(exchange, product, indicators_only=indicators_only) as inbox:
        # A disconnected client must release its subscription even if Redis or send is blocked.
        tasks = [asyncio.create_task(_wait_for_disconnect(socket)), asyncio.create_task(_send(socket, inbox))]
        try:
            done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
            for task in done:
                task.result()
        except (WebSocketDisconnect, OSError):
            pass
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
