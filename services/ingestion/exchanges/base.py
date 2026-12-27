from __future__ import annotations

import asyncio
import json
import logging
from abc import ABC, abstractmethod
from collections import defaultdict
from collections.abc import AsyncGenerator, Collection, Iterable, Iterator
from contextlib import aclosing
from datetime import UTC, datetime, timedelta
from time import monotonic
from typing import Any

import websockets
from aiokafka import AIOKafkaProducer
from aiokafka.admin import AIOKafkaAdminClient
from aiokafka.errors import KafkaError
from websockets.exceptions import ConnectionClosed, WebSocketException
from websockets.protocol import State

from services.config import kafka_bootstrap_servers
from services.ingestion import metrics
from services.ingestion.sends import TOPIC, Sends
from services.market_data.models import (
    MAX_TRADE_SKEW,
    ConnectionLost,
    FeedState,
    MarketTradeMessage,
    Trade,
    Watermark,
    market_key,
)
from services.topics import create_missing_topics

logger = logging.getLogger(__name__)
PRODUCER_STOP_SECONDS = 5
# Room for all unconfirmed messages in one batch. With less, aiokafka gives up on
# a message after 40 s without Kafka, long before Sends.limit is reached.
PRODUCER_BATCH_BYTES = 512 * 1024
WATERMARK_SECONDS = 1
SUBSCRIBE_SECONDS = 30
CLOCK_JUMP_SECONDS = 1


def live_trades(message: MarketTradeMessage) -> Iterator[Trade]:
    """Exclude subscription snapshots to avoid replaying recent volume."""
    for event in message.events:
        if event.type == "update":
            yield from event.trades


class BaseExchange(ABC):
    name: str
    websocket_url: str
    receive_timeout: float | None = 30
    # The exchange's own names of our markets. It must confirm each before the feed counts as complete.
    symbols: Collection[str] = ()

    def __init__(self, bootstrap_servers: str | None = None) -> None:
        self.bootstrap_servers = bootstrap_servers or kafka_bootstrap_servers()
        # Emit zeroes while Kafka is starting and before the first feed update.
        self.connected = metrics.connected.labels(self.name)
        self.last_frame = metrics.last_frame.labels(self.name)
        self.watermark = metrics.watermark.labels(self.name)
        self.sends = Sends(self.name)
        # The last watermark in Kafka. None until this process has written one.
        self.through: datetime | None = None
        self.unsubscribed: set[str] = set()
        self.given_up: set[str] = set()  # Not confirmed in time. The feed counts as complete without them.
        self.joined_late = False  # One of them was confirmed after all.
        self.retry_delay = 1
        self._clocks = datetime.now(UTC), monotonic()
        self.partitions: int | None = None
        self.newest_trade: datetime | None = None  # By the exchange's clock.
        # The next lost connection must also cover the last minute before it, whose late trades are still to come.
        self.reach_back = False
        self._socket: websockets.ClientConnection | None = None
        self._waiting_for_frame = asyncio.Event()

    @abstractmethod
    def subscriptions(self) -> list[dict[str, Any]]:
        """Return requests to send on every connection."""

    @abstractmethod
    def normalize(self, payload: dict[str, Any]) -> MarketTradeMessage | None:
        """Parse a feed frame, ignoring control traffic."""

    def subscribed(self, payload: dict[str, Any]) -> Iterable[str]:
        """The symbols whose subscription this frame confirms."""
        return ()

    def complete(self) -> bool:
        """Does every trade of every market reach us now?"""
        return self._socket is not None and not self.unsubscribed

    def normalize_array(self, payload: list[Any]) -> MarketTradeMessage | None:
        raise ValueError("Expected a feed object")

    async def ensure_topics(self, topics: list[str]) -> None:
        admin = AIOKafkaAdminClient(bootstrap_servers=self.bootstrap_servers)
        try:
            await admin.start()
            await create_missing_topics(admin, topics)
        finally:
            await admin.close()

    async def publish(self, producer: AIOKafkaProducer, message: MarketTradeMessage) -> None:
        """Send without waiting for the confirmation. A later call raises if it failed."""
        grouped: dict[str, list[Trade]] = defaultdict(list)
        for trade in live_trades(message):
            grouped[trade.product_id].append(trade)
            if self.newest_trade is None or trade.time > self.newest_trade:
                self.newest_trade = trade.time
        for product, trades in grouped.items():
            batch = MarketTradeMessage.from_trades(exchange=self.name, trades=trades, timestamp=message.timestamp)
            await self.sends.send(
                producer,
                batch.model_dump_json().encode(),
                key=market_key(self.name, product),
                counter=metrics.messages_published_total.labels(self.name, TOPIC),
            )

    def parse(self, frame: bytes | str) -> MarketTradeMessage | None:
        try:
            payload = json.loads(frame)
            if isinstance(payload, list):
                return self.normalize_array(payload)
            if not isinstance(payload, dict):
                raise ValueError("Expected a feed object")
            if payload.get("type") == "error" or payload.get("success") is False:
                raise ConnectionError(f"Subscription rejected by {self.name}")
            if self.unsubscribed or self.given_up:
                confirmed = set(self.subscribed(payload))
                self.unsubscribed -= confirmed
                self.joined_late |= not self.given_up.isdisjoint(confirmed)
                self.given_up -= confirmed
            return self.normalize(payload)
        except (ValueError, KeyError, TypeError, OverflowError):
            metrics.invalid_frames.labels(self.name).inc()
            return None

    async def messages(self, *, close_timeout: float = 10) -> AsyncGenerator[tuple[datetime, MarketTradeMessage]]:
        """Read one connection. Callers decide how to retry and where to write."""
        async with websockets.connect(self.websocket_url, close_timeout=close_timeout) as socket:
            self.unsubscribed, self.given_up, self.joined_late = set(self.symbols), set(), False
            for request in self.subscriptions():
                await socket.send(json.dumps(request))
            # A socket can close while the adapter is blocked waiting for Kafka.
            self.connected.set_function(lambda: int(socket.state is State.OPEN))
            self._socket = socket
            try:
                while True:
                    self._waiting_for_frame.set()
                    frame = await asyncio.wait_for(socket.recv(), timeout=self.receive_timeout)
                    self._waiting_for_frame.clear()
                    received = datetime.now(UTC)
                    self.last_frame.set(received.timestamp())
                    message = self.parse(frame)
                    if message is not None:
                        yield received, message
            finally:
                self._socket = None
                self.connected.set_function(lambda: 0)

    def _now(self) -> datetime:
        """The time for a word about the feed. Notices if the clock was set since the last one."""
        (time_before, steady_before), (time, steady) = self._clocks, (datetime.now(UTC), monotonic())
        self._clocks = time, steady
        if abs((time - time_before).total_seconds() - (steady - steady_before)) > CLOCK_JUMP_SECONDS:
            logger.warning("%s: the clock was set from %s to %s", self.name, time_before, time)
            self.reach_back = True  # A clock that jumps ahead settles minutes too early.
        return time

    async def _received_through(self) -> datetime | None:
        """A time up to which every trade the exchange sent is published. None if the feed is not complete.

        The clock alone cannot say this: when we are behind, trades wait unread in the socket, and
        a dead connection looks like a quiet market. So ask the exchange with a ping. Its answer
        comes after everything it sent before.
        """
        if not self.complete():
            return None
        asked = self._now()
        answer = await self._socket.ping()
        await answer
        # Trades from before the answer can still wait in the socket's queue. The reader
        # waits for a new frame only when it has taken them all. Let it start first.
        await asyncio.sleep(0)
        while not self._waiting_for_frame.is_set():
            await self._waiting_for_frame.wait()
        return asked if self.complete() else None

    async def _send_state(self, producer: AIOKafkaProducer, state: FeedState) -> None:
        # Kafka may refuse a trade for good and still take what follows. So write the
        # state only when everything before it is confirmed.
        await self.sends.confirmed()
        for partition in sorted(await producer.partitions_for(TOPIC)):
            await self.sends.send(
                producer, state.model_dump_json().encode(), key=self.name.encode(), partition=partition
            )
        await self.sends.confirmed()

    async def _send_lost(self, producer: AIOKafkaProducer, end: datetime) -> None:
        start = self.through
        if start is not None:
            end = max(end, start)  # The clock can be set back.
        if self.reach_back:
            if start is not None:
                start -= timedelta(minutes=1)
            if self.newest_trade is not None:
                # Our clock can be behind the exchange's. A minute that is split over two partitions is then later
                # than `end`, but never later than the newest trade. One absurd time must not mark years.
                end = max(end, min(self.newest_trade, end + MAX_TRADE_SKEW))
        await self._send_state(producer, ConnectionLost(exchange=self.name, start=start, end=end))
        self.reach_back = False

    async def _publish_state(self, producer: AIOKafkaProducer) -> None:
        """Tell the readers of the topic, about every second, how far this feed is complete.

        A send that failed is raised here too, so a quiet market does not hide it.
        """
        lost = True  # What came before this connection.
        give_up = asyncio.get_running_loop().time() + SUBSCRIBE_SECONDS
        while True:
            await asyncio.sleep(WATERMARK_SECONDS)
            if self.unsubscribed and self._socket and asyncio.get_running_loop().time() > give_up:
                # One market must not hold back the others. Without a subscription it has no candles either.
                logger.error("%s never confirmed %s", self.name, ", ".join(sorted(self.unsubscribed)))
                self.given_up, self.unsubscribed = self.unsubscribed, set()
            try:
                through = await self._received_through()
            except ConnectionClosed:
                return  # The reader sees it too, once it has published what it still holds.
            if through is None:
                lost = True
                await self._send_lost(producer, self._now())
                continue
            partitions = len(await producer.partitions_for(TOPIC))
            if self.partitions not in (None, partitions):
                logger.warning("%s: %s has %d partitions now, not %d", self.name, TOPIC, partitions, self.partitions)
                self.reach_back = True  # Markets move to other partitions, and a minute can have trades in two.
            self.partitions = partitions
            if self.joined_late:
                # Its trades begin in the middle of a minute. That can be after `through`, so ask again first.
                self.joined_late, lost = False, True
                continue
            if lost or self.reach_back:
                await self._send_lost(producer, through)
                lost = False
            if self.through is None or through > self.through:
                await self._send_state(producer, Watermark(exchange=self.name, through=through))
                self.through = through
                self.watermark.set(through.timestamp())
                self.retry_delay = 1  # Only now do both the exchange and Kafka work.

    async def _publish_feed(self, producer: AIOKafkaProducer) -> None:
        async with aclosing(self.messages()) as messages:
            async for _, message in messages:
                await self.publish(producer, message)
        raise ConnectionError("The feed ended")

    async def _publish_connection(self, producer: AIOKafkaProducer) -> None:
        """Publish one connection until it ends. Always raises the reason."""
        self.sends = Sends(self.name)
        tasks = {asyncio.create_task(work) for work in (self._publish_feed(producer), self._publish_state(producer))}
        try:
            try:
                running = tasks
                while True:
                    done, running = await asyncio.wait(running, return_when=asyncio.FIRST_COMPLETED)
                    for task in done:
                        task.result()
            finally:
                for task in tasks:
                    task.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)
        except (OSError, WebSocketException):
            # Only the exchange is gone. Kafka still gets what we have, however long that takes.
            await self._send_lost(producer, self._now())
            raise
        except KafkaError as error:
            logger.error("%s: a send to Kafka failed for good, trades are missing: %r", self.name, error)
            # An old producer that is still trying must not write between the trades of the next one.
            await self.sends.ended()
            raise

    async def _stop(self, producer: AIOKafkaProducer) -> None:
        # stop() waits for everything on its way, for ever if the broker is down. Closing the
        # socket can take 10 s more, and Docker kills the process after 20 s.
        await asyncio.wait([asyncio.create_task(producer.stop())], timeout=PRODUCER_STOP_SECONDS)
        if self.sends:
            logger.error("%s stopped with %d messages not confirmed by Kafka", self.name, len(self.sends))

    async def run(self) -> None:
        while True:
            try:
                await self.ensure_topics([TOPIC, f"{TOPIC}.dlq"])
                producer = AIOKafkaProducer(
                    bootstrap_servers=self.bootstrap_servers,
                    enable_idempotence=True,
                    max_batch_size=PRODUCER_BATCH_BYTES,
                )
                try:
                    await producer.start()
                    await self._publish_connection(producer)
                finally:
                    await self._stop(producer)
            except (OSError, KafkaError, WebSocketException) as error:
                logger.warning("%s disconnected (%s), retry in %ds", self.name, error, self.retry_delay)
            metrics.reconnects.labels(self.name).inc()
            await asyncio.sleep(self.retry_delay)
            self.retry_delay = min(self.retry_delay * 2, 60)
