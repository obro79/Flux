from __future__ import annotations

import asyncio
import json
import logging
from abc import ABC, abstractmethod
from collections import defaultdict
from collections.abc import AsyncGenerator, Iterator
from contextlib import aclosing
from datetime import UTC, datetime
from typing import Any

import websockets
from aiokafka import AIOKafkaProducer
from aiokafka.admin import AIOKafkaAdminClient, NewTopic
from aiokafka.errors import KafkaError, TopicAlreadyExistsError, for_code
from websockets.exceptions import WebSocketException
from websockets.protocol import State

from services.config import kafka_bootstrap_servers
from services.ingestion import metrics
from services.market_data.models import MarketTradeMessage, Trade, market_key

logger = logging.getLogger(__name__)
PRODUCER_STOP_SECONDS = 5


def live_trades(message: MarketTradeMessage) -> Iterator[Trade]:
    """Exclude subscription snapshots to avoid replaying recent volume."""
    for event in message.events:
        if event.type == "update":
            yield from event.trades


class BaseExchange(ABC):
    name: str
    websocket_url: str
    receive_timeout: float | None = 30

    def __init__(self, bootstrap_servers: str | None = None) -> None:
        self.bootstrap_servers = bootstrap_servers or kafka_bootstrap_servers()
        # Emit zeroes while Kafka is starting and before the first feed update.
        self.connected = metrics.connected.labels(self.name)
        self.last_frame = metrics.last_frame.labels(self.name)
        self.last_ack = metrics.last_ack.labels(self.name)
        self.pending_since = metrics.pending_since.labels(self.name)
        self.publish_wait = metrics.publish_wait.labels(self.name)

    @abstractmethod
    def subscriptions(self) -> list[dict[str, Any]]:
        """Return requests to send on every connection."""

    @abstractmethod
    def normalize(self, payload: dict[str, Any]) -> MarketTradeMessage | None:
        """Parse a feed frame, ignoring control traffic."""

    def normalize_array(self, payload: list[Any]) -> MarketTradeMessage | None:
        raise ValueError("Expected a feed object")

    async def ensure_topics(self, topics: list[str]) -> None:
        admin = AIOKafkaAdminClient(bootstrap_servers=self.bootstrap_servers)
        try:
            await admin.start()
            existing = await admin.list_topics()
            new_topics = [NewTopic(name=t, num_partitions=1, replication_factor=1) for t in topics if t not in existing]
            if new_topics:
                response = await admin.create_topics(new_topics)
                for topic, code, *detail in response.topic_errors:
                    # Other adapters can create the topic after list_topics().
                    if code and code != TopicAlreadyExistsError.errno:
                        error = for_code(code)
                        reason = detail[0] if detail and detail[0] else error.message
                        raise error(f"Cannot create {topic}: {reason}")
        finally:
            await admin.close()

    async def publish(self, producer: AIOKafkaProducer, message: MarketTradeMessage) -> None:
        grouped: dict[str, list[Trade]] = defaultdict(list)
        for trade in live_trades(message):
            grouped[trade.product_id].append(trade)
        for product, trades in grouped.items():
            batch = MarketTradeMessage.from_trades(exchange=self.name, trades=trades, timestamp=message.timestamp)
            payload = batch.model_dump_json().encode()
            self.pending_since.set_to_current_time()
            try:
                with self.publish_wait.time():
                    await producer.send_and_wait("market_trades", payload, key=market_key(self.name, product))
            finally:
                self.pending_since.set(0)
            self.last_ack.set_to_current_time()
            metrics.messages_published_total.labels(self.name, "market_trades").inc()

    def parse(self, frame: bytes | str) -> MarketTradeMessage | None:
        try:
            payload = json.loads(frame)
            if isinstance(payload, list):
                return self.normalize_array(payload)
            if not isinstance(payload, dict):
                raise ValueError("Expected a feed object")
            if payload.get("type") == "error" or payload.get("success") is False:
                raise ConnectionError(f"Subscription rejected by {self.name}")
            return self.normalize(payload)
        except (ValueError, KeyError, TypeError, OverflowError):
            metrics.invalid_frames.labels(self.name).inc()
            return None

    async def messages(self, *, close_timeout: float = 10) -> AsyncGenerator[tuple[datetime, MarketTradeMessage]]:
        """Read one connection. Callers decide how to retry and where to write."""
        async with websockets.connect(self.websocket_url, close_timeout=close_timeout) as socket:
            for request in self.subscriptions():
                await socket.send(json.dumps(request))
            # A socket can close while the adapter is blocked waiting for Kafka.
            self.connected.set_function(lambda: int(socket.state is State.OPEN))
            try:
                while True:
                    frame = await asyncio.wait_for(socket.recv(), timeout=self.receive_timeout)
                    received = datetime.now(UTC)
                    self.last_frame.set(received.timestamp())
                    message = self.parse(frame)
                    if message is not None:
                        yield received, message
            finally:
                self.connected.set_function(lambda: 0)

    async def run(self) -> None:
        delay = 1
        while True:
            try:
                await self.ensure_topics(["market_trades", "market_trades.dlq"])
                producer = AIOKafkaProducer(bootstrap_servers=self.bootstrap_servers, enable_idempotence=True)
                try:
                    await producer.start()
                    async with aclosing(self.messages()) as messages:
                        async for _, message in messages:
                            await self.publish(producer, message)
                            delay = 1
                finally:
                    # stop() waits for Kafka to take the batch in hand, for ever if the broker is down.
                    # Closing the socket can take 10 s more, and Docker kills the process after 20 s.
                    await asyncio.wait([asyncio.create_task(producer.stop())], timeout=PRODUCER_STOP_SECONDS)
            except (OSError, KafkaError, WebSocketException) as error:
                logger.warning("%s disconnected (%s), retry in %ds", self.name, error, delay)
            metrics.reconnects.labels(self.name).inc()
            await asyncio.sleep(delay)
            delay = min(delay * 2, 60)
