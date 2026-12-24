import asyncio
import json
import logging
from abc import abstractmethod
from collections.abc import Hashable
from contextlib import AsyncExitStack, suppress
from datetime import UTC, datetime, timedelta
from time import perf_counter, time

import aiokafka
import redis.asyncio as aioredis

from services.config import kafka_bootstrap_servers, supported_exchanges
from services.consumer.dead_letter_queue import publish_to_dlq
from services.consumer.metrics import (
    consumer_batch_duration_seconds,
    consumer_commit_duration_seconds,
    consumer_event_age_seconds,
    consumer_future_events_total,
    consumer_lag,
    consumer_pinned_offsets,
    dlq_messages_total,
    messages_consumed_total,
)
from services.consumer.offsets import OffsetTracker
from services.market_data.models import MarketTradeMessage, Trade

logger = logging.getLogger(__name__)
METRIC_EXCHANGES = frozenset(supported_exchanges())
MAX_TRADE_SKEW = timedelta(minutes=5)


def validate_record_times(msg: MarketTradeMessage, timestamp_ms: int | None) -> None:
    """Use Kafka's original timestamp so backlog replay applies the same cutoff."""
    if timestamp_ms is None or timestamp_ms < 0:
        reference = datetime.now(UTC)
    else:
        reference = datetime(1970, 1, 1, tzinfo=UTC) + timedelta(milliseconds=timestamp_ms)

    # Validate the entire envelope before a single trade can move a partition watermark.
    msg.timestamp.astimezone(UTC)
    for event in msg.events:
        for trade in event.trades:
            if trade.time.astimezone(UTC) - reference > MAX_TRADE_SKEW:
                raise ValueError("Trade time exceeds the five-minute clock skew allowance")


class BaseConsumer(aiokafka.ConsumerRebalanceListener):
    def __init__(
        self,
        group_id: str,
        redis_url: str | None = None,
        bootstrap_servers: str | None = None,
    ) -> None:
        self.group_id = group_id
        self.topic = "market_trades"
        self.bootstrap_servers = bootstrap_servers or kafka_bootstrap_servers()
        self.consumer = aiokafka.AIOKafkaConsumer(
            enable_auto_commit=False,
            bootstrap_servers=self.bootstrap_servers,
            group_id=group_id,
            auto_offset_reset="earliest",
        )
        self.dlq_producer = aiokafka.AIOKafkaProducer(bootstrap_servers=self.bootstrap_servers, acks="all")
        self.redis = aioredis.from_url(redis_url) if redis_url else None
        self._lag_task: asyncio.Task | None = None

    @abstractmethod
    async def process_trade(self, trade: Trade) -> None:
        """Handle a single trade update."""

    async def on_start(self) -> None:
        """Hook for subclasses to run setup after Kafka connects."""

    async def on_stop(self) -> None:
        """Hook for subclasses to run cleanup before shutdown."""

    async def lag_loop(self) -> None:
        while True:
            try:
                await self.update_lag_metrics()
            except Exception:
                logger.exception("Failed to sample consumer lag")
            await asyncio.sleep(5)

    # An assignment can return to this worker while a previous sample is awaiting Kafka.
    _lag_generation: object | None = object()

    async def update_lag_metrics(self) -> None:
        generation = self._lag_generation
        if generation is None:
            return
        assignments = self.consumer.assignment()
        if not assignments:
            return

        end_offsets = await self.consumer.end_offsets(assignments)
        if generation is not self._lag_generation:
            return
        for partition in assignments:
            position = await self.consumer.position(partition)
            if generation is not self._lag_generation:
                return
            lag = max(end_offsets.get(partition, position) - position, 0)
            consumer_lag.labels(
                consumer_group=self.group_id,
                topic=partition.topic,
                partition=str(partition.partition),
            ).set(lag)

    @staticmethod
    def decode_message_value(value: bytes | None) -> dict | None:
        if value is None:
            return None
        return json.loads(value)

    @staticmethod
    def exchange_label(exchange: str) -> str:
        """Limit Prometheus series without changing the market's storage key."""
        return exchange if exchange in METRIC_EXCHANGES else "unknown"

    @staticmethod
    def extract_exchange(payload: dict | bytes | None) -> str:
        if isinstance(payload, bytes):
            try:
                payload = BaseConsumer.decode_message_value(payload)
            except Exception:
                return "unknown"
        if not isinstance(payload, dict):
            return "unknown"
        exchange = payload.get("exchange")
        if isinstance(exchange, str) and exchange:
            return exchange
        return "unknown"

    _record: aiokafka.ConsumerRecord | None = None
    _caught_up = False
    _processing = False
    _revoked = False

    def defer_until_durable(self, key: Hashable) -> None:
        """Hold back this partition's commits to the current record until mark_durable(key)."""
        self._offsets.defer(key, self.current_partition, self._record.offset)

    def mark_durable(self, key: Hashable) -> None:
        self._offsets.durable(key)

    def caught_up(self) -> bool:
        """True only after processing through every assigned partition's known highwater."""
        return self._caught_up

    async def _check_highwaters(self) -> bool:
        assignments = self.consumer.assignment()
        for tp in assignments:
            position = self._offsets.processed.get(tp)
            if position is None:
                position = await self.consumer.position(tp)
            highwater = self.consumer.highwater(tp)
            if highwater is None or position < highwater:
                return False
        return bool(assignments)

    async def on_batch_end(self) -> None:
        """Flush ready work before commit, including on idle polls."""

    def on_revoke(self) -> None:
        """Discard transient state before replay under a new assignment."""

    def on_partitions_revoked(self, revoked) -> None:
        self._lag_generation = None
        for tp in revoked:
            consumer_lag.remove(self.group_id, tp.topic, str(tp.partition))
        if self._processing:
            # Never commit a stale batch against a new assignment.
            self._revoked = True
        elif revoked:
            consumer_pinned_offsets.labels(self.group_id).set(0)
            self._offsets = OffsetTracker()
            self._caught_up = False
            self.on_revoke()

    def on_partitions_assigned(self, assigned) -> None:
        self._lag_generation = object()

    def _check_assignment(self) -> None:
        if self._revoked:
            raise RuntimeError("Kafka assignment changed during processing; restart for replay")

    _sample_age = False

    async def _handle_record(self, message: aiokafka.ConsumerRecord) -> None:
        if message.value is None:
            return  # Kafka tombstone
        try:
            payload = self.decode_message_value(message.value)
            msg = MarketTradeMessage.model_validate(payload)
            validate_record_times(msg, getattr(message, "timestamp", None))
        except (ValueError, RecursionError, OverflowError) as exc:
            exchange = self.extract_exchange(message.value)
            await publish_to_dlq(self.dlq_producer, message, exc, exchange=exchange)
            dlq_messages_total.labels(
                consumer_group=self.group_id,
                topic=message.topic,
                error_type=type(exc).__name__,
                exchange=self.exchange_label(exchange),
            ).inc()
            return

        messages_consumed_total.labels(
            consumer_group=self.group_id,
            topic=message.topic,
            exchange=self.exchange_label(msg.exchange),
        ).inc()
        if self._sample_age:
            self._sample_age = False
            age = time() - msg.events[0].trades[0].time.timestamp()
            if age < 0:
                consumer_future_events_total.labels(self.group_id).inc()
            consumer_event_age_seconds.labels(self.group_id).observe(max(0.0, age))

        for event in msg.events:
            for trade in event.trades:
                await self.process_trade(trade)

    async def _process_batch(self, batch: dict) -> None:
        started = perf_counter()
        self._processing = True
        for tp, records in batch.items():
            self.current_partition = tp
            self._sample_age = True
            for record in records:
                self._record = record
                await self._handle_record(record)
                self._check_assignment()
                self._offsets.processed[tp] = record.offset + 1
                self._record = None

        self._caught_up = await self._check_highwaters()
        self._check_assignment()
        await self.on_batch_end()
        self._check_assignment()
        offsets = self._offsets.committable()
        if offsets:
            with consumer_commit_duration_seconds.labels(self.group_id).time():
                await self.consumer.commit(offsets)
            self._check_assignment()
            self._offsets.committed.update(offsets)
        self._processing = False
        if batch:
            consumer_batch_duration_seconds.labels(self.group_id).observe(perf_counter() - started)
        # Reuse acknowledged positions. No second scan of open candle keys.
        pinned = sum(position - self._offsets.committed[tp] for tp, position in self._offsets.processed.items())
        consumer_pinned_offsets.labels(self.group_id).set(pinned)

    async def _stop_lag_task(self) -> None:
        if self._lag_task:
            self._lag_task.cancel()
            with suppress(asyncio.CancelledError):
                await self._lag_task

    async def run(self) -> None:
        self._offsets = OffsetTracker()
        self.consumer.subscribe(topics=[self.topic], listener=self)
        async with AsyncExitStack() as cleanup:
            cleanup.push_async_callback(self.dlq_producer.stop)
            cleanup.push_async_callback(self.consumer.stop)
            if self.redis:
                cleanup.push_async_callback(self.redis.aclose)
            await self.consumer.start()
            await self.dlq_producer.start()
            cleanup.push_async_callback(self.on_stop)
            await self.on_start()
            self._lag_task = asyncio.create_task(self.lag_loop())
            cleanup.push_async_callback(self._stop_lag_task)
            while True:
                try:
                    batch = await self.consumer.getmany(timeout_ms=1000, max_records=500)
                except aiokafka.ConsumerStoppedError:
                    break
                await self._process_batch(batch)
