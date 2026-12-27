import asyncio
import json
import logging
from abc import abstractmethod
from collections import Counter
from collections.abc import Hashable
from contextlib import AsyncExitStack, suppress
from datetime import UTC, datetime, timedelta
from time import monotonic, perf_counter, time

import aiokafka
import redis.asyncio as aioredis
from aiokafka.admin import AIOKafkaAdminClient
from aiokafka.coordinator.protocol import ConsumerProtocol
from aiokafka.errors import KafkaError
from pydantic import ValidationError

from services.config import kafka_bootstrap_servers, supported_exchanges, worker_name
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
    series,
)
from services.consumer.offsets import OffsetTracker
from services.market_data.candles import EPOCH
from services.market_data.models import FeedState, MarketTradeMessage, Trade, parse_record

logger = logging.getLogger(__name__)
METRIC_EXCHANGES = frozenset(supported_exchanges())
MAX_TRADE_SKEW = timedelta(minutes=5)
# Kafka gives up on a silent worker after SESSION and on one that will not let go of its partitions
# after REBALANCE. Stop waiting for a batch before that.
SESSION_SECONDS = 10
REBALANCE_SECONDS = 30
FINISH_BATCH_SECONDS = 20
# Each batch costs one commit and one write to Redis, so a worker that is behind gets ahead faster with large ones.
# It still answers Kafka and lets go of a partition within a fraction of a second.
MAX_RECORDS = 2000


def record_time(timestamp_ms: int | None) -> datetime:
    """When Flux sent the record. Kafka stores it, so a replay sees the same value."""
    if timestamp_ms is None or timestamp_ms < 0:
        return datetime.now(UTC)
    return EPOCH + timedelta(milliseconds=timestamp_ms)


def validate_record_times(msg: MarketTradeMessage, timestamp_ms: int | None) -> None:
    latest = record_time(timestamp_ms) + MAX_TRADE_SKEW
    # Validate the entire envelope before a single trade can move a partition watermark.
    msg.timestamp.astimezone(UTC)
    for event in msg.events:
        for trade in event.trades:
            if trade.time.astimezone(UTC) > latest:
                raise ValueError("Trade time exceeds the five-minute clock skew allowance")


class AssignmentLost(RuntimeError):
    """Kafka gave the partitions away before the batch was committed."""


class NameTaken(RuntimeError):
    """Another worker joined the group under this worker's name."""


class RebalanceListener(aiokafka.ConsumerRebalanceListener):
    """Let a worker finish its batch before Kafka hands its partitions to another one."""

    def __init__(self, worker: "BaseConsumer") -> None:
        self.worker = worker

    async def on_partitions_revoked(self, revoked) -> None:
        # Kafka waits for this. Afterwards the batch is stored and committed, so the next owner continues from there.
        # A worker that Kafka has already struck off must stop at once: the next owner may be writing.
        if self.worker.is_member():
            await self.worker.finish_batch()
        self.worker.on_partitions_revoked(revoked)
        if revoked and await self.worker.name_is_taken():
            # aiokafka would join again under the same name and push the other worker out in turn, for ever.
            # Cancellation is the only exception it lets through.
            self.worker.stop_reading()
            raise asyncio.CancelledError

    def on_partitions_assigned(self, assigned) -> None:
        self.worker.on_partitions_assigned(assigned)


class BaseConsumer:
    """Read trades in batches: process every record, flush, then commit the offsets that are safe."""

    # Set for each record, so process_trade() can tie a trade to its offset.
    current_partition: aiokafka.TopicPartition
    _record: aiokafka.ConsumerRecord
    # Replaced on every new assignment.
    _offsets: OffsetTracker
    # None while partitions are being reassigned. A lag sample that spans a change is dropped.
    _lag_generation: object | None = object()
    _processing = False
    _revoked = False
    _name_taken = False
    _reader: asyncio.Task | None = None
    _partitions_shared_out = 0

    def __init__(
        self,
        group_id: str,
        redis_url: str | None = None,
        bootstrap_servers: str | None = None,
    ) -> None:
        self.group_id = group_id
        self.topic = "market_trades"
        self.bootstrap_servers = bootstrap_servers or kafka_bootstrap_servers()
        self.name = worker_name()
        self.consumer = aiokafka.AIOKafkaConsumer(
            enable_auto_commit=False,
            bootstrap_servers=self.bootstrap_servers,
            group_id=group_id,
            group_instance_id=self.name,
            session_timeout_ms=SESSION_SECONDS * 1000,
            rebalance_timeout_ms=REBALANCE_SECONDS * 1000,
            auto_offset_reset="earliest",
        )
        self.dlq_producer = aiokafka.AIOKafkaProducer(bootstrap_servers=self.bootstrap_servers, acks="all")
        self.redis = aioredis.from_url(redis_url) if redis_url else None
        self._lag_task: asyncio.Task | None = None

    @abstractmethod
    async def process_trade(self, trade: Trade) -> None:
        """Handle a single trade update."""

    async def process_feed_state(self, state: FeedState) -> None:
        """What the publisher says about its own feed, in topic order with the trades. Ignored by default."""

    async def process_rejected(self, exchange: str, message: MarketTradeMessage | None) -> None:
        """The current record went to the dead letter queue, with any trades in it. exchange can be "unknown".

        message is None if it could not be read. Otherwise only the time of a trade was wrong.
        """

    async def on_start(self) -> None:
        """Hook for subclasses to run setup after Kafka connects."""

    async def on_stop(self) -> None:
        """Hook for subclasses to run cleanup before shutdown."""

    async def lag_loop(self) -> None:
        while True:
            try:
                await self.update_lag_metrics()
                await self.share_out_new_partitions()
            except Exception:
                logger.exception("Failed to sample consumer lag")
            await asyncio.sleep(5)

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

    async def share_out_new_partitions(self) -> None:
        """Join the group again if the topic has partitions that no worker reads.

        aiokafka looks for new ones only in the worker that shared them out the last time. A worker that was
        restarted under its fixed name gets its old partitions back and has shared out nothing.
        """
        count = len(self.consumer.partitions_for_topic(self.topic) or ())
        if count == self._partitions_shared_out:
            return
        group = await self._describe_group()
        if group[2] != "Stable":
            return
        plans = [ConsumerProtocol.ASSIGNMENT.decode(member[4]).assignment for member in group[5] if member[4]]
        if sum(len(partitions) for plan in plans for _, partitions in plan) < count:
            logger.warning("%s has partitions that nobody in group %s reads", self.topic, self.group_id)
            # Kafka shares out again when the group's leader does this. For the others it changes nothing.
            self.consumer._coordinator.request_rejoin()
        else:
            self._partitions_shared_out = count

    @staticmethod
    def exchange_label(exchange: str) -> str:
        """Limit Prometheus series without changing the market's storage key."""
        return exchange if exchange in METRIC_EXCHANGES else "unknown"

    @staticmethod
    def extract_exchange(raw: bytes) -> str:
        """Best guess for the metrics and dead letter of a record that failed validation."""
        try:
            exchange = json.loads(raw)["exchange"]
        except (ValueError, KeyError, TypeError, RecursionError):
            return "unknown"
        return exchange if isinstance(exchange, str) and exchange else "unknown"

    def defer_until_durable(self, key: Hashable) -> None:
        """Hold back this partition's commits to the current record until mark_durable(key)."""
        self._offsets.defer(key, self.current_partition, self._record.offset)

    def mark_durable(self, key: Hashable) -> None:
        self._offsets.durable(key)

    async def on_batch_end(self) -> None:
        """Flush ready work before commit, including on idle polls."""

    def on_revoke(self) -> None:
        """Discard transient state before replay under a new assignment."""

    async def finish_batch(self) -> None:
        deadline = monotonic() + FINISH_BATCH_SECONDS
        while self._processing and monotonic() < deadline:
            await asyncio.sleep(0.005)

    def is_member(self) -> bool:
        """False once Kafka has refused this worker. aiokafka has no public way to ask for our ID in the group."""
        return self.consumer._coordinator.member_id != ""

    async def name_is_taken(self) -> bool:
        """Ask Kafka who holds this worker's name now. After a long pause it can also be nobody."""
        try:
            group = await self._describe_group()
        except KafkaError:
            logger.exception("Cannot check who holds the name %s in group %s", self.name, self.group_id)
            return False
        members = [member[0] for member in group[5]]
        # Kafka makes a member ID from the fixed name, a dash and a UUID.
        holders = [member_id for member_id in members if member_id[:-37] == self.name]
        return bool(holders) and self.consumer._coordinator.member_id not in holders

    async def _describe_group(self) -> tuple:
        """What Kafka says of this group. Its state is at [2] and its members are at [5]."""
        admin = AIOKafkaAdminClient(bootstrap_servers=self.bootstrap_servers)
        try:
            await admin.start()
            [answer] = await admin.describe_consumer_groups([self.group_id])
        finally:
            await admin.close()
        return answer.groups[0]

    def stop_reading(self) -> None:
        if self._reader:
            self._name_taken = True
            self._reader.cancel()

    def on_partitions_revoked(self, revoked) -> None:
        """The partitions are gone. A batch still in hand stops at its next check, without a commit."""
        self._lag_generation = None
        for tp in revoked:
            consumer_lag.remove(self.group_id, tp.topic, str(tp.partition))
        if self._processing:
            # Never commit a stale batch against a new assignment.
            self._revoked = True
        elif revoked:
            series(consumer_pinned_offsets, self.group_id).set(0)
            self._offsets = OffsetTracker()
            self.on_revoke()

    def on_partitions_assigned(self, assigned) -> None:
        self._lag_generation = object()

    def _check_assignment(self) -> None:
        if self._revoked:
            raise AssignmentLost("Kafka assignment changed during processing; restart for replay")

    async def _parse(self, record: aiokafka.ConsumerRecord) -> MarketTradeMessage | FeedState | None:
        """Return a valid message, or None for a tombstone or a record sent to the dead letter queue."""
        if record.value is None:
            return None
        message = None
        try:
            try:
                message = MarketTradeMessage.model_validate_json(record.value)
            except ValidationError:
                # Rare: a record about the feed, or a broken one. The slower way tells them apart,
                # and broken JSON from a wrong field.
                message = parse_record(json.loads(record.value))
                if not isinstance(message, MarketTradeMessage):
                    return message
            validate_record_times(message, record.timestamp)
        except (ValueError, RecursionError, OverflowError) as exc:
            exchange = self.extract_exchange(record.value)
            await publish_to_dlq(self.dlq_producer, record, exc, exchange=exchange)
            dlq_messages_total.labels(
                consumer_group=self.group_id,
                topic=record.topic,
                error_type=type(exc).__name__,
                exchange=self.exchange_label(exchange),
            ).inc()
            await self.process_rejected(exchange, message)
            return None
        return message

    def _observe_age(self, message: MarketTradeMessage) -> None:
        age = time() - message.events[0].trades[0].time.timestamp()
        if age < 0:
            series(consumer_future_events_total, self.group_id).inc()
        series(consumer_event_age_seconds, self.group_id).observe(max(0.0, age))

    async def _process_partition(self, partition: aiokafka.TopicPartition, records: list) -> None:
        self.current_partition = partition
        age_observed = False
        consumed: Counter[str] = Counter()  # Adding to the metric once for each record would cost much more.
        for record in records:
            self._record = record
            message = await self._parse(record)
            if isinstance(message, MarketTradeMessage):
                consumed[message.exchange] += 1
                if not age_observed:
                    self._observe_age(message)
                    age_observed = True
                for event in message.events:
                    for trade in event.trades:
                        await self.process_trade(trade)
            elif message is not None:
                await self.process_feed_state(message)
            self._check_assignment()
            self._offsets.processed[partition] = record.offset + 1
        for exchange, count in consumed.items():
            series(messages_consumed_total, self.group_id, partition.topic, self.exchange_label(exchange)).inc(count)

    async def _commit_safe_offsets(self) -> None:
        offsets = self._offsets.committable()
        if offsets:
            with series(consumer_commit_duration_seconds, self.group_id).time():
                await self.consumer.commit(offsets)
            self._check_assignment()
            self._offsets.committed.update(offsets)

    async def _process_batch(self, batch: dict) -> None:
        started = perf_counter()
        self._processing = True
        try:
            for partition, records in batch.items():
                await self._process_partition(partition, records)
            await self.on_batch_end()
            self._check_assignment()
            await self._commit_safe_offsets()
        finally:
            self._processing = False
        if batch:
            series(consumer_batch_duration_seconds, self.group_id).observe(perf_counter() - started)
        # Reuse acknowledged positions. No second scan of open candle keys.
        pinned = sum(position - self._offsets.committed[tp] for tp, position in self._offsets.processed.items())
        series(consumer_pinned_offsets, self.group_id).set(pinned)

    async def _stop_lag_task(self) -> None:
        if self._lag_task:
            self._lag_task.cancel()
            with suppress(asyncio.CancelledError):
                await self._lag_task

    async def _read(self) -> None:
        self._reader = asyncio.current_task()
        try:
            while True:
                batch = await self.consumer.getmany(timeout_ms=1000, max_records=MAX_RECORDS)
                await self._process_batch(batch)
        except aiokafka.ConsumerStoppedError:
            pass
        finally:
            self._reader = None

    async def run(self) -> None:
        self._offsets = OffsetTracker()
        self.consumer.subscribe(topics=[self.topic], listener=RebalanceListener(self))
        async with AsyncExitStack() as cleanup:
            cleanup.push_async_callback(self.dlq_producer.stop)
            cleanup.push_async_callback(self.consumer.stop)
            if self.redis:
                cleanup.push_async_callback(self.redis.aclose)
            try:
                await self.consumer.start()
                await self.dlq_producer.start()
                cleanup.push_async_callback(self.on_stop)
                await self.on_start()
                self._lag_task = asyncio.create_task(self.lag_loop())
                cleanup.push_async_callback(self._stop_lag_task)
                await self._read()
            except (KafkaError, AssignmentLost, asyncio.CancelledError) as error:
                # A taken name can also show as a refused join or commit, or as a batch cut short.
                refused = not isinstance(error, asyncio.CancelledError)
                if self._name_taken or (refused and await self.name_is_taken()):
                    raise NameTaken(
                        f"Another worker joined group {self.group_id} under the name {self.name!r}, so this one stops. "
                        "Give each copy its own WORKER_NAME"
                    ) from error
                raise
