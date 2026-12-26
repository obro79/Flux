import asyncio
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone

import aiokafka
from aiokafka import TopicPartition
from pydantic import TypeAdapter, ValidationError

from services.consumer.base_consumer import MAX_TRADE_SKEW, BaseConsumer, record_time
from services.consumer.metrics import candle_corrections_total, candle_flushes_total, candle_trades_total, series
from services.database.database import Database
from services.market_data.candles import EPOCH, LiveCandles, minute_bucket
from services.market_data.models import FeedState, Identifier, Trade, Watermark
from services.utils import retry_policy

# feed_state has one row for the partition itself, under a name that no exchange can have.
PARTITION = ""
EXCHANGE_NAME = TypeAdapter(Identifier)


@dataclass(slots=True)
class PartitionState:
    feeds: dict[str, LiveCandles] = field(default_factory=dict)
    clock: datetime = EPOCH  # The newest time Kafka has put on a record, or the real time once all are read.
    # Records are missing that could hold trades from before this, also of an exchange not seen so far.
    unsure_to: datetime = EPOCH
    stored_unsure_to: datetime | None = None
    elsewhere: dict[str, datetime] = field(default_factory=dict)  # How far each exchange is closed in other partitions.


class TickerConsumer(BaseConsumer):
    """Build one-minute candles and say of each whether it is complete.

    Each exchange closes its own minutes, by its watermarks. The clock only steps in when they stop.
    A minute's Kafka offset is released once its row is stored and will not be corrected any more.
    """

    def __init__(
        self,
        db: Database | None = None,
        flush_grace_period: timedelta = timedelta(seconds=5),
        *,
        group_id: str = "candle_builder",
    ) -> None:
        super().__init__(group_id=group_id)
        self.db = db or Database()
        self.grace = flush_grace_period
        self._partitions: dict[TopicPartition, PartitionState] = {}
        self._gaps: list[tuple[str, datetime, datetime]] = []  # Waiting to be stored.

    async def _process_partition(self, partition: TopicPartition, records: list) -> None:
        if partition not in self._partitions:
            self._partitions[partition] = await self._open(partition, records[0])
        await super()._process_partition(partition, records)
        # A backlog is read faster than it was written, so go by the time each record was sent.
        sent = max(record.timestamp or 0 for record in records)
        state = self._partitions[partition]
        state.clock = max(state.clock, record_time(max(sent, 0)))

    async def _open(self, partition: TopicPartition, first: aiokafka.ConsumerRecord) -> PartitionState:
        """Find out what an earlier worker settled, and whether Kafka still has everything that it had not."""
        known = await _in_thread(self._load_feed_state)
        committed = await self.consumer.committed(partition)
        state = PartitionState()
        # Start at the beginning, or where the last worker of this kind stopped. After a long
        # break Kafka may have deleted records in between, and then starts at the oldest it has.
        whole = first.offset == 0
        for (exchange, number), (closed_to, settled_to) in known.items():
            if number != partition.partition:
                state.elsewhere[exchange] = max(closed_to, state.elsewhere.get(exchange, EPOCH))
            elif exchange == PARTITION:
                state.unsure_to = settled_to
                whole |= committed is not None and first.offset <= committed
            else:
                state.feeds[exchange] = LiveCandles(exchange, self.grace, closed_to=closed_to, settled_to=settled_to)
        if not whole:
            self._doubt_everyone(state, record_time(first.timestamp))
        return state

    def _doubt_everyone(self, state: PartitionState, sent: datetime) -> None:
        """Records sent up to this time are gone. A valid trade is at most MAX_TRADE_SKEW ahead of its record."""
        end = sent + MAX_TRADE_SKEW
        self._gaps += [(exchange, feed.sure_to(), end) for exchange, feed in state.feeds.items()]
        state.unsure_to = max(state.unsure_to, end)

    def _feed(self, exchange: str) -> LiveCandles:
        state = self._partitions[self.current_partition]
        feed = state.feeds.get(exchange)
        if feed is None:
            elsewhere = state.elsewhere.get(exchange, EPOCH)
            feed = state.feeds[exchange] = LiveCandles(exchange, self.grace, elsewhere=elsewhere)
            if state.unsure_to > EPOCH:
                self._gaps.append((exchange, EPOCH, state.unsure_to))
        return feed

    async def process_trade(self, trade: Trade) -> None:
        result = self._feed(trade.exchange).add_trade(trade, self._record.offset)
        series(candle_trades_total, result).inc()
        if result == "accepted":
            minute = minute_bucket(trade.time)
            self.defer_until_durable((self.current_partition, trade.exchange, trade.product_id, minute))

    async def process_feed_state(self, state: FeedState) -> None:
        feed = self._feed(state.exchange)
        # The publisher cannot speak about later than now. The limits also keep date arithmetic in range.
        sent = record_time(self._record.timestamp)
        if isinstance(state, Watermark):
            feed.watermark(max(EPOCH, min(state.through, sent)))
            return
        # A trade's clock and the publisher's can differ by the grace period, so widen the gap by it.
        start = feed.last_word() if state.start is None else max(EPOCH, min(state.start, sent)) - feed.grace
        end = max(EPOCH, min(state.end, sent)) + feed.grace
        self._gaps.append((state.exchange, max(EPOCH, start), end))

    async def process_rejected(self, exchange: str) -> None:
        """Nobody can say which trades were in it. Doubt every minute that they could belong to."""
        sent = record_time(self._record.timestamp)
        try:
            EXCHANGE_NAME.validate_python(exchange)
        except ValidationError:
            exchange = "unknown"
        if exchange == "unknown":
            self._doubt_everyone(self._partitions[self.current_partition], sent)
        else:
            self._gaps.append((exchange, self._feed(exchange).sure_to(), sent + MAX_TRADE_SKEW))

    async def on_batch_end(self) -> None:
        await self._read_clock()
        candles, late, bounds, moved = [], [], [], []
        for partition, state in self._partitions.items():
            number, position = partition.partition, self._offsets.processed[partition]
            for feed in state.feeds.values():
                closed_to, settled_to = feed.bounds(state.clock)
                candles += feed.due(state.clock, number, position)
                late += feed.late(number, position, closed_to)
                if (closed_to, settled_to) != (feed.closed_to, feed.settled_to):
                    bounds.append((feed.exchange, number, closed_to, settled_to))
                moved.append((partition, feed, closed_to, settled_to))
            if state.unsure_to != state.stored_unsure_to:
                bounds.append((PARTITION, number, EPOCH, state.unsure_to))
        if self._gaps or candles or late or bounds:
            await _in_thread(self._write, self._gaps, candles, late, bounds)
            candle_flushes_total.inc(len(candles))
        self._gaps.clear()
        for state in self._partitions.values():
            state.stored_unsure_to = state.unsure_to
        for partition, feed, closed_to, settled_to in moved:
            candle_corrections_total.inc(feed.corrections)
            for product, minute in feed.saved(closed_to, settled_to):
                self.mark_durable((partition, feed.exchange, product, minute))

    async def _read_clock(self) -> None:
        """Let the real clock count for a partition once every record Kafka held at that time is processed.

        Read the clock before asking Kafka. A trade missing from the answer then reached
        Kafka after the deadline. consumer.highwater() would not do: it repeats the last
        fetch, which can predate a stall.
        """
        now = datetime.now(timezone.utc)
        waiting = [
            partition
            for partition, state in self._partitions.items()
            if any(feed.overdue(now) for feed in state.feeds.values())
        ]
        if not waiting:
            return
        ends = await self.consumer.end_offsets(waiting)
        for partition in waiting:
            if self._offsets.processed[partition] >= ends[partition]:
                state = self._partitions[partition]
                state.clock = max(state.clock, now)

    @retry_policy
    def _load_feed_state(self) -> dict[tuple[str, int], tuple[datetime, datetime]]:
        return self.db.load_feed_state()

    @retry_policy
    def _write(self, gaps: list, candles: list, late: list, bounds: list) -> None:
        # Every try sends everything, because a failover can lose rows that the old
        # server acknowledged. Each statement can be repeated without harm.
        # The order matters: gaps first, so that a candle is born with its mark. Bounds
        # last, because they tell the next worker that the candles before them are stored.
        for gap in gaps:
            self.db.insert_gap(*gap)
        for candle in candles:
            self.db.insert_candle(candle)
        for candle, offsets in late:
            self.db.add_late_trades(candle, offsets)
        for bound in bounds:
            self.db.save_feed_state(*bound)

    def on_revoke(self) -> None:
        self._partitions.clear()
        self._gaps.clear()

    async def on_stop(self) -> None:
        # Unfinished minutes keep their Kafka offsets pinned for replay.
        self.db.disconnect()


async def _in_thread(work, *args):
    """Keep psycopg and retry sleeps off the shared consumer event loop."""
    task = asyncio.create_task(asyncio.to_thread(work, *args))
    try:
        return await asyncio.shield(task)
    except asyncio.CancelledError:
        await task  # Finish before disconnecting. Uncommitted offsets replay safely.
        raise
