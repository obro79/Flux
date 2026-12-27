import asyncio
from collections import Counter
from contextlib import suppress
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone

import aiokafka
from aiokafka import TopicPartition
from pydantic import TypeAdapter, ValidationError

from services.consumer.base_consumer import MAX_TRADE_SKEW, BaseConsumer, record_time
from services.consumer.metrics import candle_corrections_total, candle_flushes_total, candle_trades_total, series
from services.database.database import Database
from services.market_data.candles import EPOCH, LiveCandles, minute_bucket
from services.market_data.models import FeedState, Identifier, MarketTradeMessage, Trade, Watermark
from services.utils import retry_policy

# feed_state has one row for the partition itself, under a name that no exchange can have.
PARTITION = ""
LATEST = datetime.max.replace(tzinfo=timezone.utc) - timedelta(days=1)
EXCHANGE_NAME = TypeAdapter(Identifier)


@dataclass(slots=True)
class PartitionState:
    feeds: dict[str, LiveCandles] = field(default_factory=dict)
    clock: datetime = EPOCH  # The newest time on a Kafka record, or the real time once all are read.
    # No record in it can hold a trade from before this. A topic can get more partitions, and what goes missing
    # in a new one must not put the whole history of an exchange in doubt.
    began: datetime = EPOCH
    # Records are missing that could hold trades from before this, also of an exchange not seen so far.
    unsure_to: datetime = EPOCH
    stored_unsure_to: datetime | None = None
    # Records are missing, and each of these exchanges has sent none since. Its gap begins here.
    missing: dict[str, datetime] = field(default_factory=dict)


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
        self._results: Counter[str] = Counter()  # Counted here and added to the metric once a batch.
        self._gaps: list[tuple[str, datetime, datetime]] = []  # Waiting to be stored.

    async def _process_partition(self, partition: TopicPartition, records: list) -> None:
        state = self._partitions.get(partition)
        if state is None:
            state, following = await self._open(partition, records[0])
            self._partitions[partition] = state
        else:
            following = self._offsets.processed[partition]
        sent = [record.timestamp or 0 for record in records]
        if record_time(max(min(sent), 0)) < state.began:
            # The clock was wrong when the partition began, and no gap so far reaches back further than that.
            self._gaps += [(exchange, EPOCH, state.began) for exchange in state.feeds]
            state.unsure_to = max(state.unsure_to, state.began)
            state.began = EPOCH
        # Kafka deletes old records whether they were read or not, and the client then goes on with the oldest
        # that is left. It can also lose its newest ones, and then the client goes back. Neither is an error.
        if records[0].offset != following:
            self._doubt_everyone(state, record_time(records[0].timestamp))
            for feed in state.feeds.values():
                feed.skip_to(records[0].offset)
        await super()._process_partition(partition, records)
        # A backlog is read faster than it was written, so go by the time each record was sent.
        state.clock = max(state.clock, record_time(max(*sent, 0)))

    async def _open(self, partition: TopicPartition, first: aiokafka.ConsumerRecord) -> tuple[PartitionState, int]:
        """Load what an earlier worker settled. Also returns the offset that must come first if none are missing."""
        known = await _in_thread(self._load_feed_state)
        bounds = {exchange: times for (exchange, number), times in known.items() if number == partition.partition}
        state, following = PartitionState(), 0
        if PARTITION in bounds:
            state.began, state.unsure_to = bounds.pop(PARTITION)
            # Another worker can have committed since this one got its place. Reading too much is no harm.
            following = min(first.offset, await self.consumer.committed(partition) or 0)
        elif first.offset == 0:
            state.began = record_time(first.timestamp) - MAX_TRADE_SKEW
        for exchange, (closed_to, settled_to) in bounds.items():
            state.feeds[exchange] = LiveCandles(exchange, self.grace, closed_to=closed_to, settled_to=settled_to)
        return state, following

    def _doubt_everyone(self, state: PartitionState, sent: datetime) -> None:
        """Records sent up to this time are gone. A valid trade is at most MAX_TRADE_SKEW ahead of its record."""
        # That time can come from a publisher whose clock is behind. What the others have closed can be later, and
        # the next record of each exchange will tell.
        end = max(sent, *(feed.closed_to for feed in state.feeds.values()), EPOCH) + MAX_TRADE_SKEW
        for exchange, feed in state.feeds.items():
            state.missing.setdefault(exchange, max(state.began, feed.sure_to()))
            self._gaps.append((exchange, state.missing[exchange], end))
        state.unsure_to = max(state.unsure_to, end)

    def _feed(self, exchange: str) -> LiveCandles:
        state = self._partitions[self.current_partition]
        feed = state.feeds.get(exchange)
        if feed is None:
            feed = state.feeds[exchange] = LiveCandles(exchange, self.grace)
            if state.unsure_to > EPOCH:
                self._gaps.append((exchange, state.began, state.unsure_to))
                state.missing[exchange] = state.began
        if exchange in state.missing:
            end = record_time(self._record.timestamp) + MAX_TRADE_SKEW
            self._gaps.append((exchange, state.missing.pop(exchange), end))
        return feed

    async def process_trade(self, trade: Trade) -> None:
        result = self._feed(trade.exchange).add_trade(trade, self._record.offset)
        self._results[result] += 1
        minute = minute_bucket(trade.time)
        if result == "accepted":
            # The candles of a minute settle together, so the first of its trades holds the offset for all.
            self.defer_until_durable((self.current_partition, trade.exchange, minute))
        first = self._partitions[self.current_partition].began + MAX_TRADE_SKEW
        if trade.time < first - self.grace and minute < minute_bucket(first):
            # The partition began after this minute. If the topic had others before, its trades can be in one of them.
            if (gap := (trade.exchange, minute, minute)) not in self._gaps:
                self._gaps.append(gap)

    async def process_feed_state(self, state: FeedState) -> None:
        feed = self._feed(state.exchange)
        # The limits also keep date arithmetic in range.
        sent = record_time(self._record.timestamp)
        if isinstance(state, Watermark):
            # The publisher cannot speak about later than now.
            feed.watermark(max(EPOCH, min(state.through, sent)))
            return
        # A trade's clock and the publisher's can differ by the grace period, so widen the gap by it.
        end = max(EPOCH, min(state.end, LATEST))
        now = min(end, sent)
        start = feed.last_word()
        # The first word of an exchange in a partition says nothing about before. If the topic has just got this
        # partition, and the publisher's clock was wrong at that time, then its start is wrong too.
        if state.start is not None and start > EPOCH:
            start = max(EPOCH, min(state.start, sent)) - feed.grace
        # A minute that was not settled by then could still get trades, and those on their way are lost too.
        start -= feed.correct_for
        if max(feed.last_word() + feed.grace, end - feed.grace) > now:
            # The last watermark is later than now: the publisher's clock was ahead and has been corrected.
            # The outage was then shorter than the error, and more than five minutes is not allowed.
            start = min(start, now - MAX_TRADE_SKEW - feed.grace)
            # The minutes up to that watermark are closed already, and their trades are still to come. A publisher
            # that was not restarted ends the outage there. Otherwise only a worker that has read the watermark
            # knows: what an earlier worker has stored can also come from records after this one.
            end = max(end, feed.told or end)
        began = self._partitions[self.current_partition].began
        self._gaps.append((state.exchange, max(began, start), end + feed.grace))

    async def process_rejected(self, exchange: str, message: MarketTradeMessage | None) -> None:
        """Nobody can say which trades were in it. Doubt every minute that they could belong to."""
        sent = record_time(self._record.timestamp)
        try:
            EXCHANGE_NAME.validate_python(exchange)
        except ValidationError:
            exchange = "unknown"
        state = self._partitions[self.current_partition]
        if exchange == "unknown":
            self._doubt_everyone(state, sent)
        else:
            start = max(state.began, self._feed(exchange).sure_to())
            self._gaps.append((exchange, start, sent + MAX_TRADE_SKEW))
        # A trade refused for its time belongs to a later minute than these, and the next trades of it can be let in.
        for event in message.events if message else ():
            for trade in event.trades:
                with suppress(OverflowError):  # No candle can have such a time.
                    minute = minute_bucket(trade.time)
                    self._gaps.append((exchange, minute, minute))

    async def on_batch_end(self) -> None:
        for result, count in self._results.items():
            series(candle_trades_total, result).inc(count)
        self._results.clear()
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
                bounds.append((PARTITION, number, state.began, state.unsure_to))
        if self._gaps or candles or late or bounds:
            await _in_thread(self._write, self._gaps, candles, late, bounds)
            candle_flushes_total.inc(len(candles))
        self._gaps.clear()
        for state in self._partitions.values():
            state.stored_unsure_to = state.unsure_to
        for partition, feed, closed_to, settled_to in moved:
            candle_corrections_total.inc(feed.corrections)
            for minute in feed.saved(closed_to, settled_to):
                self.mark_durable((partition, feed.exchange, minute))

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
