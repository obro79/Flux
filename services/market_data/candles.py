"""One-minute event-time candles. The Kafka worker and the offline replay share CandleBuffer, the arithmetic.

CandleAggregator closes minutes for a file, LiveCandles for a topic that can lose, repeat and delay trades.
"""

from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Literal

from services.market_data.models import Trade

type CandleKey = tuple[str, str, datetime]
type TradeResult = Literal["accepted", "duplicate", "late"]
MINUTE = timedelta(minutes=1)
# Earlier than any trade. Stands for "since always" where the real start is not known.
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


def minute_bucket(timestamp: datetime) -> datetime:
    return timestamp.astimezone(timezone.utc).replace(second=0, microsecond=0)


@dataclass(slots=True)
class CandleBuffer:
    ids: set[str] = field(default_factory=set)
    first: tuple[datetime, str] | None = None
    last: tuple[datetime, str] | None = None
    open: float = 0
    close: float = 0
    high: float = float("-inf")
    low: float = float("inf")
    volume: float = 0
    notional: float = 0

    def add_trade(self, trade: Trade) -> TradeResult:
        if trade.trade_id in self.ids:
            return "duplicate"
        self.ids.add(trade.trade_id)
        order = (trade.time.astimezone(timezone.utc), trade.trade_id)
        if self.first is None or order < self.first:
            self.first, self.open = order, trade.price
        if self.last is None or order > self.last:
            self.last, self.close = order, trade.price
        self.high = max(self.high, trade.price)
        self.low = min(self.low, trade.price)
        self.volume += trade.size
        self.notional += trade.price * trade.size
        return "accepted"

    def to_dict(self) -> dict[str, float]:
        return {
            "open": self.open,
            "high": self.high,
            "low": self.low,
            "close": self.close,
            "volume": self.volume,
            "trades": len(self.ids),
            "vwap": self.notional / self.volume,
        }


class CandleAggregator:
    """Advance the global watermark explicitly at stream or replay boundaries.

    Each open bucket retains exactly its unique trade IDs. A single cutoff
    replaces all closed buckets, including empty minutes. Call flush_ready
    regularly to release memory, using event time while replaying a backlog.
    """

    def __init__(self, grace_period: timedelta = timedelta(seconds=5)) -> None:
        if grace_period < timedelta(0):
            raise ValueError("grace_period must be non-negative")
        self.grace_period = grace_period
        self.buffers: dict[CandleKey, CandleBuffer] = {}
        self._sealed_through: datetime | None = None

    def add_trade(self, trade: Trade) -> TradeResult:
        bucket = minute_bucket(trade.time)
        if self._sealed_through is not None and bucket <= self._sealed_through:
            return "late"
        key = (trade.exchange, trade.product_id, bucket)
        buffer = self.buffers.get(key)
        if buffer is None:
            self.buffers[key] = buffer = CandleBuffer()
        return buffer.add_trade(trade)

    def snapshot(self, trade: Trade) -> dict[str, object]:
        """Copy the open minute for a just-accepted trade without sealing it."""
        minute = minute_bucket(trade.time)
        buffer = self.buffers[trade.exchange, trade.product_id, minute]
        return {"timestamp": minute, **buffer.to_dict()}

    def _newest_closed(self, now: datetime) -> datetime:
        """The latest minute whose end plus the grace period has passed."""
        return minute_bucket(now.astimezone(timezone.utc) - self.grace_period - MINUTE)

    def can_seal(self, now: datetime) -> bool:
        """True if flush_ready(now) would close another minute, even an empty one."""
        return self._sealed_through is None or self._newest_closed(now) > self._sealed_through

    def flush_ready(self, now: datetime) -> list[dict[str, object]]:
        try:
            return self._seal(self._newest_closed(now))
        except OverflowError:
            # A cutoff before datetime.min leaves every minute open.
            return []

    def flush_all(self) -> list[dict[str, object]]:
        """Finish a finite replay. Live consumers must never publish partial buckets."""
        if not self.buffers:
            return []
        return self._seal(max(key[2] for key in self.buffers))

    def _seal(self, cutoff: datetime) -> list[dict[str, object]]:
        if self._sealed_through is not None and cutoff <= self._sealed_through:
            return []
        self._sealed_through = cutoff
        ready = sorted(key for key in self.buffers if key[2] <= cutoff)
        return [
            {
                "exchange": key[0],
                "product_id": key[1],
                "timestamp": key[2],
                **self.buffers.pop(key).to_dict(),
            }
            for key in ready
        ]


@dataclass(slots=True)
class LiveCandle:
    first_offset: int  # The first record that gave it a trade.
    trades: CandleBuffer = field(default_factory=CandleBuffer)
    stored: bool = False


@dataclass(slots=True)
class LiveMinute:
    """One minute of one exchange. Its candles are closed and settled together, so this is all that a batch looks at."""

    closed_by: Literal["feed", "clock"] | None = None
    candles: dict[str, LiveCandle] = field(default_factory=dict)  # By product.
    unsaved: set[str] = field(default_factory=set)  # The table does not have these like this yet.


@dataclass(slots=True)
class LiveCandles:
    """The candles of one exchange in one Kafka partition that can still change.

    A minute goes through three stages:
      open     its trades are only here
      closed   it is in the table, and a trade that comes now corrects it
      settled  it is forgotten here. A trade that comes now is refused and counted on the stored candle

    No method writes anywhere. After each batch the caller stores what due() and late() return, then
    the new bounds, and only then calls saved(). A crash in between leaves the Kafka offsets of
    everything that is not settled uncommitted.
    """

    exchange: str
    grace: timedelta = timedelta(seconds=5)
    correct_for: timedelta = timedelta(minutes=1)
    clock_wait: timedelta = timedelta(seconds=30)
    give_up: timedelta = timedelta(minutes=5)
    told: datetime | None = None  # The last watermark read by this process.
    closed_to: datetime = EPOCH  # The feed itself closed every minute before this.
    settled_to: datetime = EPOCH  # Every minute before this is settled.
    minutes: dict[datetime, LiveMinute] = field(default_factory=dict)
    refused: dict[tuple[str, datetime], list[tuple[Trade, int]]] = field(default_factory=dict)
    corrections: int = 0  # How many of the candles in the last due() replace one that is stored.

    def add_trade(self, trade: Trade, offset: int) -> TradeResult:
        start, product = minute_bucket(trade.time), trade.product_id
        minute = self.minutes.get(start)
        if minute is None:
            if start < self.settled_to:
                self.refused.setdefault((product, start), []).append((trade, offset))
                return "late"
            self.minutes[start] = minute = LiveMinute()
        candle = minute.candles.get(product)
        if candle is None:
            minute.candles[product] = candle = LiveCandle(offset)
        result = candle.trades.add_trade(trade)
        if result == "accepted":
            minute.unsaved.add(product)
        return result

    def skip_to(self, offset: int) -> None:
        """Records before this one are missing. No candle may say that it holds all of them."""
        for minute in self.minutes.values():
            for candle in minute.candles.values():
                candle.first_offset = offset

    def watermark(self, through: datetime) -> None:
        self.told = through if self.told is None else max(self.told, through)

    def last_word(self) -> datetime:
        """Trades up to here are not lost, because a watermark came after them."""
        return self.closed_to if self.told is None else self.told - self.grace

    def sure_to(self) -> datetime:
        """Records that go missing now cannot hold a trade for a minute before this, unless it is late.

        Not the settled minutes alone: the clock can have settled one that the feed has not.
        """
        return min(max(EPOCH, self.last_word() - self.correct_for), self.settled_to)

    def bounds(self, clock: datetime) -> tuple[datetime, datetime]:
        """closed_to and settled_to as they are now. Only the feed moves the first. The clock gives up later."""
        settled = minute_bucket(clock - self.give_up)
        if self.told is None:
            return self.closed_to, max(self.settled_to, settled)
        closed = max(self.closed_to, minute_bucket(self.told - self.grace))
        return closed, max(self.settled_to, settled, minute_bucket(self.told - self.grace - self.correct_for))

    def overdue(self, now: datetime) -> bool:
        """True if the clock, and not the feed, would have to close or settle a minute."""
        wait, give_up = minute_bucket(now - self.clock_wait), minute_bucket(now - self.give_up)
        return any(
            start < give_up or start < wait and minute.closed_by is None for start, minute in self.minutes.items()
        )

    def due(self, clock: datetime, partition: int, next_offset: int) -> list[dict[str, object]]:
        """Close what can be closed and return the closed candles that the table does not have yet."""
        # The bounds loaded after a restart do not close anything: the records that moved them are read again.
        by_feed = minute_bucket(self.told - self.grace) if self.told else EPOCH
        by_clock = minute_bucket(clock - self.clock_wait)
        rows = []
        self.corrections = 0
        for start, minute in self.minutes.items():
            if start < by_feed and minute.closed_by != "feed":
                minute.closed_by = "feed"
                minute.unsaved.update(minute.candles)
            elif start < by_clock and minute.closed_by is None:
                minute.closed_by = "clock"
            if minute.closed_by:
                for product in sorted(minute.unsaved):
                    candle = minute.candles[product]
                    self.corrections += candle.stored
                    row = self._row(product, start, candle, partition, next_offset)
                    rows.append({**row, "by_clock": minute.closed_by == "clock"})
        return rows

    def late(self, partition: int, next_offset: int) -> list[tuple[dict[str, object], list[int]]]:
        """Refused trades by candle: the candle they make alone, and the offset of each.

        It does not say if the clock settled the minute. feed_state says so until the feed has confirmed it.
        """
        rows = []
        for (product, start), trades in self.refused.items():
            alone = LiveCandle(trades[0][1])
            offsets = [offset for trade, offset in trades if alone.trades.add_trade(trade) == "accepted"]
            row = self._row(product, start, alone, partition, next_offset)
            rows.append((row, offsets))
        return rows

    def _row(self, product: str, start: datetime, candle: LiveCandle, partition: int, next_offset: int) -> dict:
        return {
            "exchange": self.exchange,
            "product_id": product,
            "timestamp": start,
            **candle.trades.to_dict(),
            "kafka_partition": partition,
            "first_offset": candle.first_offset,
            "next_offset": next_offset,
        }

    def saved(self, closed_to: datetime, settled_to: datetime) -> list[datetime]:
        """Everything returned by due() and late() is stored. Forget the settled minutes and return them."""
        for minute in self.minutes.values():
            if minute.closed_by:
                for product in minute.unsaved:
                    minute.candles[product].stored = True
                minute.unsaved.clear()
        self.refused.clear()
        self.closed_to, self.settled_to = closed_to, settled_to
        settled = [start for start in self.minutes if start < settled_to]
        for start in settled:
            del self.minutes[start]
        return settled
