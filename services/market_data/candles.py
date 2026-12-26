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
    closed_by: Literal["feed", "clock"] | None = None
    unsaved: bool = True  # The table does not have it like this yet.
    stored: bool = False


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
    elsewhere: datetime = EPOCH  # The furthest closed_to of this exchange in the other partitions, when we started.
    closed_to: datetime = EPOCH  # The feed itself closed every minute before this.
    settled_to: datetime = EPOCH  # Every minute before this is settled.
    candles: dict[tuple[str, datetime], LiveCandle] = field(default_factory=dict)
    refused: dict[tuple[str, datetime], list[tuple[Trade, int]]] = field(default_factory=dict)
    corrections: int = 0  # How many of the candles in the last due() replace one that is stored.

    def add_trade(self, trade: Trade, offset: int) -> TradeResult:
        key = trade.product_id, minute_bucket(trade.time)
        candle = self.candles.get(key)
        if candle is None:
            if key[1] < self.settled_to:
                self.refused.setdefault(key, []).append((trade, offset))
                return "late"
            self.candles[key] = candle = LiveCandle(offset)
        result = candle.trades.add_trade(trade)
        if result == "accepted":
            candle.unsaved = True
        return result

    def watermark(self, through: datetime) -> None:
        self.told = through if self.told is None else max(self.told, through)

    def last_word(self) -> datetime:
        """Trades up to here are not lost, because a watermark came after them.

        The first record of a new partition is often a lost connection with an unknown start. Then the word
        given in the other partitions counts, or all candles that the exchange ever had would be in doubt.
        """
        return max(self.closed_to, self.elsewhere) if self.told is None else self.told - self.grace

    def sure_to(self) -> datetime:
        """Records that go missing now cannot hold a trade for a minute before this, unless it is late."""
        return min(self.last_word(), self.settled_to)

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
            minute < give_up or minute < wait and candle.closed_by is None
            for (_, minute), candle in self.candles.items()
        )

    def due(self, clock: datetime, partition: int, next_offset: int) -> list[dict[str, object]]:
        """Close what can be closed and return the closed candles that the table does not have yet."""
        # The bounds loaded after a restart do not close anything: the records that moved them are read again.
        by_feed = minute_bucket(self.told - self.grace) if self.told else EPOCH
        by_clock = minute_bucket(clock - self.clock_wait)
        rows = []
        self.corrections = 0
        for (product, minute), candle in self.candles.items():
            if minute < by_feed and candle.closed_by != "feed":
                candle.closed_by, candle.unsaved = "feed", True
            elif minute < by_clock and candle.closed_by is None:
                candle.closed_by = "clock"
            if candle.closed_by and candle.unsaved:
                self.corrections += candle.stored
                by_the_clock = candle.closed_by == "clock"
                rows.append(self._row(product, minute, candle, partition, next_offset, by_clock=by_the_clock))
        return rows

    def late(self, partition: int, next_offset: int, closed_to: datetime) -> list[tuple[dict[str, object], list[int]]]:
        """Refused trades by candle: the candle they make alone, and the offset of each."""
        rows = []
        for (product, minute), trades in self.refused.items():
            alone = LiveCandle(trades[0][1])
            offsets = [offset for trade, offset in trades if alone.trades.add_trade(trade) == "accepted"]
            row = self._row(product, minute, alone, partition, next_offset, by_clock=minute >= closed_to)
            rows.append((row, offsets))
        return rows

    def _row(self, product: str, minute: datetime, candle: LiveCandle, partition: int, next_offset: int, *, by_clock):
        return {
            "exchange": self.exchange,
            "product_id": product,
            "timestamp": minute,
            **candle.trades.to_dict(),
            "by_clock": by_clock,
            "kafka_partition": partition,
            "first_offset": candle.first_offset,
            "next_offset": next_offset,
        }

    def saved(self, closed_to: datetime, settled_to: datetime) -> list[tuple[str, datetime]]:
        """Everything returned by due() and late() is stored. Forget the settled minutes and return their keys."""
        for candle in self.candles.values():
            if candle.closed_by:
                candle.unsaved, candle.stored = False, True
        self.refused.clear()
        self.closed_to, self.settled_to = closed_to, settled_to
        settled = [key for key in self.candles if key[1] < settled_to]
        for key in settled:
            del self.candles[key]
        return settled
