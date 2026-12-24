"""One-minute event-time candles shared by the Kafka consumer and offline replay."""

from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Literal

from services.market_data.models import Trade

type CandleKey = tuple[str, str, datetime]
type TradeResult = Literal["accepted", "duplicate", "late"]
MINUTE = timedelta(minutes=1)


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
