"""Process-local, bounded duplicate detection for normalized market trades."""

from collections import OrderedDict
from datetime import UTC, datetime
from typing import Literal

from services.market_data.models import Side, Trade

type TradeKey = tuple[str, str, datetime, str]
type Fingerprint = tuple[datetime, float, float, Side]


class RecentTrades:
    """Remember the first payload for each identity until FIFO eviction or clear.

    Capacity is shared across markets. Repeats and conflicts never refresh an
    entry, so each new identity displaces the oldest insertion once full.
    """

    def __init__(self, capacity: int = 65_536) -> None:
        if isinstance(capacity, bool) or not isinstance(capacity, int) or capacity < 1:
            raise ValueError("capacity must be a positive integer")
        self._capacity = capacity
        self._entries: OrderedDict[TradeKey, Fingerprint] = OrderedDict()
        self.evictions = 0

    @property
    def capacity(self) -> int:
        return self._capacity

    def __len__(self) -> int:
        return len(self._entries)

    def clear(self) -> None:
        """Forget all identities and reset the eviction count."""
        self._entries.clear()
        self.evictions = 0

    def observe(self, trade: Trade) -> Literal["new", "duplicate", "conflict"]:
        time = trade.time.astimezone(UTC)
        minute = time.replace(second=0, microsecond=0)
        key = (trade.exchange, trade.product_id, minute, trade.trade_id)
        payload = (time, trade.price, trade.size, trade.side)
        original = self._entries.get(key)
        if original is not None:
            return "duplicate" if original == payload else "conflict"

        if len(self._entries) == self.capacity:
            self._entries.popitem(last=False)
            self.evictions += 1
        self._entries[key] = payload
        return "new"
