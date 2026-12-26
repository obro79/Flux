from abc import abstractmethod
from collections import Counter

from services.config import redis_url
from services.consumer.base_consumer import METRIC_EXCHANGES, BaseConsumer
from services.consumer.metrics import (
    redis_writes_total,
    series,
    snapshot_dedup_entries,
    snapshot_dedup_evictions_total,
    snapshot_trades_total,
    snapshot_write_duration_seconds,
)
from services.market_data.dedup import RecentTrades
from services.market_data.models import Trade

type Snapshot = dict[str, float | None]


class SnapshotConsumer(BaseConsumer):
    """Advance local state once per new trade, then publish the last snapshot per market."""

    def __init__(self, group_id: str, keyspace: str) -> None:
        super().__init__(group_id=group_id, redis_url=redis_url())
        self.keyspace = keyspace
        self.recent = RecentTrades(capacity=65_536)
        self._reported_evictions = 0
        self._decisions: Counter[tuple[str, str]] = Counter()
        self._pending: dict[tuple[str, str], Snapshot] = {}

        # Give Prometheus a baseline before the first conflict or eviction.
        for exchange in METRIC_EXCHANGES | {"unknown"}:
            snapshot_trades_total.labels(group_id, exchange, "conflict")
        snapshot_dedup_entries.labels(group_id).set(0)
        snapshot_dedup_evictions_total.labels(group_id)

    @abstractmethod
    def snapshot(self, trade: Trade) -> Snapshot:
        """Apply a new trade. A missing value removes a previously warmed field."""

    async def process_trade(self, trade: Trade) -> None:
        result = self.recent.observe(trade)
        self._decisions[self.exchange_label(trade.exchange), result] += 1
        if result == "new":
            self._pending[trade.exchange, trade.product_id] = self.snapshot(trade)

    def _report_decisions(self) -> None:
        for (exchange, result), count in self._decisions.items():
            series(snapshot_trades_total, self.group_id, exchange, result).inc(count)
        self._decisions.clear()
        series(snapshot_dedup_entries, self.group_id).set(len(self.recent))
        series(snapshot_dedup_evictions_total, self.group_id).inc(self.recent.evictions - self._reported_evictions)
        self._reported_evictions = self.recent.evictions

    async def on_batch_end(self) -> None:
        if self._decisions:
            self._report_decisions()
        if not self._pending:
            return
        values, missing = {}, []
        writes = Counter()
        for (exchange, product), snapshot in self._pending.items():
            market = f"{self.keyspace}:{exchange}:{product}:"
            before = len(values)
            for name, value in snapshot.items():
                if value is None:
                    missing.append(market + name)
                else:
                    values[market + name] = value
            writes[exchange] += len(values) - before
        if values or missing:
            with series(snapshot_write_duration_seconds, self.group_id).time():
                await self.publish_to_redis(values, missing)
        self._pending.clear()
        for exchange, count in writes.items():
            series(redis_writes_total, self.group_id, self.exchange_label(exchange), self.keyspace).inc(count)

    async def publish_to_redis(self, values: dict[str, float], missing: list[str]) -> None:
        self._check_assignment()
        if not missing:
            await self.redis.mset(values)
            return
        # Clear stale indicators in the same transaction that replaces the other fields.
        async with self.redis.pipeline(transaction=True) as pipe:
            if values:
                pipe.mset(values)
            pipe.delete(*missing)
            self._check_assignment()  # Entering the pipeline may have yielded.
            await pipe.execute()

    def on_revoke(self) -> None:
        self._pending.clear()
        self._decisions.clear()
        self.recent.clear()
        self._reported_evictions = self.recent.evictions
        series(snapshot_dedup_entries, self.group_id).set(0)
