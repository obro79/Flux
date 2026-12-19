import asyncio
from datetime import datetime, timedelta, timezone

from aiokafka import TopicPartition

from services.consumer.base_consumer import BaseConsumer
from services.consumer.metrics import candle_flushes_total, candle_trades_total
from services.database.database import Database
from services.market_data.candles import CandleAggregator, minute_bucket
from services.market_data.models import Trade
from services.utils import retry_policy

__all__ = ["CandleAggregator", "TickerConsumer", "minute_bucket"]


type Partition = TopicPartition | None


class TickerConsumer(BaseConsumer):
    def __init__(
        self,
        db: Database | None = None,
        flush_grace_period: timedelta = timedelta(seconds=5),
        *,
        group_id: str = "candle_builder",
    ) -> None:
        super().__init__(group_id=group_id)
        self.aggregator = CandleAggregator(grace_period=flush_grace_period)
        self.db = db or Database()
        # The default engine supports direct, non-Kafka callers.
        self._engines: dict[Partition, CandleAggregator] = {None: self.aggregator}
        self._active: set[Partition] = set()
        self._written = 0
        self._pending: list[tuple[Partition, dict[str, object]]] = []

    @retry_policy
    def _persist_pending(self) -> None:
        # Resume at the first unconfirmed write. Keep every offset pinned
        # until the entire batch is durable.
        while self._written < len(self._pending):
            _, candle = self._pending[self._written]
            self.db.insert_candle(candle)
            self._written += 1

    def _acknowledge(self) -> None:
        for partition, candle in self._pending:
            self.mark_durable((partition, candle["exchange"], candle["product_id"], candle["timestamp"]))
        candle_flushes_total.inc(len(self._pending))
        self._pending.clear()
        self._written = 0

    def flush_ready_candles(self, now: datetime | None = None) -> None:
        """Synchronous entry point for explicitly clocked callers."""
        for partition, engine in self._engines.items():
            self._pending.extend((partition, row) for row in engine.flush_ready(now))
        self._persist_pending()
        self._acknowledge()

    async def process_trade(self, trade: Trade) -> None:
        partition = getattr(self, "current_partition", None)
        if partition not in self._engines:
            self._engines[partition] = CandleAggregator(self.aggregator.grace_period)
        self._active.add(partition)
        engine = self._engines[partition]
        # Seal in partition order, before the next trade can change a closed
        # candle. Poll boundaries control I/O only during a backlog.
        for row in engine.flush_ready(trade.time):
            self._pending.append((partition, row))
        result = engine.add_trade(trade)
        candle_trades_total.labels(result=result).inc()
        if result == "accepted":
            self.defer_until_durable((partition, trade.exchange, trade.product_id, minute_bucket(trade.time)))

    async def on_batch_end(self) -> None:
        if self.caught_up():
            now = datetime.now(timezone.utc)
            # An idle poll before the first record cannot seal historical data.
            for partition in self._active:
                for row in self._engines[partition].flush_ready(now):
                    self._pending.append((partition, row))
        if self._pending:
            # Keep psycopg and retry sleeps off the shared consumer event loop.
            write = asyncio.create_task(asyncio.to_thread(self._persist_pending))
            try:
                await asyncio.shield(write)
            except asyncio.CancelledError:
                await write  # Finish before disconnecting. Uncommitted offsets replay safely.
                raise
            self._acknowledge()

    def on_revoke(self) -> None:
        self.aggregator = CandleAggregator(grace_period=self.aggregator.grace_period)
        self._engines = {None: self.aggregator}
        self._active.clear()
        self._pending.clear()
        self._written = 0

    async def on_stop(self) -> None:
        # Unfinished minutes keep their Kafka offsets pinned for replay.
        self.db.disconnect()


async def main() -> None:
    await TickerConsumer().run()


if __name__ == "__main__":
    asyncio.run(main())
