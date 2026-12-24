import asyncio
from collections import defaultdict
from datetime import datetime, timedelta, timezone

from aiokafka import TopicPartition

from services.consumer.base_consumer import BaseConsumer, record_time
from services.consumer.metrics import candle_flushes_total, candle_trades_total
from services.database.database import Database
from services.market_data.candles import CandleAggregator, minute_bucket
from services.market_data.models import Trade
from services.utils import retry_policy


class TickerConsumer(BaseConsumer):
    """Build one-minute candles. A minute's Kafka offset is released only once its row is stored."""

    def __init__(
        self,
        db: Database | None = None,
        flush_grace_period: timedelta = timedelta(seconds=5),
        *,
        group_id: str = "candle_builder",
    ) -> None:
        super().__init__(group_id=group_id)
        self.db = db or Database()
        # Partitions replay independently, so each one has its own clock.
        self._engines = defaultdict(lambda: CandleAggregator(flush_grace_period))
        self._sealed: list[tuple[TopicPartition, dict[str, object]]] = []  # Waiting to be stored.

    def _seal(self, partition: TopicPartition, now: datetime) -> None:
        self._sealed.extend((partition, row) for row in self._engines[partition].flush_ready(now))

    async def process_trade(self, trade: Trade) -> None:
        partition = self.current_partition
        # Seal in partition order, before the next trade can change a closed
        # candle. Poll boundaries control I/O only during a backlog.
        # A venue whose clock runs ahead must not close the minute for the others.
        self._seal(partition, min(trade.time, record_time(self._record.timestamp)))
        result = self._engines[partition].add_trade(trade)
        candle_trades_total.labels(result=result).inc()
        if result == "accepted":
            self.defer_until_durable((partition, trade.exchange, trade.product_id, minute_bucket(trade.time)))

    async def on_batch_end(self) -> None:
        await self._seal_quiet_minutes()
        if self._sealed:
            await self._store_sealed()

    async def _seal_quiet_minutes(self) -> None:
        """Close minutes by wall clock once every trade Kafka held at that time is processed.

        Read the clock before asking Kafka. A trade missing from the answer then
        reached Kafka after the deadline, so it really is late. consumer.highwater()
        would not do: it repeats the last fetch, which can predate a stall.
        """
        now = datetime.now(timezone.utc)
        due = [partition for partition, engine in self._engines.items() if engine.can_seal(now)]
        if not due:
            return
        ends = await self.consumer.end_offsets(due)
        for partition in due:
            if self._offsets.processed[partition] >= ends[partition]:
                self._seal(partition, now)

    async def _store_sealed(self) -> None:
        # Keep psycopg and retry sleeps off the shared consumer event loop.
        write = asyncio.create_task(asyncio.to_thread(self._insert_sealed))
        try:
            await asyncio.shield(write)
        except asyncio.CancelledError:
            await write  # Finish before disconnecting. Uncommitted offsets replay safely.
            raise
        for partition, candle in self._sealed:
            self.mark_durable((partition, candle["exchange"], candle["product_id"], candle["timestamp"]))
        candle_flushes_total.inc(len(self._sealed))
        self._sealed.clear()

    @retry_policy
    def _insert_sealed(self) -> None:
        # Every try sends the whole batch, because a failover can lose rows that
        # the old server acknowledged. Rows already stored stay unchanged.
        for _, candle in self._sealed:
            self.db.insert_candle(candle)

    def on_revoke(self) -> None:
        self._engines.clear()
        self._sealed.clear()

    async def on_stop(self) -> None:
        # Unfinished minutes keep their Kafka offsets pinned for replay.
        self.db.disconnect()


async def main() -> None:
    await TickerConsumer().run()


if __name__ == "__main__":
    asyncio.run(main())
