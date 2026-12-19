import asyncio

from services.consumer.snapshot_consumer import Snapshot, SnapshotConsumer
from services.market_data.models import Trade


class RawConsumer(SnapshotConsumer):
    def __init__(self, *, group_id: str = "raw_consumer") -> None:
        super().__init__(group_id=group_id, keyspace="crypto")

    def snapshot(self, trade: Trade) -> Snapshot:
        return {"price": trade.price, "last_size": trade.size}


async def main() -> None:
    await RawConsumer().run()


if __name__ == "__main__":
    asyncio.run(main())
