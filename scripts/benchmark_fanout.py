"""Run with python -m scripts.benchmark_fanout. Measures reads, not network throughput."""

import asyncio
import json
from contextlib import AsyncExitStack

from services.api.fanout import MarketFanout


class CountingRedis:
    def __init__(self):
        self.reads = 0
        self.tick = asyncio.Event()

    async def mget(self, keys):
        self.reads += 1
        self.tick.set()
        return [str(self.reads)] * len(keys)


async def measure(clients: int, ticks: int = 100) -> int:
    """Drain all but one subscriber each tick. Leave the last client stalled."""
    redis = CountingRedis()
    hub = MarketFanout(redis, interval=0)
    async with AsyncExitStack() as stack:
        stack.push_async_callback(hub.aclose)
        queues = [
            await stack.enter_async_context(hub.subscribe("coinbase", "BTC-USD", indicators_only=bool(i % 2)))
            for i in range(clients)
        ]
        for tick in range(1, ticks + 1):
            # The fake completes inline. The poller's sleep(0) yields after dispatch.
            await redis.tick.wait()
            redis.tick.clear()
            for queue in queues[:-1]:
                assert json.loads(queue.get_nowait())["sma_5"] == tick
        assert queues[-1].qsize() == 1
        assert json.loads(queues[-1].get_nowait())["sma_5"] == ticks
        assert redis.reads == ticks
    return redis.reads


async def main():
    for clients in (1, 100, 1000):
        reads = await measure(clients)
        print(f"{clients:4} simulated subscriptions, 100 ticks, {reads} MGETs, stalled queue retained latest only")


if __name__ == "__main__":
    asyncio.run(main())
