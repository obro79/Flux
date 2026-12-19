import asyncio
import json
from types import SimpleNamespace

import pytest
from fastapi import WebSocket

from scripts.benchmark_fanout import measure
from services.api.fanout import MarketFanout
from services.api.routes.crypto import stream_product_data
from services.api.routes.indicators import stream_product_indicators
from services.market_data.indicator_catalog import INDICATORS


class Redis:
    def __init__(self):
        self.calls = []
        self.started = asyncio.Event()
        self.block = False
        self.error = None

    async def mget(self, keys):
        self.calls.append(keys)
        self.started.set()
        if self.block:
            await asyncio.Future()
        if self.error:
            raise self.error
        return [b"100.5", b"1", b"42"] + [None] * (len(keys) - 3)


def test_shared_reads_and_slow_subscriber():
    async def run():
        async with asyncio.timeout(5):
            assert await measure(1000, 30) == 30

    asyncio.run(run())


def test_market_isolation_and_shutdown():
    async def run():
        redis = Redis()
        hub = MarketFanout(redis, interval=60)
        async with (
            asyncio.timeout(2),
            hub.subscribe("coinbase", "BTC-USD", indicators_only=False) as raw,
            hub.subscribe("coinbase", "BTC-USD", indicators_only=True) as indicators,
            hub.subscribe("kraken", "BTC-USD", indicators_only=True) as other,
        ):
            assert json.loads(await raw.get()) == {"price": 100.5, "last_size": 1, "sma_5": 42}
            assert json.loads(await indicators.get()) == json.loads(await other.get()) == {"sma_5": 42}
            assert len(redis.calls) == 2
            for keys, exchange in zip(redis.calls, ("coinbase", "kraken"), strict=True):
                assert keys == [
                    f"crypto:{exchange}:BTC-USD:price",
                    f"crypto:{exchange}:BTC-USD:last_size",
                    *(f"indicator:{exchange}:BTC-USD:{name}" for name in INDICATORS),
                ]
            await hub.aclose()
            assert await raw.get() == await indicators.get() == await other.get() == 1001
        assert not hub._markets
        assert asyncio.all_tasks() == {asyncio.current_task()}

    asyncio.run(run())


def test_failed_poll_releases_market_for_reconnect():
    async def run():
        redis = Redis()
        redis.error = ConnectionError()
        hub = MarketFanout(redis)
        async with asyncio.timeout(2), hub.subscribe("demo", "ETH-USD", indicators_only=False) as old:
            assert await old.get() == 1011
            redis.error = None
            async with hub.subscribe("demo", "ETH-USD", indicators_only=False) as new:
                assert json.loads(await new.get())["price"] == 100.5
        assert not hub._markets

    asyncio.run(run())


@pytest.mark.parametrize(
    ("route", "query", "product", "expected"),
    [
        (stream_product_data, b"", "BTC-USD", {"price": 100.5, "last_size": 1, "sma_5": 42}),
        (stream_product_indicators, b"exchange=demo", "BTC-USD", {"sma_5": 42}),
        (stream_product_indicators, b"exchange=bitfinex", "DOGE-USD", {"sma_5": 42}),
        (stream_product_data, b"exchange=*", "BTC-USD", 1008),
        (stream_product_indicators, b"", "*", 1008),
        (stream_product_data, b"", "ETH-USD", "blocked"),
        (stream_product_data, b"", "SOL-USD", 1011),
    ],
)
def test_websocket_lifecycle(route, query, product, expected, monkeypatch):
    monkeypatch.delenv("SUPPORTED_PRODUCTS", raising=False)
    monkeypatch.setenv("SUPPORTED_EXCHANGES", "coinbase,demo,bitfinex")

    async def run():
        redis = Redis()
        redis.block = expected == "blocked"
        if expected == 1011:
            redis.error = ConnectionError()
        hub = MarketFanout(redis)
        app = SimpleNamespace(state=SimpleNamespace(fanout=hub))
        incoming, outgoing = asyncio.Queue(), asyncio.Queue()
        socket = WebSocket({"type": "websocket", "app": app, "query_string": query}, incoming.get, outgoing.put)
        async with asyncio.timeout(2):
            await incoming.put({"type": "websocket.connect"})
            task = asyncio.create_task(route(socket, product))
            assert (await outgoing.get())["type"] == "websocket.accept"
            if isinstance(expected, int):
                assert (await outgoing.get())["code"] == expected
                if expected == 1008:
                    assert redis.calls == []
            else:
                await redis.started.wait()
                if not redis.block:
                    assert json.loads((await outgoing.get())["text"]) == expected
                await incoming.put({"type": "websocket.disconnect", "code": 1000})
            await task
            assert not hub._markets
            assert asyncio.all_tasks() == {asyncio.current_task()}

    asyncio.run(run())


def test_both_routes_expose_the_complete_warmed_catalog_in_one_read():
    async def run():
        redis = Redis()
        snapshot = {name: float(i) for i, name in enumerate(INDICATORS)}

        async def warmed(keys):
            redis.calls.append(keys)
            return [100, 1, *snapshot.values()]

        redis.mget = warmed
        hub = MarketFanout(redis, interval=60)
        async with (
            asyncio.timeout(2),
            hub.subscribe("coinbase", "BTC-USD", indicators_only=False) as full,
            hub.subscribe("coinbase", "BTC-USD", indicators_only=True) as indicators,
        ):
            assert json.loads(await full.get()) == {"price": 100, "last_size": 1, **snapshot}
            assert json.loads(await indicators.get()) == snapshot
            assert len(redis.calls) == 1

    asyncio.run(run())


def test_disconnect_and_snapshot_ready_in_same_turn(monkeypatch):
    monkeypatch.setenv("SUPPORTED_PRODUCTS", "BTC-USD")
    monkeypatch.setenv("SUPPORTED_EXCHANGES", "coinbase")

    async def run():
        hub = MarketFanout(Redis())
        app = SimpleNamespace(state=SimpleNamespace(fanout=hub))
        incoming, outgoing = asyncio.Queue(), asyncio.Queue()
        socket = WebSocket({"type": "websocket", "app": app, "query_string": b""}, incoming.get, outgoing.put)
        # Poller, receiver and sender all run before the parent resumes. The
        # transport must not receive any send after disconnect was consumed.
        incoming.put_nowait({"type": "websocket.connect"})
        incoming.put_nowait({"type": "websocket.disconnect", "code": 1000})
        async with asyncio.timeout(2):
            await stream_product_data(socket, "BTC-USD")
        assert len(hub.redis.calls) == 1
        assert outgoing.get_nowait()["type"] == "websocket.accept"
        assert outgoing.empty()
        assert not hub._markets

    asyncio.run(run())


def test_unrelated_send_error_propagates(monkeypatch):
    monkeypatch.setenv("SUPPORTED_PRODUCTS", "BTC-USD")
    monkeypatch.setenv("SUPPORTED_EXCHANGES", "coinbase")

    async def run():
        hub = MarketFanout(Redis())
        app = SimpleNamespace(state=SimpleNamespace(fanout=hub))
        incoming = asyncio.Queue()

        async def send(message):
            if message["type"] == "websocket.send":
                raise RuntimeError("broken sender")

        socket = WebSocket({"type": "websocket", "app": app, "query_string": b""}, incoming.get, send)
        incoming.put_nowait({"type": "websocket.connect"})
        with pytest.raises(RuntimeError, match="broken sender"):
            await stream_product_data(socket, "BTC-USD")
        assert not hub._markets

    asyncio.run(run())
