"""The reader and the replay on a made-up day. No line of real market data is in this repository."""

import asyncio
import io
import json
import os
import struct
from unittest.mock import AsyncMock

import pytest

from scripts import load_test as load
from scripts import nasdaq_day as nasdaq
from services.market_data.candles import CandleAggregator

OPEN = 34_200 * 10**9  # 9:30 in nanoseconds since midnight
SHIFT = 26_000_000 * 60 * 10**9  # Whole minutes


class Feed:
    """Write messages with the offsets of the format's document, not with the reader's own formats."""

    def __init__(self):
        self.data = b""
        self.ns = OPEN

    def send(self, kind, body, stock=7, ns=None):
        self.ns = self.ns + 1000 if ns is None else ns
        message = kind + struct.pack(">HH", stock, 0) + self.ns.to_bytes(6) + body
        self.data += struct.pack(">H", len(message)) + message
        return self

    def add(self, order, side, shares, price, kind=b"A", **options):
        body = struct.pack(">Qc I8s I", order, side, shares, b"FAKE    ", price)
        return self.send(kind, body + b"FIRM" * (kind == b"F"), **options)

    def executed(self, order, shares, match, **options):
        return self.send(b"E", struct.pack(">QIQ", order, shares, match), **options)

    def executed_at(self, order, shares, match, printable, price):
        return self.send(b"C", struct.pack(">QIQcI", order, shares, match, printable, price))

    def hidden(self, shares, price, match, **options):
        return self.send(b"P", struct.pack(">QcI8sIQ", 0, b"B", shares, b"FAKE    ", price, match), **options)

    def cross(self, shares, price, match, **options):
        return self.send(b"Q", struct.pack(">Q8sIQc", shares, b"FAKE    ", price, match, b"O"), **options)

    def stock(self, number, name):
        body = name.ljust(8).encode() + b"QN" + struct.pack(">I", 100) + b"NCZ PN 1N" + bytes(4) + b"N"
        return self.send(b"R", body, stock=number)


def rows(feed):
    trades, stocks, counts = nasdaq.extract(io.BytesIO(feed.data))
    found = [(match, shares, price, kind, side) for match, _, shares, price, _, kind, side in read(trades)]
    return found, stocks, counts


def read(trades):
    return list(nasdaq.TRADE.iter_unpack(trades))


def test_message_lengths_are_those_of_the_document():
    for feed, length in (
        (Feed().add(1, b"B", 1, 1), 36),
        (Feed().add(1, b"B", 1, 1, kind=b"F"), 40),
        (Feed().executed(1, 1, 1), 31),
        (Feed().executed_at(1, 1, 1, b"Y", 1), 36),
        (Feed().hidden(1, 1, 1), 44),
        (Feed().cross(1, 1, 1), 40),
        (Feed().stock(1, "FAKE"), 39),
    ):
        assert struct.unpack(">H", feed.data[:2]) == (length,) == (len(feed.data) - 2,)


@pytest.mark.parametrize("chunk", [5, 64, 1 << 20])
def test_every_kind_of_trade_gets_its_price_wherever_the_file_is_cut(monkeypatch, chunk):
    monkeypatch.setattr(nasdaq, "CHUNK", chunk)
    feed = Feed().stock(7, "FAKE")
    feed.add(1, b"B", 100, 50_000).add(2, b"S", 100, 51_000, kind=b"F")
    feed.executed(1, 40, 11).executed(1, 60, 12)  # The second uses the order up.
    feed.executed_at(2, 10, 13, b"Y", 50_500).executed_at(2, 10, 14, b"N", 50_600)
    feed.send(b"X", struct.pack(">QI", 2, 30))
    feed.send(b"U", struct.pack(">QQII", 2, 3, 70, 52_000)).executed(3, 70, 15)
    feed.add(4, b"B", 5, 1).send(b"D", struct.pack(">Q", 4))
    feed.hidden(20, 50_700, 16).cross(5_000_000_000, 50_800, 17).cross(0, 0, 18).hidden(1, 1, 19)
    feed.send(b"B", struct.pack(">Q", 19))
    found, stocks, counts = rows(feed)
    assert found == [
        (11, 40, 50_000, b"E", b"B"),
        (12, 60, 50_000, b"E", b"B"),
        (13, 10, 50_500, b"C", b"S"),
        (15, 70, 52_000, b"E", b"S"),
        (16, 20, 50_700, b"P", b"B"),
        (17, 5_000_000_000, 50_800, b"Q", b" "),
    ]
    assert stocks == {7: "FAKE"}
    assert (counts["not_printable"], counts["empty_crosses"], counts["broken"]) == (1, 1, 1)
    assert (counts["orders_left"], counts.get("unknown_order", 0), counts["more_than_the_order_had"]) == (0, 0, 0)
    assert counts["messages"] == sum(counts["by_type"].values()) == 17


def test_unknown_orders_and_a_cut_file_are_noticed():
    found, _, counts = rows(Feed().executed(9, 1, 1).add(1, b"B", 5, 1).executed(1, 6, 2))
    assert (counts["unknown_order"], counts["more_than_the_order_had"]) == (1, 1)
    assert [row[0] for row in found] == [2]
    with pytest.raises(ValueError, match="middle"):
        nasdaq.extract(io.BytesIO(Feed().hidden(1, 1, 1).data[:-1]))


def made_up_day(path):
    """Two stocks over three minutes. Match 9 and 10 share a time, and as text "10" is before "9"."""
    feed = Feed().stock(7, "FAKE").stock(8, "OTHER.A")
    second = 10**9
    feed.hidden(10, 100_000, 8, ns=OPEN + 59 * second).hidden(10, 90_000, 9, ns=OPEN + 59 * second + 5)
    feed.hidden(30, 120_001, 10, ns=OPEN + 59 * second + 5).hidden(1, 70_000, 11, stock=8, ns=OPEN + 59 * second + 5)
    feed.cross(7, 110_000, 12, ns=OPEN + 60 * second).hidden(4, 60_000, 13, stock=8, ns=OPEN + 150 * second)
    trades, stocks, counts = nasdaq.extract(io.BytesIO(feed.data))
    nasdaq.save(path, trades, stocks, counts)
    return path


def test_the_trades_file_stays_out_of_the_repository():
    with pytest.raises(ValueError, match="outside"):
        nasdaq.save(nasdaq.ROOT / "docs" / "day.trades", b"", {}, {})


def test_a_part_of_the_day_and_its_messages(tmp_path):
    path = made_up_day(tmp_path / "day")
    day = nasdaq.Day(path)
    seconds = OPEN // 10**9
    assert [(first, last, stock) for first, last, stock, _ in day.messages()] == [
        (0, 1, 7),
        (1, 3, 7),
        (3, 4, 8),
        (4, 5, 7),
        (5, 6, 8),
    ]
    part = nasdaq.Day(path, seconds + 60, seconds + 120)
    assert [row[0] for row in read(part.trades)] == [12]
    assert part.stocks == {7: "FAKE", 8: "OTHER.A"}
    assert list(nasdaq.Day(path, 0, 60).messages()) == []


def through_the_adapter(day):
    """What the publisher makes of the frames of the exchange, over a real local WebSocket."""
    received = []

    class Collected(nasdaq.Nasdaq):
        async def run(self):
            async for _, message in self.messages():
                received.append(message)

    async def play():
        read, write = os.pipe()
        output = io.StringIO()
        with os.fdopen(read) as orders, os.fdopen(write, "w") as parent, pytest.MonkeyPatch.context() as patch:
            patch.setattr(nasdaq.sys, "stdin", orders)
            patch.setattr(nasdaq.sys, "stdout", output)
            plan = {"trades": str(day.path), "window": (0, 86_400), "connections": day.connections, "live": False}
            plan["speed"] = 1
            server = asyncio.create_task(nasdaq.feed(plan))
            parent.write(f"{SHIFT}\n")
            parent.flush()
            while not output.getvalue():
                await asyncio.sleep(0.01)
            plan |= json.loads(output.getvalue()) | {"minutes": (0, 0)}
            assert sum(plan["messages"]) == len(list(day.messages()))
            readers = [
                asyncio.create_task(Collected("127.0.0.1:1", number, plan, None).run())
                for number in range(day.connections)
            ]
            async with asyncio.timeout(10):
                while len(received) < sum(plan["messages"]):
                    await asyncio.sleep(0.01)
            for task in (*readers, server):
                task.cancel()
            await asyncio.wait([*readers, server])

    asyncio.run(play())
    return received


def test_what_is_sent_makes_the_same_candles_as_the_separate_calculation(tmp_path):
    day = nasdaq.Day(made_up_day(tmp_path / "day"), connections=2)
    engine = CandleAggregator()
    for message in through_the_adapter(day):
        for trade in message.events[0].trades:
            assert engine.add_trade(trade) == "accepted"
    expected = day.candles(SHIFT)
    stored = [tuple(row.values()) for row in engine.flush_all()]
    result = load.compare(expected, iter(stored))
    assert result == dict.fromkeys(result, 0) | {"expected": 4, "stored": 4, "correct": 4}
    # The first and last trade follow the exchange's order, also at the same microsecond.
    first = expected["nasdaq-1", "FAKE", nasdaq.moment(SHIFT + OPEN)]
    assert first[:6] == (10.0, 12.0001, 9.0, 12.0001, 50.0, 3)
    assert day.last_values()["crypto:nasdaq-0:OTHER.A:last_size"] == 4
    assert day.last_values()["indicator:nasdaq-1:FAKE:sma_5"] == pytest.approx((10 + 9 + 12.0001 + 11) / 4)


def test_connections_wait_for_each_other_at_the_end_of_a_minute():
    sent = []

    class Producer:
        def __init__(self, pause):
            self.pause, self.flush = pause, AsyncMock()

        async def partitions_for(self, topic):
            return {0, 1}

        async def send(self, topic, value, *, timestamp_ms, **_):
            await asyncio.sleep(self.pause)
            sent.append((timestamp_ms, json.loads(value)))
            confirmation = asyncio.get_running_loop().create_future()
            confirmation.set_result(None)
            return confirmation

    async def play():
        # The first has a trade in each of three minutes, the second is slow and only has one in the first.
        minutes = {0: (0, 1, 2), 1: (0,)}
        plan = {"live": False, "port": 1, "messages": [3, 1], "minutes": (0, 2)}
        together = asyncio.Barrier(2)

        async def run(number, pause):
            connection, producer = nasdaq.Nasdaq("127.0.0.1:1", number, plan, together), Producer(pause)
            for minute in minutes[number]:
                trade = {"stock": "FAKE", "time": minute * nasdaq.MINUTE + number, "trades": [(1, 1, 1, "BUY")]}
                await connection.publish(producer, connection.normalize(trade))
            await connection.done.wait()

        async with asyncio.timeout(5):
            await asyncio.gather(run(0, 0), run(1, 0.1))

    asyncio.run(play())
    trades = [record["timestamp"] for _, record in sent if record["channel"] == "market_trades"]
    assert len(trades) == 4
    assert trades == sorted(trades)
    # After each minute both say so to both partitions, and at last that all of it is over.
    for exchange in ("nasdaq-0", "nasdaq-1"):
        words = [
            (ms // 60_000, r["through"][14:16])
            for ms, r in sent
            if r["channel"] == "watermark" and r["exchange"] == exchange
        ]
        assert words == [(minute, f"0{minute}") for minute in (1, 1, 2, 2, 5, 5)]


def test_a_faster_day_keeps_every_trade_in_fewer_minutes(tmp_path):
    path = made_up_day(tmp_path / "day")
    begin = OPEN // 1_000_000_000
    slow, fast = (nasdaq.Day(path, begin, begin + 600, speed=speed) for speed in (1, 10))
    assert len(fast.trades) == len(slow.trades)
    assert {ns // nasdaq.MINUTE for _, ns, *_ in nasdaq.TRADE.iter_unpack(fast.trades)} == {OPEN // nasdaq.MINUTE}
    assert sum(row[5] for row in fast.candles(0).values()) == sum(row[5] for row in slow.candles(0).values())
    assert fast.last_values() == slow.last_values()
    with pytest.raises(SystemExit):
        nasdaq.parse(["replay", "x", "--speed", "10"])


def test_times_of_day():
    args = nasdaq.parse(["replay", "x", "--live", "--from", "9:25", "--to", "09:35"])
    assert args.window == (33_900, 34_500)


@pytest.mark.skipif(not os.getenv("FLUX_TEST_NATIVE"), reason="FLUX_TEST_NATIVE=1 needs Kafka, PostgreSQL and Redis")
def test_a_made_up_day_through_the_real_pipeline(tmp_path, capsys):
    path = made_up_day(tmp_path / "day")
    options = ["--partitions", "2", "--workers", "2", "--connections", "2", "--native-folder", str(tmp_path)]
    assert nasdaq.main(["replay", str(path), "--drain", "60", *options]) == 0
    result = json.loads(capsys.readouterr().out)
    assert result["candles"]["correct"] == result["candles"]["expected"] == result["candles"]["complete"] == 4
    assert result["final_redis_values"] == {"expected": 6, "correct": 6}
    assert [entry.name for entry in tmp_path.iterdir()] == ["day"]
