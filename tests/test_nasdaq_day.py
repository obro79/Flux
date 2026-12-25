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


def adapter(day, mine, together, **plan):
    plan = {"live": False, "shift_ns": SHIFT, "begin_ns": 0, "last_minute": 572} | plan
    return nasdaq.Nasdaq("127.0.0.1:1", day, plan, mine, together)


def test_what_is_sent_makes_the_same_candles_as_the_separate_calculation(tmp_path):
    day = nasdaq.Day(made_up_day(tmp_path / "day"))
    sender = adapter(day, [], None)
    engine = CandleAggregator()
    for message in day.messages():
        sent = sender.build(*message)
        assert len({trade.time for trade in sent.events[0].trades}) == 1
        for trade in sent.events[0].trades:
            assert engine.add_trade(trade) == "accepted"
    stored = [tuple(row.values()) for row in engine.flush_all()]
    expected = day.candles(SHIFT)
    assert load.compare(expected, iter(stored)) == {"expected": 4, "stored": 4, "correct": 4} | dict.fromkeys(
        ("missing", "twice", "unexpected", "wrong"), 0
    )
    # The first and last trade follow the exchange's order, also at the same microsecond.
    first = expected["nasdaq", "FAKE", nasdaq.moment(SHIFT + OPEN)]
    assert first[:6] == (10.0, 12.0001, 9.0, 12.0001, 50.0, 3)
    assert day.last_values()["crypto:nasdaq:OTHER.A:last_size"] == 4
    assert day.last_values()["indicator:nasdaq:FAKE:sma_5"] == pytest.approx((10 + 9 + 12.0001 + 11) / 4)


def test_connections_wait_for_each_other_at_the_end_of_a_minute(tmp_path):
    day = nasdaq.Day(made_up_day(tmp_path / "day"))
    messages = list(day.messages())
    sent = []

    async def play():
        together = asyncio.Barrier(2)
        connections = [
            adapter(day, [message for message in messages if message[2] == stock], together) for stock in (7, 8)
        ]

        async def drain(connection, pause):
            connection.producer = AsyncMock()
            async for _, message in connection.messages():
                await asyncio.sleep(pause)
                sent.append(message.timestamp)

        tasks = [
            asyncio.create_task(drain(connection, pause))
            for connection, pause in zip(connections, (0, 0.05), strict=True)
        ]
        async with asyncio.timeout(5):
            await asyncio.gather(*(connection.done.wait() for connection in connections))
        for task in tasks:
            task.cancel()
        assert connections[0].producer.flush.await_count == 572

    asyncio.run(play())
    assert len(sent) == 5
    assert sent == sorted(sent)


def test_times_of_day():
    args = nasdaq.parse(["replay", "x", "--live", "--from", "9:25", "--to", "09:35"])
    assert args.window == (33_900, 34_500)


@pytest.mark.skipif(not os.getenv("FLUX_TEST_NATIVE"), reason="FLUX_TEST_NATIVE=1 needs Kafka, PostgreSQL and Redis")
def test_a_made_up_day_through_the_real_pipeline(tmp_path, capsys):
    path = made_up_day(tmp_path / "day")
    options = ["--partitions", "2", "--workers", "2", "--connections", "2", "--native-folder", str(tmp_path)]
    assert nasdaq.main(["replay", str(path), "--drain", "60", *options]) == 0
    result = json.loads(capsys.readouterr().out)
    assert result["candles"]["correct"] == result["candles"]["expected"] == 4
    assert result["final_redis_values"] == {"expected": 6, "correct": 6}
    assert [entry.name for entry in tmp_path.iterdir()] == ["day"]
