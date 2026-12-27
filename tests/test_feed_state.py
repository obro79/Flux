"""What the publisher says about its own feed, against a local exchange and an in-memory topic.

The last test uses a real Kafka.
"""

import asyncio
import json
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from aiokafka import AIOKafkaConsumer, TopicPartition
from aiokafka.admin import AIOKafkaAdminClient, NewTopic
from aiokafka.errors import KafkaError, MessageSizeTooLargeError
from test_load_test import kafka
from websockets.asyncio.server import serve

from services.ingestion import sends as sends_module
from services.ingestion.exchanges import VENUES, base
from services.ingestion.exchanges.bitfinex import BitfinexExchange
from services.ingestion.exchanges.kraken import KrakenExchange
from services.ingestion.sends import Sends
from services.market_data.models import ConnectionLost, MarketTradeMessage, Watermark, parse_record

ACKS = [
    json.dumps({"method": "subscribe", "success": True, "result": {"channel": "trade", "symbol": symbol}})
    for symbol in KrakenExchange.symbol_map
]


def trade(number, symbol="BTC/USD", time="2026-01-01T00:00:00Z"):
    row = dict(symbol=symbol, side="buy", price=100, qty=1, trade_id=number, timestamp=time)
    return json.dumps({"channel": "trade", "type": "update", "data": [row]})


class Topic:
    """One list for all partitions. Nothing is confirmed while `up` is cleared. `refuse` picks what fails for good."""

    def __init__(self):
        self.records = []
        self.partitions = {0}
        self.up = asyncio.Event()
        self.up.set()
        self.refuse = lambda payload: False
        self.waiting = 0
        self.most_waiting = 0

    def producer(self, **_):
        producer = AsyncMock()
        producer.partitions_for.side_effect = lambda _: self.partitions
        sends = set()

        async def send(topic, payload, key, partition=0):
            self.waiting += 1
            self.most_waiting = max(self.most_waiting, self.waiting)
            task = asyncio.create_task(confirm(payload))
            sends.add(task)
            return task

        async def confirm(payload):
            try:
                await self.up.wait()
                if self.refuse(payload):
                    raise MessageSizeTooLargeError("refused")
                self.records.append(parse_record(json.loads(payload)))
            finally:
                self.waiting -= 1

        async def stop():
            await asyncio.gather(*sends, return_exceptions=True)

        producer.send, producer.stop = send, stop
        return producer

    @property
    def ids(self):
        return [r.events[0].trades[0].trade_id for r in self.records if isinstance(r, MarketTradeMessage)]

    def of(self, model):
        return [record for record in self.records if isinstance(record, model)]


async def until(condition, seconds=5):
    async with asyncio.timeout(seconds):
        while not condition():
            await asyncio.sleep(0.005)


@asynccontextmanager
async def running(monkeypatch, handler, venue=None):
    """Run the real adapter against a local WebSocket server."""
    topic = Topic()
    venue = venue or KrakenExchange()
    monkeypatch.setattr(venue, "ensure_topics", AsyncMock())
    monkeypatch.setattr(base, "AIOKafkaProducer", topic.producer)
    monkeypatch.setattr(base, "WATERMARK_SECONDS", 0.02)
    async with serve(handler, "127.0.0.1", 0) as server:
        venue.websocket_url = f"ws://127.0.0.1:{server.sockets[0].getsockname()[1]}"
        adapter = asyncio.create_task(venue.run())
        try:
            yield venue, topic, adapter
        finally:
            topic.up.set()
            adapter.cancel()
            await asyncio.wait([adapter])
    assert adapter.cancelled()


def test_a_quiet_market_gets_watermarks_and_the_start_is_a_gap(monkeypatch):
    async def exchange(socket):
        for ack in ACKS:
            await socket.send(ack)
        await socket.wait_closed()

    async def run():
        started = datetime.now(UTC)
        async with running(monkeypatch, exchange) as (_, topic, _):
            await until(lambda: len(topic.of(Watermark)) >= 3)
        first, *marks = topic.records
        assert isinstance(first, ConnectionLost) and first.start is None
        assert first.end == marks[0].through >= started
        times = [mark.through for mark in marks]
        assert times == sorted(set(times)) and times[-1] <= datetime.now(UTC)

    asyncio.run(run())


def test_a_watermark_waits_for_kafka_to_confirm_what_came_before(monkeypatch):
    more = asyncio.Event()

    async def exchange(socket):
        for ack in ACKS:
            await socket.send(ack)
        await more.wait()
        for number in range(50):
            await socket.send(trade(number))
        await socket.wait_closed()

    async def run():
        async with running(monkeypatch, exchange) as (venue, topic, _):
            await until(lambda: topic.of(Watermark))
            topic.up.clear()
            stopped = datetime.now(UTC)
            more.set()
            await until(lambda: topic.waiting >= 50)
            await asyncio.sleep(0.1)
            assert all(mark.through <= stopped for mark in topic.of(Watermark))
            topic.up.set()
            await until(lambda: topic.of(Watermark)[-1].through > stopped)
            place = next(i for i, r in enumerate(topic.records) if isinstance(r, Watermark) and r.through > stopped)
            assert sum(isinstance(r, MarketTradeMessage) for r in topic.records[:place]) == 50
        assert topic.ids == [str(number) for number in range(50)]

    asyncio.run(run())


def test_no_watermark_passes_trades_that_wait_unread_in_the_socket(monkeypatch):
    """The exchange sends far more than the adapter may have on its way. Every trade says when it was sent."""
    monkeypatch.setattr(base, "Sends", lambda name: Sends(name, limit=5))
    sent_at = {}

    async def exchange(socket):
        for ack in ACKS:
            await socket.send(ack)
        for number in range(3000):
            sent_at[str(number)] = datetime.now(UTC)
            await socket.send(trade(number))
        await socket.wait_closed()

    async def run():
        async with running(monkeypatch, exchange) as (_, topic, _):
            for _ in range(20):  # Kafka stops and starts.
                topic.up.clear()
                await asyncio.sleep(0.02)
                topic.up.set()
                await asyncio.sleep(0.01)
            await until(lambda: len(topic.ids) == 3000, 30)
            finished = datetime.now(UTC)
            await until(lambda: topic.of(Watermark) and topic.of(Watermark)[-1].through > finished)
        assert topic.most_waiting <= 5
        assert topic.ids == [str(number) for number in range(3000)]
        promised = datetime.min.replace(tzinfo=UTC)
        for record in topic.records:
            if isinstance(record, Watermark):
                promised = record.through
            elif isinstance(record, MarketTradeMessage):
                assert sent_at[record.events[0].trades[0].trade_id] >= promised

    asyncio.run(run())


def test_a_lost_connection_is_reported_from_the_last_watermark_to_the_next(monkeypatch):
    connections = []

    async def exchange(socket):
        connections.append(socket)
        for ack in ACKS:
            await socket.send(ack)
        await socket.send(trade(len(connections)))
        await socket.wait_closed()

    async def run():
        async with running(monkeypatch, exchange) as (venue, topic, _):
            await until(lambda: len(topic.of(Watermark)) >= 2)
            last = venue.through
            cut = datetime.now(UTC)
            await connections[0].close()
            await until(lambda: any(mark.through > cut + timedelta(seconds=0.5) for mark in topic.of(Watermark)))
        lost = topic.of(ConnectionLost)[1:]
        assert len(lost) == 2  # At once, and again when the next connection is complete.
        assert lost[0].start == lost[1].start and last <= lost[0].start <= cut + timedelta(seconds=0.1)
        assert lost[0].end < lost[1].end
        after = topic.records[topic.records.index(lost[1]) + 1]
        assert isinstance(after, Watermark) and after.through == lost[1].end
        assert topic.records.index(lost[0]) > topic.records.index(Watermark(exchange="kraken", through=lost[0].start))
        assert topic.ids == ["1", "2"]

    asyncio.run(run())


@pytest.mark.parametrize("hours", [1, -1])
def test_a_clock_that_is_set_while_the_connection_lasts_is_a_gap(monkeypatch, hours):
    """Trades keep their right time. So minutes would close too early, or a word from before would be wrong."""

    class Clock(datetime):
        ahead = timedelta(0)

        @classmethod
        def now(cls, tz=None):
            return datetime.now(tz) + cls.ahead

    async def exchange(socket):
        for ack in ACKS:
            await socket.send(ack)
        await socket.wait_closed()

    async def run():
        monkeypatch.setattr(base, "datetime", Clock)
        async with running(monkeypatch, exchange) as (venue, topic, _):
            await until(lambda: len(topic.of(Watermark)) >= 2)
            assert len(topic.of(ConnectionLost)) == 1
            Clock.ahead = timedelta(hours=hours)
            await until(lambda: len(topic.of(ConnectionLost)) == 2)
            count = len(topic.records)
            await asyncio.sleep(0.2)
            assert len(topic.of(ConnectionLost)) == 2  # Once is enough.
            # A clock that was set back says nothing until it is past its last word.
            assert (len(topic.records) > count) == (hours > 0)
        place = topic.records.index(topic.of(ConnectionLost)[1])
        last, lost = topic.records[place - 1].through, topic.records[place]
        # Minutes that a late trade could still correct are settled too early as well.
        assert lost.start == last - timedelta(minutes=1)
        assert lost.end >= last + max(timedelta(hours=hours), timedelta(0))

    asyncio.run(run())


def test_partitions_added_while_the_connection_lasts_are_a_gap(monkeypatch):
    """Some markets move to another partition. Two workers then each have a part of the minute, and neither knows."""

    async def exchange(socket):
        for ack in ACKS:
            await socket.send(ack)
        await socket.wait_closed()

    async def run():
        async with running(monkeypatch, exchange) as (_, topic, _):
            await until(lambda: len(topic.of(Watermark)) >= 2)
            topic.partitions = {0, 1}
            await until(lambda: len(topic.of(ConnectionLost)) >= 2)
            await asyncio.sleep(0.2)
        # Once is enough for each of the two.
        first, second = topic.of(ConnectionLost)[1:]
        assert first == second
        before = topic.records[topic.records.index(first) - 1]
        assert first.start == before.through - timedelta(minutes=1)

    asyncio.run(run())


@pytest.mark.parametrize(("ahead", "marked"), [(-60, 0), (30, 30), (10**8, 300)])
def test_partitions_added_while_our_clock_is_behind_are_a_gap_up_to_the_newest_trade(monkeypatch, ahead, marked):
    """The minute that is split is one of the exchange's clock. One trade from another year must not mark years."""
    newest = datetime.now(UTC) + timedelta(seconds=ahead)

    async def exchange(socket):
        for ack in ACKS:
            await socket.send(ack)
        await socket.send(trade(1, time=newest.isoformat()))
        await socket.send(trade(2, time=(newest - timedelta(seconds=5)).isoformat()))  # Not in order.
        await socket.wait_closed()

    async def run():
        async with running(monkeypatch, exchange) as (_, topic, _):
            await until(lambda: len(topic.ids) == 2 and topic.of(Watermark))
            topic.partitions = {0, 1}
            await until(lambda: len(topic.of(ConnectionLost)) >= 2)
            seen = len(topic.records)
            await until(lambda: len(topic.records) > seen + 2)
        gap = topic.of(ConnectionLost)[1]
        through = next(mark.through for mark in topic.of(Watermark) if mark.through > gap.start + timedelta(minutes=1))
        if ahead == 30:
            assert gap.end == newest
        else:
            assert gap.end == through + timedelta(seconds=marked)

    asyncio.run(run())


def test_a_refused_trade_ends_the_connection_and_stays_inside_the_reported_gap(monkeypatch, caplog):
    connections = []

    async def exchange(socket):
        connections.append(socket)
        for ack in ACKS:
            await socket.send(ack)
        if len(connections) == 1:
            await asyncio.sleep(0.2)
            await socket.send(trade("bad"))
        await socket.wait_closed()  # Quiet from here: only the failed send can end this connection.

    async def run():
        async with running(monkeypatch, exchange) as (venue, topic, _):
            topic.refuse = lambda payload: b'"bad"' in payload
            await until(lambda: len(connections) == 2)
            await until(lambda: len(topic.of(ConnectionLost)) >= 2)
            start = topic.of(ConnectionLost)[1].start
            await until(lambda: topic.of(Watermark)[-1].through > start)
        place = topic.records.index(topic.of(ConnectionLost)[1])
        # The gap begins at the last watermark that Kafka had confirmed. One more can have been on its way.
        assert all(isinstance(record, Watermark) for record in topic.records[place - 2 : place])
        assert start in [record.through for record in topic.records[place - 2 : place]]
        assert "failed for good" in caplog.text and topic.ids == []

    asyncio.run(run())


def test_the_pause_grows_while_kafka_refuses_everything(monkeypatch, caplog):
    async def exchange(socket):
        for ack in ACKS:
            await socket.send(ack)
        await socket.send(trade(1))
        await socket.wait_closed()

    async def run():
        async with running(monkeypatch, exchange) as (_, topic, _):
            topic.refuse = lambda payload: True
            await until(lambda: "retry in 2s" in caplog.text)

    asyncio.run(run())


def test_a_lost_feed_waits_for_kafka_before_it_connects_again(monkeypatch):
    connections = []

    async def exchange(socket):
        connections.append(socket)
        for ack in ACKS:
            await socket.send(ack)
        if len(connections) == 1:
            for number in range(20):
                await socket.send(trade(number))
            await asyncio.sleep(0.2)
            return
        await socket.send(trade(20))
        await socket.wait_closed()

    async def run():
        async with running(monkeypatch, exchange) as (_, topic, _):
            topic.up.clear()
            await until(lambda: connections and connections[0].close_code is not None)
            await asyncio.sleep(1.5)  # Longer than the first pause.
            assert len(connections) == 1 and topic.waiting == 20
            topic.up.set()
            await until(lambda: len(topic.ids) == 21)
        assert topic.ids == [str(number) for number in range(21)]

    asyncio.run(run())


def test_stopping_waits_for_what_is_on_its_way(monkeypatch):
    async def exchange(socket):
        for number in range(20):
            await socket.send(trade(number))
        await socket.wait_closed()

    async def run():
        async with running(monkeypatch, exchange) as (_, topic, adapter):
            topic.up.clear()
            await until(lambda: topic.waiting >= 20)
            adapter.cancel()
            await asyncio.sleep(0.1)
            assert not adapter.done() and topic.ids == []
            topic.up.set()
            await asyncio.wait([adapter])
        assert topic.ids == [str(number) for number in range(20)]

    asyncio.run(run())


def test_a_market_without_a_confirmed_subscription_is_a_gap_until_it_is_given_up(monkeypatch, caplog):
    monkeypatch.setattr(base, "SUBSCRIBE_SECONDS", 0.3)

    async def exchange(socket):
        for ack in ACKS[1:]:
            await socket.send(ack)
        await socket.wait_closed()

    async def run():
        async with running(monkeypatch, exchange) as (_, topic, _):
            await until(lambda: topic.of(Watermark))
        lost = topic.of(ConnectionLost)
        assert len(lost) > 2 and {record.start for record in lost} == {None}
        assert "never confirmed BTC/USD" in caplog.text

    asyncio.run(run())


def test_a_market_confirmed_after_it_was_given_up_is_a_gap_for_the_minute_it_begins_in(monkeypatch):
    monkeypatch.setattr(base, "SUBSCRIBE_SECONDS", 0.3)
    late = asyncio.Event()
    joined = []

    async def exchange(socket):
        for ack in ACKS[1:]:
            await socket.send(ack)
        await late.wait()
        joined.append(datetime.now(UTC))
        await socket.send(ACKS[0])
        await socket.send(trade(1))
        await socket.wait_closed()

    async def run():
        async with running(monkeypatch, exchange) as (_, topic, _):
            await until(lambda: topic.of(Watermark))
            before = len(topic.of(ConnectionLost))
            late.set()
            await until(lambda: len(topic.of(ConnectionLost)) > before)
            count = len(topic.of(Watermark))
            await until(lambda: len(topic.of(Watermark)) > count + 3)
        [lost] = topic.of(ConnectionLost)[before:]  # Once is enough.
        assert lost.start < joined[0] < lost.end
        # No watermark in between has said that this time is complete.
        place = topic.records.index(lost)
        assert [r.through for r in topic.records[:place] if isinstance(r, Watermark)][-1] == lost.start

    asyncio.run(run())


def test_a_watermark_is_the_time_of_the_ping_and_not_of_its_answer(monkeypatch):
    """A trade can leave the exchange after its answer and before we read the clock again."""

    async def run():
        venue = KrakenExchange()
        answered = []

        async def ping():
            async def answer():
                await asyncio.sleep(0.05)
                answered.append(datetime.now(UTC))

            return answer()

        venue._socket = AsyncMock(ping=ping)
        venue._waiting_for_frame.set()
        asked = datetime.now(UTC)
        through = await venue._received_through()
        assert asked <= through < answered[0] - timedelta(seconds=0.04)

    asyncio.run(run())


def test_the_watermark_metric_moves_only_when_kafka_has_the_watermark(monkeypatch):
    async def exchange(socket):
        for ack in ACKS:
            await socket.send(ack)
        await socket.wait_closed()

    async def run():
        async with running(monkeypatch, exchange) as (venue, topic, _):
            await until(lambda: topic.of(Watermark))
            topic.up.clear()
            await until(lambda: topic.waiting)
            await asyncio.sleep(0.1)
            assert venue.through == topic.of(Watermark)[-1].through
            assert venue.watermark._value.get() == venue.through.timestamp()

    asyncio.run(run())


def test_the_next_producer_starts_only_when_the_old_one_has_ended_every_send(monkeypatch):
    """The old one could otherwise still write its trades between those of the new one."""

    async def run():
        venue, stopped = KrakenExchange(), []
        ending = asyncio.Event()

        async def fail(producer):
            confirmation = asyncio.get_running_loop().create_future()
            asyncio.get_running_loop().call_later(0.1, lambda: (ending.set(), confirmation.set_result(None)))
            await venue.sends.send(AsyncMock(send=AsyncMock(return_value=confirmation)), b"")
            raise KafkaError("refused for good")

        async def stop(producer):
            stopped.append(ending.is_set())
            raise asyncio.CancelledError

        async def quiet(producer):
            await asyncio.Event().wait()

        monkeypatch.setattr(venue, "_publish_feed", fail)
        monkeypatch.setattr(venue, "_publish_state", quiet)
        monkeypatch.setattr(venue, "ensure_topics", AsyncMock())
        monkeypatch.setattr(venue, "_stop", stop)
        monkeypatch.setattr(base, "AIOKafkaProducer", lambda **_: AsyncMock())
        with pytest.raises(asyncio.CancelledError):
            await venue.run()
        assert stopped == [True]

    asyncio.run(run())


def test_the_producer_keeps_the_order_and_has_room_for_all_that_is_unconfirmed(monkeypatch):
    """aiokafka does the work, so check what it is asked for.

    Without idempotence it gives up on a batch after 40 seconds and goes on with the next one.
    """
    settings = {}

    async def run():
        venue = KrakenExchange()
        monkeypatch.setattr(venue, "ensure_topics", AsyncMock())
        monkeypatch.setattr(venue, "_publish_connection", AsyncMock(side_effect=asyncio.CancelledError))
        monkeypatch.setattr(base, "AIOKafkaProducer", lambda **given: settings.update(given) or AsyncMock())
        with pytest.raises(asyncio.CancelledError):
            await venue.run()

    asyncio.run(run())
    assert settings["enable_idempotence"] is True
    # docs/EXCHANGES.md promises this limit. A trade of the four exchanges takes about 250 bytes.
    assert Sends("kraken").limit == 1000
    assert settings["max_batch_size"] >= 1000 * 400


def test_a_dead_connection_is_not_a_quiet_market(monkeypatch):
    async def exchange(socket):
        for ack in ACKS:
            await socket.send(ack)
        await silent.wait()
        socket.transport.pause_reading()  # The exchange no longer hears the pings.
        await over.wait()
        socket.transport.resume_reading()
        await socket.wait_closed()

    silent, over = asyncio.Event(), asyncio.Event()

    async def run():
        async with running(monkeypatch, exchange) as (venue, topic, adapter):
            await until(lambda: topic.of(Watermark))
            silent.set()
            await asyncio.sleep(0.1)
            count = len(topic.of(Watermark))
            await asyncio.sleep(0.3)
            assert len(topic.of(Watermark)) == count
            over.set()

    asyncio.run(run())


def test_bitfinex_maintenance_is_a_gap(monkeypatch):
    maintenance = asyncio.Event()

    async def exchange(socket):
        for number, symbol in enumerate(BitfinexExchange.products):
            await socket.send(
                json.dumps({"event": "subscribed", "channel": "trades", "symbol": symbol, "chanId": number})
            )
        await maintenance.wait()
        await socket.send('{"event":"info","code":20060}')
        await socket.wait_closed()

    async def run():
        async with running(monkeypatch, exchange, BitfinexExchange()) as (venue, topic, _):
            await until(lambda: topic.of(Watermark))
            maintenance.set()
            await until(lambda: len(topic.of(ConnectionLost)) >= 4)
            assert {record.start for record in topic.of(ConnectionLost)[1:]} == {venue.through}
            assert isinstance(topic.records[-1], ConnectionLost)

    asyncio.run(run())


@pytest.mark.parametrize(
    "name,frames",
    [
        (
            "coinbase",
            lambda symbols: [{"channel": "subscriptions", "events": [{"subscriptions": {"market_trades": symbols}}]}],
        ),
        (
            "kraken",
            lambda symbols: [
                {"method": "subscribe", "success": True, "result": {"channel": "trade", "symbol": symbol}}
                for symbol in symbols
            ],
        ),
        (
            "bitstamp",
            lambda symbols: [
                {"event": "bts:subscription_succeeded", "channel": symbol, "data": {}} for symbol in symbols
            ],
        ),
        (
            "bitfinex",
            lambda symbols: [
                {"event": "subscribed", "channel": "trades", "chanId": number, "symbol": symbol}
                for number, symbol in enumerate(symbols)
            ],
        ),
    ],
)
def test_each_exchange_confirms_its_twelve_markets(name, frames):
    venue = VENUES[name]()
    assert len(venue.symbols) == 12
    venue.unsubscribed = set(venue.symbols)
    for frame in frames(list(venue.symbols)[1:]):
        assert venue.parse(json.dumps(frame)) is None
    assert venue.unsubscribed == {next(iter(venue.symbols))}
    for frame in frames(list(venue.symbols)[:1]):
        venue.parse(json.dumps(frame))
    assert not venue.unsubscribed


def test_the_limit_holds_and_the_first_failure_is_kept():
    async def run():
        sends, waiting = Sends("kraken", limit=3), []

        async def send(topic, payload, **_):
            waiting.append(asyncio.get_running_loop().create_future())
            return waiting[-1]

        producer = AsyncMock(send=send)
        for _ in range(3):
            await sends.send(producer, b"")
        fourth = asyncio.create_task(sends.send(producer, b""))
        await asyncio.sleep(0.01)
        assert len(waiting) == len(sends) == 3
        oldest = sends.pending_since._value.get()
        waiting[0].set_result(None)
        await fourth
        assert len(waiting) == 4 and len(sends) == 3
        assert sends.pending_since._value.get() >= oldest > 0
        waiting[1].set_exception(KafkaError("first"))
        waiting[2].set_exception(KafkaError("second"))
        waiting[3].set_result(None)
        for wait in (sends.confirmed(), sends.send(producer, b"")):
            with pytest.raises(KafkaError, match="first"):
                await wait
        assert len(waiting) == 4 and not sends and sends.pending_since._value.get() == 0

    asyncio.run(run())


def test_real_kafka_keeps_the_order_and_tells_every_partition(monkeypatch):
    server = kafka()
    topic = "flux_feed_" + uuid4().hex
    monkeypatch.setattr(base, "TOPIC", topic)
    monkeypatch.setattr(sends_module, "TOPIC", topic)
    monkeypatch.setattr(base, "WATERMARK_SECONDS", 0.05)
    symbols = list(KrakenExchange.symbol_map)
    count, connections = 4000, []
    venue = KrakenExchange(server)

    async def exchange(socket):
        connections.append(socket)
        for ack in ACKS:
            await socket.send(ack)
        if len(connections) == 1:
            for number in range(count):
                await socket.send(trade(number, symbols[number % 12]))
            sent_all = datetime.now(UTC)
            await until(lambda: venue.through and venue.through > sent_all, 30)
            await socket.send(trade("x" * 5000))  # More than this topic takes, so it fails for good.
        await socket.wait_closed()

    async def run():
        admin = AIOKafkaAdminClient(bootstrap_servers=server)
        await admin.start()
        try:
            # A batch of everything on its way would be too large as well. Keep batches small here.
            limits = {"max.message.bytes": "4096"}
            await admin.create_topics([NewTopic(topic, num_partitions=3, replication_factor=1, topic_configs=limits)])
            monkeypatch.setattr(base, "PRODUCER_BATCH_BYTES", 3000)
            async with serve(exchange, "127.0.0.1", 0) as local:
                venue.websocket_url = f"ws://127.0.0.1:{local.sockets[0].getsockname()[1]}"
                adapter = asyncio.create_task(venue.run())
                await until(lambda: len(connections) == 2, 30)
                first = venue.through
                await until(lambda: venue.through > first, 30)
                adapter.cancel()
                await asyncio.wait([adapter])
            partitions = [TopicPartition(topic, number) for number in range(3)]
            async with AIOKafkaConsumer(bootstrap_servers=server, auto_offset_reset="earliest") as consumer:
                consumer.assign(partitions)
                ends = await consumer.end_offsets(partitions)
                records = {partition: [] for partition in partitions}
                while any(len(records[p]) < ends[p] for p in partitions):
                    for partition, batch in (await consumer.getmany(timeout_ms=1000)).items():
                        records[partition] += [parse_record(json.loads(record.value)) for record in batch]
        finally:
            await admin.delete_topics([topic, f"{topic}.dlq"])
            await admin.close()

        numbers = {}
        for found in records.values():
            states = [r for r in found if not isinstance(r, MarketTradeMessage)]
            gaps = [r for r in states if isinstance(r, ConnectionLost)]
            # A gap can be repeated while the next connection is being made.
            assert gaps[0].start is None and {gap.start for gap in gaps} == {None, first}
            second = next(gap for gap in gaps if gap.start == first)
            assert states[states.index(second) - 1] == Watermark(exchange="kraken", through=first)
            assert isinstance(states[-1], Watermark) and states[-1].through >= gaps[-1].end > first
            for record in found:
                if isinstance(record, MarketTradeMessage):
                    row = record.events[0].trades[0]
                    numbers.setdefault(row.product_id, []).append(int(row.trade_id))
        assert len(numbers) == 12
        for rows in numbers.values():
            assert rows == list(range(rows[0], count, 12))

    asyncio.run(run())
