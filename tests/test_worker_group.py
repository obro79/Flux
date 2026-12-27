"""Several candle workers share a real topic while they join, leave and are killed."""

import asyncio
import os
import signal
import subprocess
import sys
import time
from contextlib import closing
from datetime import UTC, datetime
from pathlib import Path
from uuid import uuid4

import psycopg2
import pytest
from aiokafka import AIOKafkaProducer, TopicPartition
from aiokafka.admin import AIOKafkaAdminClient, NewPartitions, NewTopic
from aiokafka.errors import GroupCoordinatorNotAvailableError
from test_load_test import kafka

from scripts import load_test as load
from scripts.recovery_smoke import local_dsn
from services.database.database import ALL_MINUTES
from services.market_data.models import market_key

ROOT = Path(__file__).resolve().parents[1]
PARTITIONS = 8
SESSION = 10  # Seconds until Kafka gives up on a worker that does not come back.
# A slow store, so that a worker is nearly always in the middle of a batch when the group changes.
WORKER = """
import asyncio, sys
from services.consumer.ticker_consumer import TickerConsumer
from services.lifecycle import run_service

class SlowConsumer(TickerConsumer):
    async def on_batch_end(self):
        await asyncio.sleep(0.1)
        await super().on_batch_end()

async def main():
    worker = SlowConsumer(group_id=sys.argv[1])
    worker.topic = sys.argv[1]
    await worker.run()

run_service(main)
"""


class Group:
    """The workers of one group, each a process of its own."""

    def __init__(self, server, database, folder):
        self.server, self.folder = server, folder
        self.name = "flux_group_" + uuid4().hex
        self.dsn = local_dsn(server, database, self.name)
        self.running, self.stopped = {}, []

    def start(self, name):
        settings = {"DATABASE_URL": self.dsn, "KAFKA_BOOTSTRAP_SERVERS": self.server, "WORKER_NAME": name}
        log = self.folder / f"{name}-{uuid4().hex}.log"
        with log.open("wb") as output:
            process = subprocess.Popen(
                [sys.executable, "-c", WORKER, self.name], cwd=ROOT, env=os.environ | settings, stderr=output
            )
        process.log = log
        self.running.setdefault(name, []).append(process)
        return process

    def stop(self, name, sig):
        process = self.running.pop(name)[0]
        self.stopped.append(process)
        process.send_signal(sig)
        assert process.wait(30) == (-sig if sig == signal.SIGKILL else 0), process.log.read_text()

    def check_alive(self):
        """Nobody else's arrival or departure may stop a worker."""
        for name, processes in self.running.items():
            for process in processes:
                assert process.poll() is None, f"Worker {name} stopped: {process.log.read_text()}"

    async def partitions_read(self):
        """How many partitions each member has, once the group has settled."""
        try:
            [answer] = await self.admin.describe_consumer_groups([self.name])
        except GroupCoordinatorNotAvailableError:
            return None  # The first group of a new Kafka has to wait for its offsets topic.
        group = answer.groups[0]
        if group[2] != "Stable":
            return None
        # A member ID starts with the worker's name. An assignment is empty or lists partitions of one topic.
        return {member[0][:-37]: len(assigned_partitions(member[4])) for member in group[5]}

    async def committed(self, partition):
        offsets = await self.admin.list_consumer_group_offsets(self.name)
        found = offsets.get(TopicPartition(self.name, partition))
        return found and found.offset

    async def settles_at(self, wanted, seconds=30):
        deadline = time.monotonic() + seconds
        while (found := await self.partitions_read()) != wanted:
            self.check_alive()
            assert time.monotonic() < deadline, f"The group is {found}, not {wanted}"
            await asyncio.sleep(0.1)

    async def __aenter__(self):
        self.admin = AIOKafkaAdminClient(bootstrap_servers=self.server)
        await self.admin.start()
        await self.admin.create_topics([NewTopic(self.name, PARTITIONS, 1)])
        self.database = psycopg2.connect(self.dsn)
        self.database.autocommit = True
        self.cursor = self.database.cursor()
        self.cursor.execute(f"CREATE SCHEMA {self.name}")
        return self

    async def __aexit__(self, *_):
        for process in sum(self.running.values(), []):
            process.kill()
            process.wait(5)
        with closing(self.database):
            self.cursor.execute(f"DROP SCHEMA {self.name} CASCADE")
        await self.admin.delete_topics([self.name])
        await self.admin.close()


def assigned_partitions(data):
    from aiokafka.coordinator.protocol import ConsumerProtocol

    return (
        [p for _, partitions in ConsumerProtocol.ASSIGNMENT.decode(data).assignment for p in partitions] if data else []
    )


@pytest.fixture
def group(tmp_path):
    database = os.getenv("FLUX_TEST_DATABASE_URL")
    if not database:
        pytest.skip("Set FLUX_TEST_DATABASE_URL to a disposable 127.0.0.1 database")
    return Group(kafka(), database, tmp_path)


async def publish(group, workload, names, per_second):
    """Send at a steady pace, by key as ingestion does, and watermarks to every partition.

    Returns the partitions used by each market, and the end of each partition.
    """
    encode = load.encoder(names)
    places = {}
    async with AIOKafkaProducer(bootstrap_servers=group.server, enable_idempotence=True) as producer:

        async def send(market, trades):
            # Stamp the record like its trades. They are ahead of the clock, so only watermarks can end a minute.
            sent = max(trade[1] for trade in trades) + 200
            key = market_key(*names[market])
            return await producer.send(group.name, encode(market, trades), key=key, timestamp_ms=sent)

        async def send_watermarks(ms):
            return [
                await producer.send(group.name, load.watermark(venue, ms), partition=partition, timestamp_ms=ms)
                for venue in load.venues(group.name)
                for partition in range(PARTITIONS)
            ]

        began, waiting = time.monotonic(), []
        for index, (market, trades, _) in enumerate(workload):
            if (early := began + index / per_second - time.monotonic()) > 0:
                await asyncio.sleep(early)
            waiting.append((market, await send(market, trades)))
            if index % 250 == 249:  # Every ten seconds of the trades' time.
                await send_watermarks(max(trade[1] for trade in trades))
        for market, delivery in waiting:
            places.setdefault(market, set()).add((await delivery).partition)
        # The last word of each exchange settles every minute, so nothing is held back in Kafka.
        last = max(trade[1] for _, trades, _ in workload for trade in trades)
        ends = [await delivery for delivery in await send_watermarks(last + 180_000)]
        final = {
            partition: max(end.offset for end in ends if end.partition == partition) + 1
            for partition in range(PARTITIONS)
        }
    return places, final


def test_candles_stay_right_while_workers_join_leave_and_die(group):
    names = load.markets(group.name)
    # Thirty minutes of trades in thirty seconds, so that every change falls into some open minute.
    start_ms = (int(time.time()) // 60 + 3) * 60_000
    workload = list(load.messages(11, 45_000, 1, 25, start_ms))
    oracle = load.Oracle()
    for market, trades, _ in workload:
        oracle.add(market, trades)
    expected = oracle.candles(names)

    async def exercise():
        async with group:
            group.start("1")
            group.start("2")
            await group.settles_at({"1": 4, "2": 4})
            publishing = asyncio.create_task(publish(group, workload, names, 1500))
            await asyncio.sleep(3)
            group.start("3")
            await group.settles_at({"1": 3, "2": 3, "3": 2})
            await asyncio.sleep(2)

            # Killed and back under its name: the others notice nothing.
            group.stop("2", signal.SIGKILL)
            group.start("2")
            await asyncio.sleep(3)
            assert await group.partitions_read() == {"1": 3, "2": 3, "3": 2}

            # Killed for good: the others share its partitions.
            group.stop("3", signal.SIGKILL)
            await group.settles_at({"1": 4, "2": 4}, SESSION + 20)

            # Stopped politely, and back later than Kafka waits.
            group.stop("1", signal.SIGTERM)
            await group.settles_at({"2": 8}, SESSION + 20)
            group.start("1")
            await group.settles_at({"1": 4, "2": 4})

            places, final = await publishing
            assert all(len(found) == 1 for found in places.values()), "A market used two partitions"
            assert {partition for found in places.values() for partition in found} == set(range(PARTITIONS))
            deadline = time.monotonic() + 60
            while True:
                group.check_alive()
                committed = {partition: await group.committed(partition) for partition in final}
                if committed == final:
                    break
                assert time.monotonic() < deadline, f"Committed {committed}, not {final}"
                await asyncio.sleep(0.2)
            # No worker lost sight of anything, so no candle may be marked either.
            group.cursor.execute(f"SELECT * FROM ({ALL_MINUTES}) AS candles WHERE NOT complete")
            assert group.cursor.fetchall() == []
            group.cursor.execute(
                "SELECT exchange, product_id, timestamp, open, high, low, close, volume, trades, vwap FROM candles_1m"
            )
            return group.cursor.fetchall()

    result = load.compare(expected, asyncio.run(exercise()))
    assert result["expected"] == result["stored"] == result["correct"] > 1000, result
    newest = max(key[2] for key in expected)
    assert newest > datetime.fromtimestamp(start_ms / 1000 + 25 * 60, UTC)


def test_a_killed_worker_reads_on_before_kafka_misses_it(group):
    names = load.markets(group.name)

    async def exercise():
        async with group, AIOKafkaProducer(bootstrap_servers=group.server) as producer:

            async def send_and_wait_for_commit(number):
                """An old minute is stored as soon as it is read, and then its offset is committed."""
                minute = (int(time.time()) - 6000 + 60 * number) * 1000
                value = load.encoder(names)(0, [(str(number), minute, 100, load.SIZE_SCALE, "BUY")])
                sent = await producer.send_and_wait(group.name, value, partition=0, timestamp_ms=minute)
                while await group.committed(0) != sent.offset + 1:
                    group.check_alive()
                    await asyncio.sleep(0.05)

            group.start("1")
            await group.settles_at({"1": PARTITIONS})
            await asyncio.wait_for(send_and_wait_for_commit(1), 20)
            group.stop("1", signal.SIGKILL)
            group.start("1")
            await asyncio.wait_for(send_and_wait_for_commit(2), SESSION - 2)

    asyncio.run(exercise())


def test_workers_that_come_back_under_their_names_also_read_partitions_that_are_new(group):
    """Kafka gives them their old partitions back, and aiokafka alone would never look for others."""

    async def exercise():
        async with group:
            group.start("1")
            group.start("2")
            await group.settles_at({"1": 4, "2": 4})
            for name in ("1", "2"):
                group.stop(name, signal.SIGKILL)
                group.start(name)
            await group.admin.create_partitions({group.name: NewPartitions(PARTITIONS + 2)})
            await group.settles_at({"1": 5, "2": 5}, 40)
            await asyncio.sleep(6)  # They ask every five seconds, and are content now.
            assert await group.partitions_read() == {"1": 5, "2": 5}

    asyncio.run(exercise())


@pytest.mark.parametrize("together", [True, False])
def test_the_second_worker_with_a_name_stops_the_first_and_says_why(group, together):
    async def exercise():
        async with group:
            workers = [group.start("same")]
            if not together:
                await group.settles_at({"same": 8})
            workers.append(group.start("same"))
            deadline = time.monotonic() + 40
            while all(worker.poll() is None for worker in workers):
                assert time.monotonic() < deadline, "Both workers keep the name"
                await asyncio.sleep(0.1)
            [loser] = [worker for worker in workers if worker.poll() is not None]
            assert loser.returncode == 1
            message = loser.log.read_text()
            assert f"Another worker joined group {group.name} under the name 'same'" in message
            assert "Give each copy its own WORKER_NAME" in message
            # The other one keeps its place. Nobody pushes it out again.
            [winner] = [worker for worker in workers if worker is not loser]
            for _ in range(8):
                await asyncio.sleep(0.5)
                assert winner.poll() is None, winner.log.read_text()
            assert await group.partitions_read() == {"same": 8}

    asyncio.run(exercise())
