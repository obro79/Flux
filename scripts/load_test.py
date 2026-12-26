"""Load the real workers through local Kafka at a fixed rate, then check every candle in PostgreSQL."""

import argparse
import asyncio
import base64
import gc
import json
import os
import random
import re
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
import urllib.request
from array import array
from contextlib import closing, contextmanager, suppress
from datetime import UTC, datetime, timedelta
from fractions import Fraction
from functools import partial
from http.client import HTTPException
from math import ceil, isclose
from pathlib import Path
from uuid import uuid4
from zoneinfo import ZoneInfo

import psycopg2
import redis
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, TopicPartition
from aiokafka.admin import AIOKafkaAdminClient
from aiokafka.errors import KafkaError
from aiokafka.partitioner import DefaultPartitioner

from scripts.benchmark import machine as system
from scripts.recovery_smoke import local_dsn
from scripts.snapshot_smoke import create_topic, validate_targets
from services.database.database import ALL_MINUTES
from services.market_data.models import MarketTradeMessage, Trade, Watermark, market_key
from services.products import PRODUCTS

ROOT = Path(__file__).resolve().parents[1]
ROLES = {"candles": "candle_builder", "quotes": "raw_consumer", "indicators": "indicator_engine"}
VENUES = 4
MARKETS = VENUES * len(PRODUCTS)
SIZE_SCALE = 10**8
REPEAT_EVERY = 50
TICK = 0.002
SAMPLE = 0.5
BEHIND_LIMIT = 1.0
GENERATOR_LIMIT_MS = 10
GRACE = 5
CLOCK_WAIT = 30  # When a minute that no watermark closes is closed by the clock.
QUIET = 20  # A burst starts from and ends in a twentieth of the rate.
PACIFIC = ZoneInfo("America/Los_Angeles")


# Services, for a machine without Docker.


def free_ports(count):
    """Ports that nothing uses now. All are held until the last is found, so they differ."""
    probes = [socket.socket() for _ in range(count)]
    try:
        for probe in probes:
            probe.bind(("127.0.0.1", 0))
        return [probe.getsockname()[1] for probe in probes]
    finally:
        for probe in probes:
            probe.close()


def program(*names):
    """The first of these programs that is installed. Homebrew and the Apache archive name Kafka's differently."""
    for name in names:
        if path := shutil.which(name):
            return path
    raise RuntimeError(f"--native needs {names[0]} on the PATH")


@contextmanager
def native_services(parent=None, join_seconds=3):
    """Start an empty Kafka, PostgreSQL and Redis on free local ports, and remove them with their data.

    Kafka waits join_seconds for more members before it shares out the partitions of a new group.
    It keeps every record, however old its time says that it is.
    """
    root = Path(tempfile.mkdtemp(prefix="flux-native-", dir=parent))
    kafka_port, controller_port, postgres_port, redis_port = free_ports(4)
    config = root / "server.properties"
    config.write_text(f"""process.roles=broker,controller
node.id=1
controller.quorum.bootstrap.servers=127.0.0.1:{controller_port}
listeners=PLAINTEXT://127.0.0.1:{kafka_port},CONTROLLER://127.0.0.1:{controller_port}
advertised.listeners=PLAINTEXT://127.0.0.1:{kafka_port}
controller.listener.names=CONTROLLER
listener.security.protocol.map=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
log.dirs={root}/kafka
log.retention.ms=-1
offsets.topic.num.partitions=1
offsets.topic.replication.factor=1
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
file.delete.delay.ms=1000
group.initial.rebalance.delay.ms={1000 * join_seconds}
""")
    environment = dict(os.environ, LOG_DIR=str(root / "kafka-logs"))
    # The first byte keeps the name from starting with a dash, which would read as an option.
    cluster = base64.urlsafe_b64encode(b"F" + uuid4().bytes[1:]).decode().rstrip("=")
    children = {}

    def finish(*command):
        done = subprocess.run(command, env=environment, capture_output=True, text=True)
        if done.returncode:
            raise RuntimeError(f"{command[0]} failed: {done.stdout[-1000:]}{done.stderr[-1000:]}")

    def start(name, *command):
        with (root / f"{name}.log").open("wb") as log:
            children[name] = subprocess.Popen(
                [str(part) for part in command],
                env=environment,
                stdin=subprocess.DEVNULL,
                stdout=log,
                stderr=log,
                # Ctrl-C must reach only this program, which then stops them in order.
                start_new_session=True,
            )

    try:
        finish(program("initdb"), "-D", str(root / "pg"), "-U", "flux", "-A", "trust", "--locale=C", "-E", "UTF8")
        storage = program("kafka-storage", "kafka-storage.sh")
        finish(storage, "format", "--standalone", "-t", cluster, "-c", str(config))
        start("kafka", program("kafka-server-start", "kafka-server-start.sh"), config)
        start(
            *("postgres", program("postgres"), "-D", root / "pg", "-h", "127.0.0.1", "-k", "", "-p", postgres_port),
            *("-c", "max_wal_size=256MB"),  # Its log grows to a gigabyte by default.
        )
        start(
            *("redis", program("redis-server"), "--bind", "127.0.0.1", "--port", redis_port, "--dir", root),
            *("--save", "", "--appendonly", "no"),
        )
        urls = {
            "bootstrap_server": f"127.0.0.1:{kafka_port}",
            "database_url": f"postgresql://flux@127.0.0.1:{postgres_port}/postgres",
            "redis_url": f"redis://127.0.0.1:{redis_port}",
        }
        wait_for_services(children, urls)
        yield {**urls, "service_pids": {name: child.pid for name, child in children.items()}}
    finally:
        for name, child in children.items():
            # SIGINT is PostgreSQL's fast shutdown. SIGTERM would wait for its clients.
            child.send_signal(signal.SIGINT if name == "postgres" else signal.SIGTERM)
        for child in children.values():
            try:
                child.wait(20)
            except subprocess.TimeoutExpired:
                child.kill()
                child.wait()
        shutil.rmtree(root)


def wait_for_services(children, urls):
    async def kafka():
        # The client logs every refused connection, so try the port by itself first.
        socket.create_connection(urls["bootstrap_server"].split(":"), 2).close()
        async with asyncio.timeout(5):
            admin = AIOKafkaAdminClient(bootstrap_servers=urls["bootstrap_server"])
            try:
                await admin.start()
                await admin.list_topics()
            finally:
                await admin.close()

    def postgres():
        psycopg2.connect(urls["database_url"], connect_timeout=2).close()

    def cache():
        with redis.Redis.from_url(urls["redis_url"], socket_timeout=2) as client:
            client.ping()

    deadline = time.monotonic() + 60
    for name, check in (("redis", cache), ("postgres", postgres), ("kafka", lambda: asyncio.run(kafka()))):
        while True:
            if children[name].poll() is not None:
                raise RuntimeError(f"{name} stopped while starting")
            try:
                check()
                break
            except (OSError, KafkaError, psycopg2.OperationalError, redis.RedisError):
                if time.monotonic() > deadline:
                    raise
                time.sleep(0.2)


# Workload. The generator and the checker each call messages() with the same seed.


def messages(seed, count, per_message, rate, start_ms, shift_ms=0, shape="steady"):
    """Yield (market, trades, repeated) in send order. A trade is (id, ms, cents, units, side).

    The size carries the trade's position within its market in the last eight
    decimals, so one Redis value says exactly how far a worker has come.
    """
    rng = random.Random(seed)
    cents = [rng.randrange(10_000, 5_000_000) for _ in range(MARKETS)]
    position = [0] * MARKETS
    schedule = Schedule(start_ms * 1_000_000, count, rate // per_message, shape)
    number = 0
    previous = None
    for index in range(count):
        if previous and index % REPEAT_EVERY == REPEAT_EVERY - 1:
            yield *previous, True
            continue
        due = schedule.due(index) // 1_000_000 + shift_ms
        market = rng.randrange(MARKETS)
        trades = []
        for _ in range(per_message):
            bits = rng.getrandbits(32)
            number += 1
            position[market] += 1
            cents[market] = max(100, cents[market] + bits % 11 - 5)
            units = (1 + (bits >> 8) % 9) * SIZE_SCALE + position[market]
            # An exchange stamps a trade before Flux can send it: here by 0 to 199 ms.
            trades.append(
                (str(number), due - (bits >> 16) % 200, cents[market], units, "BUY" if bits >> 31 else "SELL")
            )
        previous = market, trades
        yield market, trades, False


def venues(name):
    return [f"fake-{index}-{name[-8:]}" for index in range(VENUES)]


def markets(name):
    return [(venue, product) for venue in venues(name) for product in PRODUCTS]


def partition_of(market, count):
    """The partition a keyed message goes to. All publishers use the client's default rule."""
    return DefaultPartitioner()(market_key(*market), range(count), None)


def encoder(names):
    """Write the bytes of MarketTradeMessage.model_dump_json() without building the models."""
    seconds = {}

    def iso(ms):
        second, rest = divmod(ms, 1000)
        text = seconds.get(second)
        if text is None:
            text = seconds[second] = datetime.fromtimestamp(second, UTC).strftime("%Y-%m-%dT%H:%M:%S")
        return f"{text}.{rest:03d}000Z" if rest else f"{text}Z"

    def encode(market, trades):
        venue, product = names[market]
        rows = ",".join(
            f'{{"exchange":"{venue}","trade_id":"{tid}","product_id":"{product}","price":{cents / 100},'
            f'"size":{units / SIZE_SCALE},"side":"{side}","time":"{iso(ms)}"}}'
            for tid, ms, cents, units, side in trades
        )
        latest = iso(max(trade[1] for trade in trades))
        return (
            f'{{"channel":"market_trades","exchange":"{venue}","timestamp":"{latest}",'
            f'"events":[{{"type":"update","trades":[{rows}]}}]}}'
        ).encode()

    return encode


# Child processes. Each gets one JSON argument.


def worker(plan):
    """Run the production entry point. Only the topic and group names differ, to isolate the run."""
    from services.consumer.base_consumer import BaseConsumer
    from services.consumer.main import main as consumer_main
    from services.lifecycle import run_service

    original = BaseConsumer.__init__

    def isolated(self, group_id, **settings):
        original(self, group_id=f"{plan['name']}_{group_id}", **settings)
        self.topic = plan["name"]

    BaseConsumer.__init__ = isolated
    run_service(partial(consumer_main, plan["role"], "127.0.0.1", plan["port"]))


async def generate(plan):
    """Send every message at its planned time. Never plan later because Kafka or a worker is slow."""
    names = markets(plan["name"])
    workload = messages(*plan["workload"])
    send = {"batched": send_batched, "real": send_as_ingestion}[plan["publisher"]]
    log = []
    await send(plan, names, workload, log)
    Path(plan["output"]).write_text(json.dumps({"log": log, "cpu_seconds": time.process_time() - plan["cpu"]}))


async def ready(plan, producer):
    gc.disable()  # A collection over millions of prepared messages would pause the sender.
    await producer.partitions_for(plan["name"])
    if time.time_ns() > plan["start_ns"]:
        raise RuntimeError("The workload was not ready at its start time")
    plan["cpu"] = time.process_time()


def stamp(plan):
    """The time to put on a record. A worker does not believe a trade from after its record was
    sent, so when the trades are stamped ahead the records have to be too."""
    return time.time_ns() // 1_000_000 + plan["shift_ms"]


def watermark(venue, ms):
    """The record with which an exchange's feed says how far it is complete. One a second, as in production."""
    through = datetime(1970, 1, 1, tzinfo=UTC) + timedelta(milliseconds=ms)
    return Watermark(exchange=venue, through=through).model_dump_json().encode()


async def send_batched(plan, names, workload, log):
    """Put all messages that are due into one Kafka batch per partition. Cheap enough to outrun every worker."""
    encode = encoder(names)
    places = [(partition_of(name, plan["partitions"]), market_key(*name)) for name in names]
    payloads = [(*places[market], encode(market, trades)) for market, trades, _ in workload]
    schedule = Schedule(*plan["schedule"])
    marked = schedule.start_ns
    acknowledgements = []
    async with AIOKafkaProducer(
        bootstrap_servers=plan["server"], enable_idempotence=True, max_batch_size=900_000
    ) as producer:
        await ready(plan, producer)
        sent = 0
        while sent < len(payloads):
            now = time.time_ns()
            due = schedule.passed(now)
            if due <= sent:
                await asyncio.sleep(max(TICK, (schedule.start_ns - now) / 1e9))
                continue
            batches = {}
            entry = [sent, sent, 0, 0]
            stamped = stamp(plan)
            while sent < due:
                partition, key, value = payloads[sent]
                if (batch := batches.get(partition)) is None:
                    batch = batches[partition] = producer.create_batch()
                if batch.append(key=key, value=value, timestamp=stamped) is None:
                    break
                sent += 1
            entry[1] = sent
            log.append(entry)
            for partition, batch in batches.items():
                acknowledged = await producer.send_batch(batch, plan["name"], partition=partition)
                entry[2] = time.time_ns()
                # The last of its partitions to answer sets the time.
                acknowledged.add_done_callback(lambda _, entry=entry: entry.__setitem__(3, time.time_ns()))
                acknowledgements.append(acknowledged)
            if now - marked >= 1_000_000_000 or sent == len(payloads):
                marked = now
                through = schedule.due(sent - 1) // 1_000_000 + plan["shift_ms"]
                for partition in range(plan["partitions"]):
                    batch = producer.create_batch()
                    for venue in venues(plan["name"]):
                        batch.append(key=venue.encode(), value=watermark(venue, through), timestamp=stamp(plan))
                    acknowledgements.append(await producer.send_batch(batch, plan["name"], partition=partition))
        await asyncio.gather(*acknowledgements)  # Raises if Kafka refused a batch.
        await asyncio.sleep(0)


def connection_of(market, connections):
    """Every connection carries one exchange. With more, they share out its products."""
    exchange, product = divmod(market, len(PRODUCTS))
    return exchange + VENUES * (product % (connections // VENUES))


async def send_as_ingestion(plan, names, workload, log):
    """Use the production publish() on several connections, each with its own producer as in production."""
    from services.ingestion.exchanges.base import PRODUCER_BATCH_BYTES, BaseExchange

    class Venue(BaseExchange):
        websocket_url = "never opened"
        subscriptions = normalize = None
        finished = False

        def __init__(self, name):
            self.name = name
            super().__init__(plan["server"])
            self.reached = plan["start_ns"]  # When its last message was due.

    class OneTopic:
        """publish() names the production topic. Send to this run's topic instead."""

        def __init__(self, producer):
            self.producer = producer
            self.entry = None  # The log's line for the message in hand.

        async def partitions_for(self, _):
            return await self.producer.partitions_for(plan["name"])

        async def send(self, _, value, **where):
            confirmation = await self.producer.send(plan["name"], value, timestamp_ms=stamp(plan), **where)
            if entry := self.entry:  # publish() returns before Kafka has confirmed, so note that by itself.
                confirmation.add_done_callback(lambda _: entry.__setitem__(3, time.time_ns()))
            return confirmation

    queues = [[] for _ in range(plan["connections"])]
    epoch = datetime(1970, 1, 1, tzinfo=UTC)
    for index, (market, trades, _) in enumerate(workload):
        venue, product = names[market]
        models = [
            Trade(
                exchange=venue,
                trade_id=tid,
                product_id=product,
                price=cents / 100,
                size=units / SIZE_SCALE,
                side=side,
                time=epoch + timedelta(milliseconds=ms),
            )
            for tid, ms, cents, units, side in trades
        ]
        queues[connection_of(market, len(queues))].append(
            (index, MarketTradeMessage.from_trades(exchange=venue, trades=models))
        )
    schedule = Schedule(*plan["schedule"])

    def new_producer():
        return AIOKafkaProducer(
            bootstrap_servers=plan["server"], enable_idempotence=True, max_batch_size=PRODUCER_BATCH_BYTES
        )

    async def run(adapter, queue):
        async with new_producer() as producer:
            await ready(plan, producer)
            topic = OneTopic(producer)
            for index, message in queue:
                while (wait := schedule.due(index) - time.time_ns()) > 0:
                    await asyncio.sleep(wait / 1e9)
                topic.entry = [index, index + 1, time.time_ns(), 0]
                log.append(topic.entry)
                await adapter.publish(topic, message)
                adapter.reached = schedule.due(index)
            await adapter.sends.confirmed()
            adapter.finished = True

    async def tell(adapters):
        """Write an exchange's watermarks, about one a second as in production, once Kafka has all trades before them.

        Production has one connection for each exchange and asks it with a ping. Here an exchange can
        have several, so the one that is furthest behind counts.
        """
        async with new_producer() as producer:
            finished = False
            while not finished:
                await asyncio.sleep(1)
                finished = all(adapter.finished for adapter in adapters)
                through = min(adapter.reached for adapter in adapters) // 1_000_000 + plan["shift_ms"]
                for adapter in adapters:
                    await adapter.sends.confirmed()
                state = Watermark(exchange=adapters[0].name, through=epoch + timedelta(milliseconds=through))
                await Venue(adapters[0].name)._send_state(OneTopic(producer), state)

    adapters = [Venue(venues(plan["name"])[connection % VENUES]) for connection in range(len(queues))]
    async with asyncio.TaskGroup() as group:
        for adapter, queue in zip(adapters, queues, strict=True):
            group.create_task(run(adapter, queue))
        for exchange in range(VENUES):
            group.create_task(tell(adapters[exchange::VENUES]))


def observe(plan):
    """Poll Redis and note the first moment each new value could be read."""
    stopping = []
    signal.signal(signal.SIGTERM, lambda *_: stopping.append(True))
    pause = plan["poll_ms"] / 1000
    keys = [f"crypto:{venue}:{product}:last_size" for venue, product in markets(plan["name"])]
    times, places, positions = array("q"), array("q"), array("q")
    polls = 0
    last = [None] * len(keys)
    with redis.Redis.from_url(plan["redis"], socket_timeout=10) as client:
        cpu, wall = time.process_time(), time.monotonic()
        while not stopping:
            values = client.mget(keys)
            now = time.time_ns()  # After the reply, so the delay is never understated.
            polls += 1
            if values != last:
                for market, (value, before) in enumerate(zip(values, last, strict=True)):
                    if value != before:
                        times.append(now)
                        places.append(market)
                        positions.append(round(float(value) * SIZE_SCALE) % SIZE_SCALE)
                last = values
            time.sleep(pause)
        cpu, wall = time.process_time() - cpu, time.monotonic() - wall
    with open(plan["output"], "wb") as file:
        for column in (times, places, positions):
            column.tofile(file)
    print(json.dumps({"polls_per_second": round(polls / wall), "cpu_cores": round(cpu / wall, 2)}), flush=True)


# Observation from the parent process.


class Scraper(threading.Thread):
    """Read each worker's own metrics endpoint twice a second."""

    METRIC = re.compile(r"^(\w+?)(?:\{(.*)\})? (\S+)$", re.M)

    def __init__(self, ports):
        super().__init__(daemon=True)
        self.ports = ports
        self.samples = {role: [] for role in ports}
        self.stop = threading.Event()

    def read(self, role):
        asked = time.time_ns()
        with urllib.request.urlopen(f"http://127.0.0.1:{self.ports[role]}/metrics", timeout=5) as response:
            text = response.read().decode()
        now = time.time_ns()
        totals, partitions = {}, []
        for name, labels, value in self.METRIC.findall(text):
            if name == "consumer_lag":
                partitions.append(int(re.search(r'partition="(\d+)"', labels)[1]))
            if 'result="late"' in (labels or ""):
                name += "_late"
            totals[name] = totals.get(name, 0) + float(value)
        return {
            "asked": asked,
            "at": now,
            "partitions": partitions,
            "consumed": int(totals.get("messages_consumed_total", 0)),
            "late": int(totals.get("candle_trades_total_late", 0)),
            "dead_letters": int(totals.get("dlq_messages_total", 0)),
            "candle_writes": int(totals.get("candle_flushes_total", 0)),
            "memory": totals.get("process_resident_memory_bytes"),
            "cpu": totals.get("process_cpu_seconds_total"),
        }

    def run(self):
        while not self.stop.wait(SAMPLE):
            for role in self.ports:
                with suppress(OSError, HTTPException):  # The worker is down after a kill.
                    self.samples[role].append(self.read(role))


class CandleWatch(threading.Thread):
    """Poll PostgreSQL on a separate connection and note when each candle is first readable."""

    def __init__(self, dsn):
        super().__init__(daemon=True)
        self.dsn = dsn
        self.seen = {}
        self.stop = threading.Event()

    def run(self):
        with closing(psycopg2.connect(self.dsn)) as connection:
            connection.autocommit = True
            with connection.cursor() as cursor:
                while not self.stop.wait(0.02):
                    cursor.execute("SELECT exchange, product_id, timestamp FROM candles_1m")
                    now = time.time_ns()
                    for row in cursor.fetchall():
                        self.seen.setdefault(row, now)


def spawn(name, plan, **options):
    code = (
        "import asyncio,json,sys; from scripts import load_test as t; "
        f"r=t.{name}(json.loads(sys.argv[1])); asyncio.iscoroutine(r) and asyncio.run(r)"
    )
    return subprocess.Popen([sys.executable, "-c", code, json.dumps(plan)], cwd=ROOT, **options)


def create_tables(cursor):
    """As Compose does. Two candle workers that start on an empty database can get in each other's way."""
    cursor.execute((ROOT / "docker/postgres/init.sql").read_text())


def worker_names(roles, workers):
    """The first copy of a worker carries the name of its role, the next are called candles-2 and so on."""
    return [
        role if copy == 1 else f"{role}-{copy}"
        for role, count in zip(roles, workers, strict=True)
        for copy in range(1, count + 1)
    ]


def role_of(name):
    return name.split("-")[0]


def copies(names, role):
    return [name for name in names if role_of(name) == role]


def wait_for_partitions(workers, scraper, count):
    """Return {worker: its partitions} once each group has shared out all of them.

    Kafka moves partitions while a group is still filling up, so wait until every
    copy that can have one has one.
    """
    deadline = time.monotonic() + 60
    held = {}
    waiting = {role_of(name) for name in workers}
    while waiting:
        for role in list(waiting):
            group = copies(workers, role)
            for name in group:
                if workers[name].poll() is not None:
                    raise RuntimeError(f"{name} exited while starting")
                with suppress(OSError, HTTPException):
                    held[name] = scraper.read(name)["partitions"]
            shares = [held.get(name, []) for name in group]
            if sorted(sum(shares, [])) == list(range(count)) and sum(map(bool, shares)) == min(len(group), count):
                waiting.discard(role)
        if time.monotonic() > deadline:
            raise RuntimeError(f"Partitions not shared out in {sorted(waiting)}")
        time.sleep(0.1)
    return held


async def committed(server, group):
    admin = AIOKafkaAdminClient(bootstrap_servers=server)
    try:
        await admin.start()
        offsets = await admin.list_consumer_group_offsets(group)
        return next((entry.offset for entry in offsets.values()), 0)
    finally:
        await admin.close()


async def messages_before(server, topic, offsets):
    """{offset: how many of the records before it hold trades}, for a topic with one partition.

    The watermarks between them have offsets too, but no worker counts them.
    """
    partition = TopicPartition(topic, 0)
    found, count = {0: 0}, 0
    if not any(offsets):
        return found
    async with AIOKafkaConsumer(bootstrap_servers=server) as consumer:
        consumer.assign([partition])
        consumer.seek(partition, 0)
        while not found.keys() >= set(offsets):
            for record in (await consumer.getmany(timeout_ms=1000)).get(partition, ()):
                count += b":" in record.key  # An exchange and a product. A watermark is only of an exchange.
                if record.offset + 1 in offsets:
                    found[record.offset + 1] = count
    return found


async def remove_kafka_names(server, name):
    admin = AIOKafkaAdminClient(bootstrap_servers=server)
    try:
        await admin.start()
        await admin.delete_topics([name])
        await admin.delete_consumer_groups([f"{name}_{group}" for group in ROLES.values()])
    finally:
        await admin.close()


# Checks.


def percentile(ordered, fraction):
    """Nearest rank."""
    return ordered[max(0, ceil(fraction * len(ordered)) - 1)]


def summary(values, digits=1):
    ordered = sorted(values)
    if not ordered:
        return None
    return {
        "samples": len(ordered),
        **{f"p{label}": round(percentile(ordered, f), digits) for label, f in (("50", 0.5), ("99", 0.99))},
        "max": round(ordered[-1], digits),
    }


class Oracle:
    """Candles in exact integer arithmetic. Shares no code with services.market_data.candles."""

    def __init__(self):
        self.minutes = {}

    def add(self, market, trades):
        for tid, ms, cents, units, _ in trades:
            self.minutes.setdefault((market, ms // 60_000), {})[tid] = (ms, tid, cents, units)

    def candles(self, names):
        result = {}
        for (market, minute), unique in self.minutes.items():
            rows = sorted(unique.values())
            prices = [row[2] for row in rows]
            volume = sum(row[3] for row in rows)
            notional = sum(row[2] * row[3] for row in rows)
            key = (*names[market], datetime.fromtimestamp(minute * 60, UTC))
            result[key] = (
                *(value / 100 for value in (prices[0], max(prices), min(prices), prices[-1])),
                float(Fraction(volume, SIZE_SCALE)),
                len(rows),
                float(Fraction(notional, volume * 100)),
            )
        return result


def compare(expected, rows):
    """Compare every stored row. Volume and VWAP allow the engine's float sums a 1e-11 relative error."""
    missing = set(expected)
    repeated, unexpected, wrong = [], [], []
    seen = set()
    stored = 0
    for *key, opened, high, low, close, volume, trades, vwap in rows:
        key = tuple(key)
        stored += 1
        if key in seen:
            repeated.append(key)
        elif key not in expected:
            unexpected.append(key)
        else:
            want = expected[key]
            exact = (opened, high, low, close, trades) == (*want[:4], want[5])
            if not exact or not all(isclose(a, b, rel_tol=1e-11) for a, b in ((volume, want[4]), (vwap, want[6]))):
                wrong.append(key)
        seen.add(key)
        missing.discard(key)
    return {
        "expected": len(expected),
        "stored": stored,
        "correct": stored - len(repeated) - len(unexpected) - len(wrong),
        "missing": len(missing),
        "twice": len(repeated),
        "unexpected": len(unexpected),
        "wrong": len(wrong),
    }


def check_table(expected, cursor):
    """Compare every stored candle, and once more those of which nothing is known to be missing.

    None of these may be wrong, also not one that is unfinished. No trade is late here, so waiting would not help it.
    """
    cursor.execute(ALL_MINUTES)
    rows = [(row[:10], row[-1]) for row in cursor]  # The ten values, and the reasons for doubt.
    result = compare(expected, (row for row, _ in rows))
    unmarked = compare(expected, (row for row, reasons in rows if reasons in ([], ["unfinished"])))
    return {
        **result,
        "complete": sum(not reasons for _, reasons in rows),
        "unfinished": sum(reasons == ["unfinished"] for _, reasons in rows),
        "wrong_and_not_marked": unmarked["stored"] - unmarked["correct"],
    }


class Schedule:
    """Planned send times. A worker's delay is measured against these, not against actual sends.

    A burst is quiet for a third of the time, sends at the full rate for the next third and is
    quiet again, so that it also shows how long the pipeline needs to catch up.
    """

    def __init__(self, start_ns, count, messages_per_second, shape="steady"):
        self.start_ns, self.count = start_ns, count
        self.steps = [(0, start_ns, messages_per_second)]  # (First message, its time, rate), newest first.
        if shape == "burst":
            quiet, slow = count // (QUIET + 2), messages_per_second // QUIET
            self.steps[0] = (0, start_ns, slow)
            for first, rate in ((quiet, messages_per_second), (count - quiet, slow)):
                self.steps.insert(0, (first, self.due(first), rate))
        self.end_ns = self.due(count)

    def due(self, index):
        for first, at, rate in self.steps:
            if index >= first:
                return at + (index - first) * 1_000_000_000 // rate

    def passed(self, now):
        """How many messages are due by now."""
        for first, at, rate in self.steps:
            if now >= at:
                return min(self.count, first + (now - at) * rate // 1_000_000_000 + 1)
        return 0

    def behind(self, at, position):
        """Seconds since the first unprocessed message was due."""
        return 0.0 if position >= self.count else max(0, at - self.due(position)) / 1e9


def redis_delays(workload, observations, schedule):
    """Yield (message index, milliseconds until readable or None) for every message with new trades.

    A newer price from the same market replaces an older one. A trade therefore
    counts as readable when its own value or a later one is first seen.
    """
    times, places, positions = observations
    by_market = [([], []) for _ in range(MARKETS)]
    for at, market, position in zip(times, places, positions, strict=True):
        by_market[market][0].append(at)
        by_market[market][1].append(position)
    pointer = [0] * MARKETS
    for index, (market, trades, repeated) in enumerate(workload):
        if repeated:
            continue
        seen_at, seen = by_market[market]
        wanted = trades[-1][3] % SIZE_SCALE
        place = pointer[market]
        while place < len(seen) and seen[place] < wanted:
            place += 1
        pointer[market] = place
        yield index, (seen_at[place] - schedule.due(index)) / 1e6 if place < len(seen) else None


def send_delays(log, schedule, first):
    """Milliseconds from planned send to the producer and to Kafka's acknowledgement, per message."""
    handed, acknowledged = array("d"), array("d")
    for begin, end, handed_ns, acknowledged_ns in log:
        for number in range(max(begin, first), end):
            handed.append((handed_ns - schedule.due(number)) / 1e6)
            acknowledged.append((acknowledged_ns - schedule.due(number)) / 1e6)
    return summary(handed), summary(acknowledged)


def cpu_times():
    """Busy and stolen CPU seconds for the machine. Linux only."""
    with suppress(OSError):
        fields = [int(x) / os.sysconf("SC_CLK_TCK") for x in Path("/proc/stat").read_text().split("\n")[0].split()[1:]]
        return sum(fields[:3]) + sum(fields[5:7]), fields[7]
    return None


def cpu_seconds(pids):
    """CPU seconds used so far by each process and its direct children, which PostgreSQL has one of per client."""
    used = dict.fromkeys(pids, 0.0)
    listing = subprocess.run(["ps", "-ax", "-o", "pid=,ppid=,time="], capture_output=True, text=True, check=True)
    for line in listing.stdout.splitlines():
        pid, parent, clock = line.split()
        seconds = 0.0
        for part in clock.replace("-", ":").split(":"):
            seconds = seconds * 60 + float(part)
        for owner in {int(pid), int(parent)} & used.keys():
            used[owner] += seconds
    return used


def machine(args):
    from services.consumer.indicators import MOMENTS_BACKEND

    info = dict(system(), indicator_backend=MOMENTS_BACKEND)
    info["memory_gib"] = round(os.sysconf("SC_PHYS_PAGES") * os.sysconf("SC_PAGE_SIZE") / 2**30, 1)
    with closing(psycopg2.connect(args.database_url)) as connection:
        info["postgresql"] = connection.get_parameter_status("server_version")
    with redis.Redis.from_url(args.redis_url) as client:
        info["redis"] = client.info("server")["redis_version"]
    return info


def count_candles(cursor):
    cursor.execute("SELECT count(*) FROM candles_1m")
    return cursor.fetchone()[0]


# Where a sampled stack was. The first match from the innermost frame outward wins.
STAGES = (
    ("metrics endpoint", ("generate_latest", "ThreadingWSGIServer", "process_request_thread")),
    ("Kafka commit", ("commit", "_commit_safe_offsets")),
    ("Redis write", ("publish_to_redis",)),
    ("PostgreSQL write", ("_write",)),
    ("JSON decoding", ("loads",)),
    ("Pydantic validation", ("model_validate", "model_validate_json")),
    ("trade time check", ("validate_record_times", "record_time")),
    ("duplicate check", ("observe",)),
    ("indicator arithmetic", ("snapshot",)),
    ("candle arithmetic", ("add_trade", "due", "bounds", "saved", "minute_bucket")),
    ("metric counters", ("inc", "labels", "_report_decisions")),
    ("offset tracking", ("defer_until_durable", "committable", "defer")),
    ("other work per trade", ("process_trade", "_parse", "_process_partition", "_process_batch")),
    ("Kafka fetch and event loop", ("_run_once", "run_forever")),
)


def stages(path):
    """Share of a py-spy recording spent in each stage, in percent."""
    counts = {}
    for line in Path(path).read_text().splitlines():
        stack, samples = line.rsplit(" ", 1)
        names = [frame.split(" (")[0].rsplit(".", 1)[-1] for frame in stack.split(";")]
        stage = next((label for name in reversed(names) for label, known in STAGES if name in known), "other")
        counts[stage] = counts.get(stage, 0) + int(samples)
    total = sum(counts.values())
    return {stage: round(100 * n / total, 1) for stage, n in sorted(counts.items(), key=lambda item: -item[1])}


# One run.


class Run:
    def __init__(self, args, number):
        self.args = args
        self.name = "flux_load_" + uuid4().hex
        self.seed = args.seed + number
        self.dsn = local_dsn(args.bootstrap_server, args.database_url, self.name)
        per_second = args.rate // args.trades_per_message
        # A burst sends for a third of the time, and a twentieth as fast for the other two.
        share = 1 if args.shape == "steady" else (1 + 2 / QUIET) / 3
        count = int(per_second * args.seconds * share)
        # Messages carry their planned time, so choose the start before the generator builds them.
        # Generous, because a generator that is not ready in time ends the run.
        self.build_seconds = 8 + count * args.trades_per_message * (120e-6 if args.publisher == "real" else 25e-6)
        self.per_second, self.count = per_second, count
        names = worker_names(args.roles, args.workers)
        self.ports = {name: args.metrics_port + index for index, name in enumerate(names)}
        self.workers, self.children, self.kills, self.threads = {}, [], [], []
        self.shift_ms = 0
        self.folder = Path(tempfile.mkdtemp(prefix="flux-load-"))

    def execute(self):
        for port in self.ports.values():
            # Another worker on this port would answer for ours.
            with socket.socket() as probe:
                if probe.connect_ex(("127.0.0.1", port)) == 0:
                    raise RuntimeError(f"Port {port} is in use. Choose another --metrics-port")
        asyncio.run(create_topic(self.args.bootstrap_server, self.name, self.args.partitions))
        with closing(psycopg2.connect(self.dsn)) as connection, connection.cursor() as cursor:
            connection.autocommit = True
            cursor.execute(f"CREATE SCHEMA {self.name}")
            try:
                create_tables(cursor)
                return self.measure(cursor)
            finally:
                for child in (*self.workers.values(), *self.children):
                    if child.poll() is None:
                        child.kill()
                    child.wait(5)
                for thread in self.threads:
                    thread.stop.set()
                    thread.join(5)
                self.remove(cursor)

    def remove(self, cursor):
        """Delete only what this run made. Every name contains its random suffix."""
        cursor.execute(f"DROP SCHEMA {self.name} CASCADE")
        with redis.Redis.from_url(self.args.redis_url) as client:
            for venue in venues(self.name):
                for key in client.scan_iter(f"*:{venue}:*", count=1000):
                    client.delete(key)
        with suppress(Exception):
            asyncio.run(remove_kafka_names(self.args.bootstrap_server, self.name))
        shutil.rmtree(self.folder)

    def start_worker(self, name):
        env = dict(
            os.environ,
            DATABASE_URL=self.dsn,
            REDIS_URL=self.args.redis_url,
            KAFKA_BOOTSTRAP_SERVERS=self.args.bootstrap_server,
            SUPPORTED_EXCHANGES=",".join(venues(self.name)),
            WORKER_NAME=name,  # For workers that keep a fixed name in their group.
        )
        plan = dict(name=self.name, role=role_of(name), port=self.ports[name])
        self.workers[name] = spawn("worker", plan, env=env)

    def wait_for_workers(self):
        self.partitions = wait_for_partitions(self.workers, self.scraper, self.args.partitions)

    def copies(self, role):
        return copies(self.ports, role)

    def share(self, name):
        """The numbers of the messages this worker reads: those in its partitions, in send order.

        Its nth message was due at the time of the nth number, so a worker that
        falls behind is not hidden by faster ones on the other partitions.
        """
        mine = set(self.partitions[name])
        return array("q", (index for index, partition in enumerate(self.placed) if partition in mine))

    def kill(self, role, cursor):
        """SIGKILL a worker and start another at once, as a supervisor without a delay would."""
        process = self.workers[role]
        kill = {"role": role, "at": time.time_ns()}
        process.kill()
        if process.wait(5) != -signal.SIGKILL:
            raise RuntimeError(f"{role} did not die from SIGKILL")
        kill["dead"] = time.time_ns()
        if "candles" in self.ports:
            cursor.execute("SELECT count(*) FROM candles_1m GROUP BY timestamp ORDER BY timestamp DESC LIMIT 1")
            kill["newest_minute_rows"] = (cursor.fetchone() or (0,))[0]
        # Nobody else commits for this group until the new worker joins it.
        kill["offset"] = asyncio.run(committed(self.args.bootstrap_server, f"{self.name}_{ROLES[role]}"))
        self.kills.append(kill)
        self.start_worker(role)

    def check_alive(self):
        if not all(thread.is_alive() for thread in self.threads):
            raise RuntimeError("An observer thread failed")
        for role, process in self.workers.items():
            if process.poll() is not None:
                raise RuntimeError(f"{role} exited with status {process.returncode}")

    def load(self, cursor):
        """Wait out the load. Kill workers at seeded random moments, one in each equal slice of the run."""
        args = self.args
        rng = random.Random(self.seed)
        width = (args.seconds - args.warmup) / max(1, len(args.kill))
        slots = [
            (args.warmup + (index + rng.random() * args.kill_window) * width, role)
            for index, role in enumerate(args.kill)
        ]
        for offset, role in [*slots, (args.seconds, None)]:
            while time.time_ns() < self.schedule.start_ns + offset * 1e9:
                self.check_alive()
                if self.generator.poll():
                    raise RuntimeError("Generator failed")
                time.sleep(0.02)
            if role and args.kill_during_write:
                # Wait for the first new row of the next minute, then kill among the inserts that follow.
                before = stored = count_candles(cursor)
                while stored == before:
                    self.check_alive()
                    stored = count_candles(cursor)
            if role:
                self.kill(role, cursor)

    def profile(self):
        """Sample the thread that holds the interpreter lock. This slows the workers, so never publish such timings."""
        seconds = str(int(self.args.seconds - self.args.warmup - 2))
        return {
            role: subprocess.Popen(
                ["py-spy", "record", "--pid", str(process.pid), "--duration", seconds, "--rate", "200"]
                + ["--gil", "--format", "raw", "--output", str(self.folder / role)],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
            for role, process in self.workers.items()
        }

    def positions(self, role):
        """(time, messages done) samples across restarts.

        In a fresh topic with one partition the messages have the order in which they
        were sent. With the real publisher the four exchanges can interleave a few
        messages differently.
        """
        kills = [kill for kill in self.kills if kill["role"] == role]
        for sample in self.scraper.samples[role]:
            base = 0
            for kill in kills:
                if sample["asked"] > kill["dead"]:
                    base = kill["base"]
                elif sample["at"] > kill["at"]:
                    break  # Asked before the kill and answered after it.
            else:
                yield sample["at"], base + sample["consumed"]

    def finished(self, role):
        """The copies of a worker have read every message between them."""
        places = [[place for _, place in self.positions(name)][-1:] for name in self.copies(role)]
        return sum(sum(places, [])) >= self.count

    def measure(self, cursor):
        args = self.args
        for role in self.ports:
            self.start_worker(role)
        self.scraper = Scraper(self.ports)
        self.wait_for_workers()
        self.threads = [self.scraper]
        if "candles" in self.ports:
            self.threads.append(CandleWatch(self.dsn))
        for thread in self.threads:
            thread.start()

        start_ms = int((time.time() + self.build_seconds) * 1000)
        if args.boundary_after:
            self.shift_ms = -(start_ms + int(args.boundary_after * 1000)) % 60_000
        timetable = (start_ms * 1_000_000, self.count, self.per_second, args.shape)
        self.schedule = schedule = Schedule(*timetable)
        workload = (self.seed, self.count, args.trades_per_message, args.rate, start_ms, self.shift_ms, args.shape)
        plan = dict(
            name=self.name,
            server=args.bootstrap_server,
            redis=args.redis_url,
            poll_ms=args.redis_poll_ms,
            publisher=args.publisher,
            connections=args.connections,
            partitions=args.partitions,
            workload=workload,
            shift_ms=self.shift_ms,
            schedule=timetable,
            start_ns=schedule.start_ns,
        )
        sent_file, seen_file = self.folder / "sent.json", self.folder / "seen.bin"
        self.generator = spawn("generate", {**plan, "output": str(sent_file)})
        observer = spawn("observe", {**plan, "output": str(seen_file)}, stdout=subprocess.PIPE)
        self.children = [self.generator, observer]

        clock = time.time_ns() - time.monotonic_ns()
        warm_ns = schedule.start_ns + int(args.warmup * 1e9)
        while time.time_ns() < warm_ns:
            time.sleep(0.05)
        load_average = os.getloadavg()[0]
        pids = {**args.service_pids, **{name: process.pid for name, process in self.workers.items()}}
        used_before = cpu_seconds(pids.values())
        cpu_before = cpu_times()
        profilers = self.profile() if args.profile else {}
        self.load(cursor)
        cpu_after, window = cpu_times(), (time.time_ns() - warm_ns) / 1e9
        used = cpu_seconds(pids.values())
        drain_until = time.monotonic() + args.drain
        if self.generator.wait(args.drain):
            raise RuntimeError("Generator failed")
        if self.kills:
            offsets = [kill["offset"] for kill in self.kills]
            counts = asyncio.run(messages_before(args.bootstrap_server, self.name, offsets))
            for kill in self.kills:
                kill["base"] = counts[kill["offset"]]
        while time.monotonic() < drain_until and not all(self.finished(role) for role in args.roles):
            self.check_alive()
            time.sleep(0.2)

        names = markets(self.name)
        result = {
            "rate": args.rate,
            "shape": args.shape,
            "publisher": args.publisher,
            "partitions": args.partitions,
            "workers_per_group": args.workers[0]
            if len(set(args.workers)) == 1
            else dict(zip(args.roles, args.workers, strict=True)),
            "trades_per_message": args.trades_per_message,
            "seconds": args.seconds,
            "warmup_seconds": args.warmup,
            "seed": self.seed,
            "started": datetime.fromtimestamp(start_ms / 1000, PACIFIC).isoformat(timespec="seconds"),
            "trades_sent": self.count * args.trades_per_message,
            # What else the machine was doing, together with the start of this run.
            "load_average_at_start": round(load_average, 1),
        }
        if args.publisher == "real":
            result["connections"] = args.connections
        if "candles" in self.ports:
            result.update(self.check_candles(cursor, names, workload, start_ms))
        result["final_redis_values"] = self.check_redis(names, workload)

        observer.terminate()
        result["observer"] = json.loads(observer.communicate(timeout=60)[0])
        clock = abs(time.time_ns() - time.monotonic_ns() - clock) / 1e6
        for thread in self.threads:
            thread.stop.set()
            thread.join(5)
        for role, process in self.workers.items():
            process.terminate()
            if process.wait(20):
                raise RuntimeError(f"{role} failed on shutdown")

        first = int(args.warmup * self.per_second)
        if "quotes" in self.ports:
            result.update(self.redis_delay(workload, seen_file, first))
        sent = json.loads(sent_file.read_text())
        begun, acknowledged = send_delays(sent["log"], schedule, first)
        result["generator"] = {
            "send_began_ms": begun,
            "acknowledged_ms": acknowledged,
            "cpu_cores": round(sent["cpu_seconds"] / args.seconds, 2),
        }
        result["workers"] = {role: self.describe(role, warm_ns) for role in args.roles}
        if not self.kills:
            result["kept_up"] = all(entry["kept_up"] for entry in result["workers"].values())
        result["clock_step_ms"] = round(clock, 3)
        if not self.kills:
            result["cpu_cores"] = {
                name: round((used[pid] - used_before[pid]) / window, 2) for name, pid in pids.items()
            }
            for role, entry in result["workers"].items():
                # Other programs slow a worker down but hardly change this, so it compares runs on a busy machine.
                cores = sum(result["cpu_cores"][name] for name in self.copies(role))
                entry["cpu_us_per_trade"] = round(1e6 * cores / max(1, entry["trades_per_second"]), 1)
        if cpu_before and cpu_after:
            result["machine_cpu_cores"] = round((cpu_after[0] - cpu_before[0]) / window, 2)
            result["stolen_cpu_cores"] = round((cpu_after[1] - cpu_before[1]) / window, 3)
        if self.kills:
            result["kills"] = [self.recovery(kill) for kill in self.kills]
        if profilers:
            for profiler in profilers.values():
                if profiler.wait(60):
                    raise RuntimeError("py-spy failed. Install it and allow it to trace processes")
            result["profile_percent"] = {role: stages(self.folder / role) for role in profilers}
        return result

    def check_candles(self, cursor, names, workload, start_ms):
        watch = self.threads[1]
        args = self.args
        # No watermark ends the last minute, so the clock closes it after CLOCK_WAIT.
        last_ms = start_ms + self.shift_ms + int(args.seconds * 1000)
        closed = last_ms // 60_000 + 1
        if args.boundary_after:  # Stamped ahead of the clock, so only a watermark can close a minute.
            closed = (last_ms - 1000 - GRACE * 1000) // 60_000
        oracle = Oracle()
        for market, trades, _ in messages(*workload):
            oracle.add(market, trades)
        everything = oracle.candles(names)
        by_clock = 0
        while True:
            # A long backlog can outlast the time by which the trades were stamped ahead.
            # Then the worker ends one more minute by the clock, and rightly so.
            closed = max(closed, by_clock)
            limit = datetime.fromtimestamp(closed * 60, UTC)
            expected = {key: row for key, row in everything.items() if key[2] < limit}
            deadline = max(time.time(), limit.timestamp() - self.shift_ms / 1000 + CLOCK_WAIT) + 20
            while time.time() < deadline and not expected.keys() <= watch.seen.keys():
                self.check_alive()
                time.sleep(0.1)
            time.sleep(1.5)  # Longer than one idle poll, so a stray extra candle would show.
            candles = check_table(expected, cursor)
            by_clock = int(time.time() - CLOCK_WAIT) // 60
            if by_clock <= closed:
                break
        # All markets of a minute are written in one burst: one delay per minute, until the last is readable.
        # Only minutes whose end and grace time fell inside the load count.
        ends = {}
        for key, at in watch.seen.items():
            end = (key[2] + timedelta(minutes=1)).timestamp() * 1000 - self.shift_ms
            if start_ms + args.warmup * 1000 < end < start_ms + (args.seconds - GRACE - 1) * 1000:
                ends[end] = max(ends.get(end, 0), round(at / 1e9 - end / 1000, 3))
        return {"candles": candles, "minute_end_to_last_candle_s": [ends[end] for end in sorted(ends)]}

    def check_redis(self, names, workload):
        """Compare the final value of every market with the workload: last trade, and the mean of the last five."""
        last = {}
        where = [partition_of(name, self.args.partitions) for name in names]
        self.placed = array("H")
        for market, trades, repeated in messages(*workload):
            self.placed.append(where[market])
            if not repeated:
                last[market] = [*last.get(market, []), *trades][-5:]
        fields = []
        for market, trades in last.items():
            place = ":".join(names[market])
            if "quotes" in self.ports:
                fields.append((f"crypto:{place}:price", trades[-1][2] / 100))
                fields.append((f"crypto:{place}:last_size", trades[-1][3] / SIZE_SCALE))
            if "indicators" in self.ports:
                fields.append((f"indicator:{place}:sma_5", sum(trade[2] for trade in trades) / 100 / len(trades)))
        if not fields:
            return {"expected": 0, "correct": 0}
        with redis.Redis.from_url(self.args.redis_url) as client:
            values = client.mget([key for key, _ in fields])
        correct = sum(
            value is not None and isclose(float(value), want, rel_tol=1e-12)
            for value, (_, want) in zip(values, fields, strict=True)
        )
        return {"expected": len(fields), "correct": correct}

    def redis_delay(self, workload, path, first):
        raw = array("q")
        raw.frombytes(path.read_bytes())
        third = len(raw) // 3
        observations = raw[:third], raw[third : 2 * third], raw[2 * third :]
        half = (first + self.count) // 2
        early, late, unread = array("d"), array("d"), 0
        for index, delay in redis_delays(messages(*workload), observations, self.schedule):
            if delay is None:
                unread += 1
            elif index >= first:
                (early if index < half else late).append(delay)
        delays = summary([*early, *late])
        if early and late:
            delays["p99_halves"] = [summary(part)["p99"] for part in (early, late)]
        return {"redis_delay_ms": delays, "messages_never_readable": unread}

    def describe(self, role, warm_ns):
        """One group of workers. It has kept up only if each of its workers has."""
        parts = [self.describe_copy(name, warm_ns) for name in self.copies(role)]
        parts = [part for part in parts if part]  # A copy without a partition has nothing to do.
        finished = [part["seconds_to_finish_after_load"] for part in parts]
        result = {
            "kept_up": all(part["kept_up"] for part in parts),
            "most_seconds_behind": max(part["most_seconds_behind"] for part in parts),
            "seconds_to_finish_after_load": None if None in finished else max(finished),
        }
        for field in ("late_trades", "dead_letters", "candle_writes_at_least", "trades_per_second"):
            if field in parts[0]:
                result[field] = sum(part[field] for part in parts)
        if "level_after_jump_s" in parts[0]:
            level = [part["level_after_jump_s"] for part in parts]
            result["level_after_jump_s"] = None if None in level else max(level)
        for field in ("cpu_cores", "memory_mib"):
            if found := [part[field] for part in parts if field in part]:
                result[field] = found[0] if len(found) == 1 else found
        return result

    def describe_copy(self, role, warm_ns):
        """One worker process, measured against the messages of its own partitions."""
        end_ns = self.schedule.end_ns
        share = self.share(role)
        if not share:
            return None
        count = len(share)
        share.append(self.count)
        positions = [(at, min(place, count)) for at, place in self.positions(role)]
        samples = self.scraper.samples[role]
        window = [(at, place) for at, place in positions if warm_ns <= at <= end_ns]
        inside = [sample for sample in samples if warm_ns <= sample["at"] <= end_ns]
        behind = [self.schedule.behind(at, share[place]) for at, place in window]
        halves = [sorted(part) for part in (behind[: len(behind) // 2], behind[len(behind) // 2 :])]
        growth = percentile(halves[1], 0.5) - percentile(halves[0], 0.5)
        finished = next((at for at, place in positions if place >= count), None)
        result = {
            # Never a second behind, and not falling further behind as the run goes on.
            "kept_up": max(behind) <= BEHIND_LIMIT and growth <= BEHIND_LIMIT / 4,
            "most_seconds_behind": round(max(behind), 2),
            "seconds_to_finish_after_load": round((finished - end_ns) / 1e9, 1) if finished else None,
            "late_trades": max(sample["late"] for sample in samples),
            "dead_letters": max(sample["dead_letters"] for sample in samples),
        }
        if self.args.shape == "burst":  # The jump is where the warm-up ends.
            after = [(at, self.schedule.behind(at, share[place])) for at, place in positions if at > warm_ns]
            still = [at for at, seconds in after if seconds > BEHIND_LIMIT / 2]
            level = next((at for at, _ in after if not still or at > still[-1]), None)
            result["level_after_jump_s"] = round((level - warm_ns) / 1e9, 1) if still and level else 0.0
            if still and not level:
                result["level_after_jump_s"] = None
        if role.startswith("candles"):
            # Lost with each killed process: writes after its last scrape. So this is a lower bound.
            writes = [sample["candle_writes"] for sample in samples]
            falls = [a for a, b in zip(writes, writes[1:], strict=False) if b < a]
            result["candle_writes_at_least"] = sum(falls) + writes[-1]
        if not any(kill["role"] == role for kill in self.kills):
            (began, low), (ended, high) = window[0], window[-1]
            seconds = (ended - began) / 1e9
            result["trades_per_second"] = round((high - low) * self.args.trades_per_message / seconds)
            if inside[0]["cpu"] is not None:
                result["cpu_cores"] = round((inside[-1]["cpu"] - inside[0]["cpu"]) / seconds, 2)
        # Missing on macOS, and in an answer from a process that is being killed.
        if memory := [sample["memory"] for sample in samples if sample["memory"]]:
            result["memory_mib"] = {"start": round(memory[0] / 2**20), "peak": round(max(memory) / 2**20)}
        return result

    def recovery(self, kill):
        """Seconds from SIGKILL until the new worker reads and until it is level with the schedule."""
        next_kill = min(
            (other["at"] for other in self.kills if other["role"] == kill["role"] and other["at"] > kill["at"]),
            default=float("inf"),
        )
        positions = list(self.positions(kill["role"]))
        before = [place for at, place in positions if at <= kill["at"]]
        # The new process answers before it joins its group. Only count it from its first message.
        after = [(at, place) for at, place in positions if kill["dead"] < at < next_kill and place > kill["base"]]
        level = next((at for at, place in after if self.schedule.behind(at, place) <= BEHIND_LIMIT / 2), None)

        def since(at):
            return None if at is None else round((at - kill["at"]) / 1e9, 1)

        result = {
            "role": kill["role"],
            "seconds_into_load": round((kill["at"] - self.schedule.start_ns) / 1e9, 1),
            "second_of_minute": round((kill["at"] / 1e9 + self.shift_ms / 1000) % 60, 1),
            # From the last scrape before the kill, so up to half a second of trades short.
            "trades_read_again_at_least": max(0, before[-1] - kill["base"]) * self.args.trades_per_message,
            "reading_after_s": since(after[0][0]) if after else None,
            "caught_up_after_s": since(level),
        }
        if self.args.kill_during_write:
            result["rows_of_that_minute_stored_at_kill"] = kill["newest_minute_rows"]
        return result


def problems(result):
    """Reasons to distrust the pipeline. Falling behind is a finding and not listed here."""
    found = []
    candles = result.get("candles")
    if candles and not candles["expected"] == candles["stored"] == candles["correct"] > 0:
        found.append(f"candles do not match: {candles}")
    if candles and candles["wrong_and_not_marked"]:
        found.append("a wrong candle claims to be complete")
    if result.get("messages_never_readable"):
        found.append(f"{result['messages_never_readable']} messages never became readable in Redis")
    final = result["final_redis_values"]
    if final["correct"] != final["expected"]:
        found.append(f"final Redis values do not match: {final}")
    for role, entry in result["workers"].items():
        if entry["seconds_to_finish_after_load"] is None or entry["late_trades"] or entry["dead_letters"]:
            found.append(f"{role} did not process every message: {entry}")
    return found


def warnings(result):
    """Reasons to distrust the timings."""
    found = []
    if result["publisher"] == "batched" and result["generator"]["send_began_ms"]["p99"] > GENERATOR_LIMIT_MS:
        found.append("the generator ran late")
    if result["clock_step_ms"] > 1:
        found.append("the clock was adjusted during the run")
    return found


def parse(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bootstrap-server", default="127.0.0.1:9092")
    parser.add_argument("--database-url")
    parser.add_argument("--redis-url", default="redis://127.0.0.1:6379")
    parser.add_argument(
        "--native", action="store_true", help="start Kafka, PostgreSQL and Redis for this test and remove them after it"
    )
    parser.add_argument("--native-folder", type=Path, help="where their temporary folder goes")
    parser.add_argument("--metrics-port", type=int, default=18100, help="first of the free ports, one for each worker")
    parser.add_argument(
        "--rate", type=int, nargs="+", default=[1000], help="trades a second. With several, the rates take turns"
    )
    parser.add_argument(
        "--shape",
        choices=("steady", "burst"),
        default="steady",
        help="burst: a third of the time at a twentieth of the rate, then a jump to all of it, then quiet again",
    )
    parser.add_argument("--partitions", type=int, default=1)
    parser.add_argument(
        "--workers",
        type=int,
        nargs="+",
        default=[1],
        help="processes in each group, which share the partitions: one number for all, or one for each role",
    )
    parser.add_argument("--trades-per-message", type=int, default=1)
    parser.add_argument(
        "--publisher",
        choices=("batched", "real"),
        default="batched",
        help="batched outruns the workers. real uses the production publish()",
    )
    parser.add_argument("--connections", type=int, default=VENUES, help="for the real publisher, over four exchanges")
    parser.add_argument("--roles", nargs="+", choices=list(ROLES), default=list(ROLES), help="workers to run")
    parser.add_argument("--seconds", type=float, default=140)
    parser.add_argument("--warmup", type=float, default=10, help="seconds left out of the timings")
    parser.add_argument("--drain", type=float, default=300, help="seconds allowed to finish after the load")
    parser.add_argument("--runs", type=int, default=1)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--redis-poll-ms", type=float, default=2)
    parser.add_argument("--kill", nargs="*", choices=list(ROLES), default=[], help="one SIGKILL per role listed")
    parser.add_argument("--kill-window", type=float, default=0.4, help="part of each slice a kill can fall in")
    parser.add_argument(
        "--kill-during-write", action="store_true", help="hold each kill until the first new candle is visible"
    )
    parser.add_argument(
        "--boundary-after",
        type=float,
        default=0,
        help="stamp trades up to a minute ahead so a minute ends this many seconds into the load. "
        "The worker's wall-clock closing cannot happen then, so do not use it to study a late publisher",
    )
    parser.add_argument("--profile", action="store_true", help="add py-spy samples of each worker")
    parser.add_argument("--output", type=Path, help="add the runs to this JSON file")
    parser.add_argument("--section", default="runs", help="list in the output file that receives the runs")
    args = parser.parse_args(argv)
    if args.native == bool(args.database_url):
        parser.error("Give either --native or --database-url")
    args.service_pids = {}
    if not args.native:
        validate_targets(args.bootstrap_server, args.redis_url)
    for rate in args.rate:
        if rate % args.trades_per_message or (args.shape == "burst" and rate % (QUIET * args.trades_per_message)):
            parser.error(f"--rate must be a multiple of --trades-per-message, and of {QUIET} times that for a burst")
    if not set(args.kill) <= set(args.roles):
        parser.error("--kill needs a role that runs")
    if len(args.workers) == 1:
        args.workers = args.workers * len(args.roles)
    if len(args.workers) != len(args.roles):
        parser.error("--workers takes one number, or one for each of --roles")
    if args.kill and (args.partitions, {*args.workers}, args.shape) != (1, {1}, "steady"):
        parser.error("--kill works with one partition, one worker for each group and a steady load")
    if args.connections < VENUES or args.connections % VENUES or args.connections > MARKETS:
        parser.error(f"--connections must be a multiple of {VENUES}, up to {MARKETS}")
    if args.shape == "burst":
        args.warmup = args.seconds / 3  # Measure from the jump.
    return args


def main(argv=None):
    args = parse(argv)
    if not args.native:
        return run_all(args)
    # A plain "kill" must still stop the services.
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(143))
    with native_services(args.native_folder) as services:
        vars(args).update(services)
        return run_all(args)


def run_all(args):
    failed = False
    for number in range(args.runs):
        for rate in args.rate:
            result = Run(argparse.Namespace(**{**vars(args), "rate": rate}), number).execute()
            result["problems"], result["warnings"] = problems(result), warnings(result)
            failed |= bool(result["problems"])
            print(json.dumps(result), flush=True)
            if args.output:
                report = json.loads(args.output.read_text()) if args.output.exists() else {"machine": machine(args)}
                report.setdefault(args.section, []).append(result)
                args.output.write_text(json.dumps(report, indent=1) + "\n")
    return int(failed)


if __name__ == "__main__":
    sys.exit(main())
