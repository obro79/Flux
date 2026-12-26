"""Load the real workers through local Kafka at a fixed rate, then check every candle in PostgreSQL."""

import argparse
import asyncio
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
from contextlib import closing, suppress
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
from aiokafka import AIOKafkaProducer
from aiokafka.admin import AIOKafkaAdminClient

from scripts.benchmark import machine as system
from scripts.recovery_smoke import local_dsn
from scripts.snapshot_smoke import create_topic, validate_targets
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
PACIFIC = ZoneInfo("America/Los_Angeles")


# Workload. The generator and the checker each call messages() with the same seed.


def messages(seed, count, per_message, rate, start_ms, shift_ms=0):
    """Yield (market, trades, repeated) in send order. A trade is (id, ms, cents, units, side).

    The size carries the trade's position within its market in the last eight
    decimals, so one Redis value says exactly how far a worker has come.
    """
    rng = random.Random(seed)
    cents = [rng.randrange(10_000, 5_000_000) for _ in range(MARKETS)]
    position = [0] * MARKETS
    interval = 1000 * per_message / rate
    number = 0
    previous = None
    for index in range(count):
        if previous and index % REPEAT_EVERY == REPEAT_EVERY - 1:
            yield *previous, True
            continue
        due = start_ms + shift_ms + int(index * interval)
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
    return time.time_ns() // 1_000_000 + plan["workload"][-1]


def watermark(venue, ms):
    """The record with which an exchange's feed says how far it is complete. One a second, as in production."""
    through = datetime(1970, 1, 1, tzinfo=UTC) + timedelta(milliseconds=ms)
    return Watermark(exchange=venue, through=through).model_dump_json().encode()


async def send_batched(plan, names, workload, log):
    """Put all messages that are due into one Kafka batch. Cheap enough to outrun every worker."""
    encode = encoder(names)
    payloads = [(market_key(*names[market]), encode(market, trades)) for market, trades, _ in workload]
    start, per_second = plan["start_ns"], plan["messages_per_second"]
    marked = start
    acknowledgements = []
    async with AIOKafkaProducer(
        bootstrap_servers=plan["server"], enable_idempotence=True, max_batch_size=900_000
    ) as producer:
        await ready(plan, producer)
        sent = 0
        while sent < len(payloads):
            now = time.time_ns()
            due = min(len(payloads), (now - start) * per_second // 1_000_000_000 + 1)
            if due <= sent:
                await asyncio.sleep(max(TICK, (start - now) / 1e9))
                continue
            batch = producer.create_batch()
            entry = [sent, sent, 0, 0]
            while sent < due:
                key, value = payloads[sent]
                if batch.append(key=key, value=value, timestamp=stamp(plan)) is None:
                    break
                sent += 1
            if sent == due and (now - marked >= 1_000_000_000 or sent == len(payloads)):
                marked = now
                for venue in venues(plan["name"]):
                    value = watermark(
                        venue, start // 1_000_000 + (sent - 1) * 1000 // per_second + plan["workload"][-1]
                    )
                    batch.append(key=venue.encode(), value=value, timestamp=stamp(plan))
            entry[1] = sent
            log.append(entry)
            acknowledged = await producer.send_batch(batch, plan["name"], partition=0)
            entry[2] = time.time_ns()
            acknowledged.add_done_callback(lambda _, entry=entry: entry.__setitem__(3, time.time_ns()))
            acknowledgements.append(acknowledged)
        await asyncio.gather(*acknowledgements)  # Raises if Kafka refused a batch.
        await asyncio.sleep(0)


async def send_as_ingestion(plan, names, workload, log):
    """Use the production publish(): one connection per exchange, one unacknowledged message on each."""
    from services.ingestion.exchanges.base import BaseExchange

    class Venue(BaseExchange):
        websocket_url = "never opened"
        subscriptions = normalize = None

        def __init__(self, name):
            self.name = name
            super().__init__(plan["server"])

    class OneTopic:
        """publish() names the production topic. Send to this run's topic instead."""

        def __init__(self, producer):
            self.producer = producer

        async def send_and_wait(self, _, value, key):
            return await self.producer.send_and_wait(plan["name"], value, key=key, timestamp_ms=stamp(plan))

        async def send(self, _, value, key):
            return await self.producer.send(plan["name"], value, key=key, timestamp_ms=stamp(plan))

    queues = {venue: [] for venue in venues(plan["name"])}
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
        queues[venue].append((index, MarketTradeMessage.from_trades(exchange=venue, trades=models)))
    schedule = Schedule(plan["start_ns"], 0, plan["messages_per_second"])

    async def run(venue, queue):
        adapter = Venue(venue)
        async with AIOKafkaProducer(bootstrap_servers=plan["server"], enable_idempotence=True) as producer:
            await ready(plan, producer)
            marked = plan["start_ns"]
            for index, message in queue:
                while (wait := schedule.due(index) - time.time_ns()) > 0:
                    await asyncio.sleep(wait / 1e9)
                began = time.time_ns()
                await adapter.publish(OneTopic(producer), message)
                log.append((index, index + 1, began, time.time_ns()))
                if schedule.due(index) - marked >= 1_000_000_000 or message is queue[-1][1]:
                    marked = schedule.due(index)
                    value = watermark(venue, marked // 1_000_000 + plan["workload"][-1])
                    await producer.send_and_wait(plan["name"], value, timestamp_ms=stamp(plan))

    async with asyncio.TaskGroup() as group:
        for venue, queue in queues.items():
            group.create_task(run(venue, queue))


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
        totals = {}
        for name, labels, value in self.METRIC.findall(text):
            if 'result="late"' in (labels or ""):
                name += "_late"
            totals[name] = totals.get(name, 0) + float(value)
        return {
            "asked": asked,
            "at": now,
            "assigned": "consumer_lag" in totals,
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


async def committed(server, group):
    admin = AIOKafkaAdminClient(bootstrap_servers=server)
    try:
        await admin.start()
        offsets = await admin.list_consumer_group_offsets(group)
        return next((entry.offset for entry in offsets.values()), 0)
    finally:
        await admin.close()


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
    for *key, opened, high, low, close, volume, trades, vwap in rows:
        key = tuple(key)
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
        "stored": len(rows),
        "correct": len(rows) - len(repeated) - len(unexpected) - len(wrong),
        "missing": len(missing),
        "twice": len(repeated),
        "unexpected": len(unexpected),
        "wrong": len(wrong),
    }


class Schedule:
    """Planned send times. A worker's delay is measured against these, not against actual sends."""

    def __init__(self, start_ns, count, messages_per_second):
        self.start_ns, self.count, self.rate = start_ns, count, messages_per_second
        self.end_ns = self.due(count)

    def due(self, index):
        return self.start_ns + index * 1_000_000_000 // self.rate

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


def machine(args):
    from services.consumer.indicators import MOMENTS_BACKEND

    info = dict(system(), indicator_backend=MOMENTS_BACKEND)
    with suppress(OSError):
        info["memory_gib"] = round(
            int(re.search(r"MemTotal:\s+(\d+)", Path("/proc/meminfo").read_text())[1]) / 2**20, 1
        )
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
    ("Pydantic validation", ("model_validate",)),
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
        count = int(per_second * args.seconds)
        # Messages carry their planned time, so choose the start before the generator builds them.
        self.build_seconds = 4 + count * args.trades_per_message * (50e-6 if args.publisher == "real" else 15e-6)
        self.per_second, self.count = per_second, count
        self.ports = {role: args.metrics_port + index for index, role in enumerate(args.roles)}
        self.workers, self.children, self.kills, self.threads = {}, [], [], []
        self.shift_ms = 0
        self.folder = Path(tempfile.mkdtemp(prefix="flux-load-"))

    def execute(self):
        for port in self.ports.values():
            # Another worker on this port would answer for ours.
            with socket.socket() as probe:
                if probe.connect_ex(("127.0.0.1", port)) == 0:
                    raise RuntimeError(f"Port {port} is in use. Choose another --metrics-port")
        asyncio.run(create_topic(self.args.bootstrap_server, self.name))
        with closing(psycopg2.connect(self.dsn)) as connection, connection.cursor() as cursor:
            connection.autocommit = True
            cursor.execute(f"CREATE SCHEMA {self.name}")
            try:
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

    def start_worker(self, role):
        env = dict(
            os.environ,
            DATABASE_URL=self.dsn,
            REDIS_URL=self.args.redis_url,
            KAFKA_BOOTSTRAP_SERVERS=self.args.bootstrap_server,
            SUPPORTED_EXCHANGES=",".join(venues(self.name)),
        )
        self.workers[role] = spawn("worker", dict(name=self.name, role=role, port=self.ports[role]), env=env)

    def wait_for_workers(self):
        deadline = time.monotonic() + 45
        waiting = set(self.ports)
        while waiting:
            for role in list(waiting):
                if self.workers[role].poll() is not None:
                    raise RuntimeError(f"{role} exited while starting")
                with suppress(OSError):
                    if self.scraper.read(role)["assigned"]:
                        waiting.discard(role)
            if time.monotonic() > deadline:
                raise RuntimeError(f"No partition assigned to {sorted(waiting)}")
            time.sleep(0.1)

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
        offset = asyncio.run(committed(self.args.bootstrap_server, f"{self.name}_{ROLES[role]}"))
        # Every second of messages is followed by one watermark per exchange. Count only the messages.
        kill["base"] = round(offset * self.per_second / (self.per_second + VENUES))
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

        A fresh one-partition topic makes the offset of a message its number in
        send order. With the real publisher the four exchanges can interleave
        a few messages differently.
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
        return next((at for at, place in self.positions(role) if place >= self.count), None)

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
        self.schedule = schedule = Schedule(start_ms * 1_000_000, self.count, self.per_second)
        workload = (self.seed, self.count, args.trades_per_message, args.rate, start_ms, self.shift_ms)
        plan = dict(
            name=self.name,
            server=args.bootstrap_server,
            redis=args.redis_url,
            poll_ms=args.redis_poll_ms,
            publisher=args.publisher,
            workload=workload,
            start_ns=schedule.start_ns,
            messages_per_second=self.per_second,
        )
        sent_file, seen_file = self.folder / "sent.json", self.folder / "seen.bin"
        self.generator = spawn("generate", {**plan, "output": str(sent_file)})
        observer = spawn("observe", {**plan, "output": str(seen_file)}, stdout=subprocess.PIPE)
        self.children = [self.generator, observer]

        clock = time.time_ns() - time.monotonic_ns()
        warm_ns = schedule.start_ns + int(args.warmup * 1e9)
        while time.time_ns() < warm_ns:
            time.sleep(0.05)
        cpu_before = cpu_times()
        profilers = self.profile() if args.profile else {}
        self.load(cursor)
        cpu_after = cpu_times()
        drain_until = time.monotonic() + args.drain
        if self.generator.wait(args.drain):
            raise RuntimeError("Generator failed")
        while time.monotonic() < drain_until and not all(self.finished(role) for role in self.ports):
            self.check_alive()
            time.sleep(0.2)

        names = markets(self.name)
        result = {
            "rate": args.rate,
            "publisher": args.publisher,
            "trades_per_message": args.trades_per_message,
            "seconds": args.seconds,
            "warmup_seconds": args.warmup,
            "seed": self.seed,
            "started": datetime.fromtimestamp(start_ms / 1000, PACIFIC).isoformat(timespec="seconds"),
            "trades_sent": self.count * args.trades_per_message,
        }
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
        result["workers"] = {role: self.describe(role, warm_ns) for role in self.ports}
        if not self.kills:
            result["kept_up"] = all(entry["kept_up"] for entry in result["workers"].values())
        result["clock_step_ms"] = round(clock, 3)
        if cpu_before and cpu_after:
            window = args.seconds - args.warmup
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
        limit = datetime.fromtimestamp(closed * 60, UTC)
        expected = {key: row for key, row in oracle.candles(names).items() if key[2] < limit}
        deadline = max(time.time(), limit.timestamp() - self.shift_ms / 1000 + CLOCK_WAIT) + 20
        while time.time() < deadline and not expected.keys() <= watch.seen.keys():
            self.check_alive()
            time.sleep(0.1)
        time.sleep(1.5)  # Longer than one idle poll, so a stray extra candle would show.
        cursor.execute(
            "SELECT exchange, product_id, timestamp, open, high, low, close, volume, trades, vwap FROM candles_1m"
        )
        rows = cursor.fetchall()
        cursor.execute("SELECT count(*) FROM candles_1m WHERE complete")
        complete = cursor.fetchone()[0]
        # All markets of a minute are written in one burst: one delay per minute, until the last is readable.
        # Only minutes whose end and grace time fell inside the load count.
        ends = {}
        for key, at in watch.seen.items():
            end = (key[2] + timedelta(minutes=1)).timestamp() * 1000 - self.shift_ms
            if start_ms + args.warmup * 1000 < end < start_ms + (args.seconds - GRACE - 1) * 1000:
                ends[end] = max(ends.get(end, 0), round(at / 1e9 - end / 1000, 3))
        candles = {**compare(expected, rows), "complete": complete}
        return {"candles": candles, "minute_end_to_last_candle_s": [ends[end] for end in sorted(ends)]}

    def check_redis(self, names, workload):
        """Compare the final value of every market with the workload: last trade, and the mean of the last five."""
        last = {}
        for market, trades, repeated in messages(*workload):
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
        end_ns = self.schedule.end_ns
        samples = self.scraper.samples[role]
        window = [(at, place) for at, place in self.positions(role) if warm_ns <= at <= end_ns]
        inside = [sample for sample in samples if warm_ns <= sample["at"] <= end_ns]
        behind = [self.schedule.behind(at, place) for at, place in window]
        halves = [sorted(part) for part in (behind[: len(behind) // 2], behind[len(behind) // 2 :])]
        growth = percentile(halves[1], 0.5) - percentile(halves[0], 0.5)
        finished = self.finished(role)
        result = {
            # Never a second behind, and not falling further behind as the run goes on.
            "kept_up": max(behind) <= BEHIND_LIMIT and growth <= BEHIND_LIMIT / 4,
            "most_seconds_behind": round(max(behind), 2),
            "seconds_to_finish_after_load": round((finished - end_ns) / 1e9, 1) if finished else None,
            "late_trades": max(sample["late"] for sample in samples),
            "dead_letters": max(sample["dead_letters"] for sample in samples),
        }
        if role == "candles":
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
    parser.add_argument("--database-url", required=True)
    parser.add_argument("--redis-url", default="redis://127.0.0.1:6379")
    parser.add_argument("--metrics-port", type=int, default=18100, help="first of three free ports")
    parser.add_argument("--rate", type=int, default=1000, help="trades a second")
    parser.add_argument("--trades-per-message", type=int, default=1)
    parser.add_argument(
        "--publisher",
        choices=("batched", "real"),
        default="batched",
        help="batched outruns the workers. real uses the production publish(), one message at a time per exchange",
    )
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
    validate_targets(args.bootstrap_server, args.redis_url)
    if args.rate % args.trades_per_message:
        parser.error("--rate must be a multiple of --trades-per-message")
    if not set(args.kill) <= set(args.roles):
        parser.error("--kill needs a role that runs")
    return args


def main(argv=None):
    args = parse(argv)
    failed = False
    for number in range(args.runs):
        result = Run(args, number).execute()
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
