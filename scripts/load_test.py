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
from services.market_data.models import market_key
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
GRACE = 5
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
    """Send every message at its planned time. Never slow down when Kafka or a worker does."""
    names = markets(plan["name"])
    keys = [market_key(*name) for name in names]
    encode = encoder(names)
    stream = messages(*plan["workload"])
    payloads = [(keys[market], encode(market, trades)) for market, trades, _ in stream]
    # A collection over millions of payloads would pause the sender.
    gc.disable()
    start, count, per_second = plan["start_ns"], len(payloads), plan["messages_per_second"]
    log, acknowledgements = [], []
    async with AIOKafkaProducer(
        bootstrap_servers=plan["server"], enable_idempotence=True, max_batch_size=900_000
    ) as producer:
        await producer.partitions_for(plan["name"])
        if time.time_ns() > start:
            raise RuntimeError("The workload was not ready at its start time")
        cpu = time.process_time()
        sent = 0
        while sent < count:
            now = time.time_ns()
            due = min(count, (now - start) * per_second // 1_000_000_000 + 1)
            if due <= sent:
                await asyncio.sleep(max(TICK, (start - now) / 1e9))
                continue
            batch = producer.create_batch()
            while sent < due:
                key, value = payloads[sent]
                if batch.append(key=key, value=value, timestamp=now // 1_000_000) is None:
                    break
                sent += 1
            entry = [sent, 0, 0]
            log.append(entry)
            acknowledged = await producer.send_batch(batch, plan["name"], partition=0)
            entry[1] = time.time_ns()
            acknowledged.add_done_callback(lambda _, entry=entry: entry.__setitem__(2, time.time_ns()))
            acknowledgements.append(acknowledged)
        await asyncio.gather(*acknowledgements)  # Raises if Kafka refused a batch.
        await asyncio.sleep(0)
        cpu = time.process_time() - cpu
    Path(plan["output"]).write_text(json.dumps({"batches": log, "cpu_seconds": cpu}))


def observe(plan):
    """Poll Redis and note the first moment each new value could be read."""
    stopping = []
    signal.signal(signal.SIGTERM, lambda *_: stopping.append(True))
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
            time.sleep(TICK)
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
        with urllib.request.urlopen(f"http://127.0.0.1:{self.ports[role]}/metrics", timeout=5) as response:
            text = response.read().decode()
        now = time.time_ns()
        totals = {}
        for name, labels, value in self.METRIC.findall(text):
            if 'result="late"' in (labels or ""):
                name += "_late"
            totals[name] = totals.get(name, 0) + float(value)
        return {
            "at": now,
            "assigned": "consumer_lag" in totals,
            "consumed": int(totals.get("messages_consumed_total", 0)),
            "late": int(totals.get("candle_trades_total_late", 0)),
            "dead_letters": int(totals.get("dlq_messages_total", 0)),
            "memory": totals.get("process_resident_memory_bytes"),
            "cpu": totals.get("process_cpu_seconds_total"),
        }

    def run(self):
        while not self.stop.wait(SAMPLE):
            for role in self.ports:
                with suppress(OSError):  # The worker is down after a kill.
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


def send_delays(batches, schedule, first):
    """Milliseconds from planned send to the producer and to Kafka's acknowledgement, per message."""
    handed, acknowledged = array("d"), array("d")
    index = 0
    for end, handed_ns, acknowledged_ns in batches:
        for number in range(index, end):
            if number >= first:
                handed.append((handed_ns - schedule.due(number)) / 1e6)
                acknowledged.append((acknowledged_ns - schedule.due(number)) / 1e6)
        index = end
    return summary(handed), summary(acknowledged)


def cpu_times():
    """Busy and stolen CPU seconds for the machine. Linux only."""
    with suppress(OSError):
        fields = [int(x) / os.sysconf("SC_CLK_TCK") for x in Path("/proc/stat").read_text().split("\n")[0].split()[1:]]
        return sum(fields[:3]) + sum(fields[5:7]), fields[7]
    return None


def machine():
    info = dict(system())
    with suppress(OSError):
        info["memory_gib"] = round(
            int(re.search(r"MemTotal:\s+(\d+)", Path("/proc/meminfo").read_text())[1]) / 2**20, 1
        )
    return info


# One run.


class Run:
    def __init__(self, args, number):
        self.args = args
        self.name = "flux_load_" + uuid4().hex
        self.seed = args.seed + number
        self.dsn = local_dsn(args.bootstrap_server, args.database_url, self.name)
        self.messages_per_second = args.rate // args.trades_per_message
        self.count = int(self.messages_per_second * args.seconds)
        self.ports = {role: args.metrics_port + index for index, role in enumerate(ROLES)}
        self.workers = {}
        self.kills = []
        self.threads = []
        self.shift_ms = 0
        self.folder = Path(tempfile.mkdtemp(prefix="flux-load-"))

    def start_worker(self, role):
        env = dict(
            os.environ,
            DATABASE_URL=self.dsn,
            REDIS_URL=self.args.redis_url,
            KAFKA_BOOTSTRAP_SERVERS=self.args.bootstrap_server,
            SUPPORTED_EXCHANGES=",".join(venues(self.name)),
        )
        self.workers[role] = spawn("worker", dict(name=self.name, role=role, port=self.ports[role]), env=env)

    def kill(self, role):
        process = self.workers[role]
        at = time.time_ns()
        process.kill()
        if process.wait(5) != -signal.SIGKILL:
            raise RuntimeError(f"{role} did not die from SIGKILL")
        # Nobody else commits for this group until a new member joins.
        base = asyncio.run(committed(self.args.bootstrap_server, f"{self.name}_{ROLES[role]}"))
        self.kills.append({"role": role, "at": at, "base": base})
        self.start_worker(role)

    def wait_for_workers(self, scraper):
        deadline = time.monotonic() + 45
        waiting = set(self.ports)
        while waiting:
            for role in list(waiting):
                if self.workers[role].poll() is not None:
                    raise RuntimeError(f"{role} exited while starting")
                with suppress(OSError):
                    if scraper.read(role)["assigned"]:
                        waiting.discard(role)
            if time.monotonic() > deadline:
                raise RuntimeError(f"No partition assigned to {sorted(waiting)}")
            time.sleep(0.1)

    def positions(self, scraper, role):
        """(time, next message) samples. Offsets equal message numbers on this fresh one-partition topic."""
        kills = [kill for kill in self.kills if kill["role"] == role]
        for sample in scraper.samples[role]:
            base = 0
            for kill in kills:
                if sample["at"] > kill["at"]:
                    base = kill["base"]
            yield sample["at"], base + sample["consumed"]

    def position(self, scraper, role):
        return max(self.positions(scraper, role), default=(0, 0))[1]

    def execute(self):
        for port in self.ports.values():
            # Another worker on this port would answer for ours.
            with socket.socket() as probe:
                if probe.connect_ex(("127.0.0.1", port)) == 0:
                    raise RuntimeError(f"Port {port} is in use. Choose another --metrics-port")
        asyncio.run(create_topic(self.args.bootstrap_server, self.name))
        children = []
        with closing(psycopg2.connect(self.dsn)) as connection, connection.cursor() as cursor:
            connection.autocommit = True
            cursor.execute(f"CREATE SCHEMA {self.name}")
            try:
                return self.measure(cursor, children)
            finally:
                for child in (*self.workers.values(), *children):
                    if child.poll() is None:
                        child.kill()
                    child.wait(5)
                cursor.execute(f"DROP SCHEMA {self.name} CASCADE")
                keys = [f"{space}:{venue}:*" for space in ("crypto", "indicator") for venue in venues(self.name)]
                with redis.Redis.from_url(self.args.redis_url) as client:
                    for pattern in keys:
                        for key in client.scan_iter(pattern, count=1000):
                            client.delete(key)
                with suppress(Exception):
                    asyncio.run(remove_kafka_names(self.args.bootstrap_server, self.name))
                shutil.rmtree(self.folder)

    def measure(self, cursor, children):
        args = self.args
        for role in ROLES:
            self.start_worker(role)
        scraper = Scraper(self.ports)
        self.wait_for_workers(scraper)
        scraper.start()
        watch = CandleWatch(self.dsn)
        watch.start()
        self.threads = [scraper, watch]

        # Payloads carry their planned time, so choose it before building them.
        lead = 4 + self.count * args.trades_per_message * 15e-6
        start_ms = int((time.time() + lead) * 1000)
        if args.boundary_after:
            self.shift_ms = -(start_ms + int(args.boundary_after * 1000)) % 60_000
        shift_ms = self.shift_ms
        schedule = Schedule(start_ms * 1_000_000, self.count, self.messages_per_second)
        workload = (self.seed, self.count, args.trades_per_message, args.rate, start_ms, shift_ms)
        plan = dict(
            name=self.name,
            server=args.bootstrap_server,
            redis=args.redis_url,
            workload=workload,
            start_ns=schedule.start_ns,
            messages_per_second=self.messages_per_second,
        )
        sent_file, seen_file = self.folder / "sent.json", self.folder / "seen.bin"
        generator = spawn("generate", {**plan, "output": str(sent_file)})
        children.append(generator)
        observer = spawn("observe", {**plan, "output": str(seen_file)}, stdout=subprocess.PIPE)
        children.append(observer)

        clock = time.time_ns() - time.monotonic_ns()
        warm_ns = schedule.start_ns + int(args.warmup * 1e9)
        while time.time_ns() < warm_ns:
            time.sleep(0.05)
        cpu_before = cpu_times()
        profilers = self.profile() if args.profile else []
        self.load(schedule, generator)
        cpu_after = cpu_times()
        for profiler in profilers:
            profiler.wait(60)

        if generator.wait(120):
            raise RuntimeError("Generator failed")
        drain_until = time.monotonic() + args.drain
        while time.monotonic() < drain_until:
            if all(self.position(scraper, role) >= self.count for role in ROLES):
                break
            self.check_alive()
            time.sleep(0.2)

        # The last minute is sealed by the wall clock, once it is over and the grace time has passed.
        last_ms = start_ms + shift_ms + int(args.seconds * 1000)
        if args.boundary_after:
            closed_before = (last_ms - 1000 - GRACE * 1000) // 60_000
        else:
            closed_before = last_ms // 60_000 + 1
        oracle = Oracle()
        for market, trades, _ in messages(*workload):
            oracle.add(market, trades)
        names = markets(self.name)
        limit = datetime.fromtimestamp(closed_before * 60, UTC)
        expected = {key: row for key, row in oracle.candles(names).items() if key[2] < limit}
        deadline = max(time.time(), limit.timestamp() - shift_ms / 1000 + GRACE) + 20
        while time.time() < deadline and not expected.keys() <= watch.seen.keys():
            self.check_alive()
            time.sleep(0.1)
        time.sleep(1.5)  # Longer than one idle poll, so a second write would show.
        cursor.execute(
            "SELECT exchange, product_id, timestamp, open, high, low, close, volume, trades, vwap FROM candles_1m"
        )
        rows = cursor.fetchall()

        clock = abs(time.time_ns() - time.monotonic_ns() - clock) / 1e6
        observer.terminate()
        observer_cost = json.loads(observer.communicate(timeout=30)[0])
        for thread in self.threads:
            thread.stop.set()
            thread.join(5)
        for role, process in self.workers.items():
            process.terminate()
            if process.wait(20):
                raise RuntimeError(f"{role} failed on shutdown")

        sent = json.loads(sent_file.read_text())
        raw = array("q")
        raw.frombytes(seen_file.read_bytes())
        third = len(raw) // 3
        observations = raw[:third], raw[third : 2 * third], raw[2 * third :]
        first = int(args.warmup * self.messages_per_second)
        half = (first + self.count) // 2
        early, late, unread = array("d"), array("d"), 0
        for index, delay in redis_delays(messages(*workload), observations, schedule):
            if delay is None:
                unread += 1
            elif index >= first:
                (early if index < half else late).append(delay)
        handed, acknowledged = send_delays(sent["batches"], schedule, first)

        # A minute counts for the delay only if the load ran past its end and grace time.
        candle_delays = []
        for key, at in watch.seen.items():
            end = (key[2] + timedelta(minutes=1)).timestamp() * 1000 - shift_ms
            if start_ms + args.warmup * 1000 < end < start_ms + args.seconds * 1000 - (GRACE + 1) * 1000:
                candle_delays.append(at / 1e9 - end / 1000)

        workers = {role: self.describe(scraper, role, schedule, warm_ns) for role in ROLES}
        result = {
            "rate": args.rate,
            "trades_per_message": args.trades_per_message,
            "seconds": args.seconds,
            "warmup_seconds": args.warmup,
            "seed": self.seed,
            "started": datetime.fromtimestamp(start_ms / 1000, PACIFIC).isoformat(timespec="seconds"),
            "trades_sent": self.count * args.trades_per_message,
            "kept_up": all(entry["kept_up"] for entry in workers.values()),
            "redis_delay_ms": {**summary([*early, *late]), "p99_halves": [summary(x)["p99"] for x in (early, late)]},
            "messages_never_readable": unread,
            "candle_delay_s": summary(candle_delays, 3),
            "candles": compare(expected, rows),
            "generator": {
                "handed_over_ms": handed,
                "acknowledged_ms": acknowledged,
                "cpu_cores": round(sent["cpu_seconds"] / args.seconds, 2),
            },
            "observer": observer_cost,
            "workers": workers,
            "clock_step_ms": round(clock, 3),
        }
        if cpu_before and cpu_after:
            window = args.seconds - args.warmup
            result["machine_cpu_cores"] = round((cpu_after[0] - cpu_before[0]) / window, 2)
            result["stolen_cpu_cores"] = round((cpu_after[1] - cpu_before[1]) / window, 3)
        if self.kills:
            result["kills"] = [self.recovery(scraper, kill, schedule) for kill in self.kills]
        return result

    def check_alive(self):
        if not all(thread.is_alive() for thread in self.threads):
            raise RuntimeError("An observer thread failed")
        for role, process in self.workers.items():
            if process.poll() is not None:
                raise RuntimeError(f"{role} exited with status {process.returncode}")

    def load(self, schedule, generator):
        """Wait out the load. Kill workers at seeded random moments, one per equal slice of the run."""
        args = self.args
        rng = random.Random(self.seed)
        slots = []
        if args.kill:
            width = (args.seconds - args.warmup) / len(args.kill)
            slots = [
                (args.warmup + (index + rng.random() * args.kill_window) * width, role)
                for index, role in enumerate(args.kill)
            ]
        for offset, role in [*slots, (args.seconds, None)]:
            while time.time_ns() < schedule.start_ns + offset * 1e9:
                self.check_alive()
                if generator.poll():
                    raise RuntimeError("Generator failed")
                time.sleep(0.02)
            if role:
                self.kill(role)

    def profile(self):
        """Sample each worker's Python and native stacks. Slows the workers, so never mix with timings."""
        folder = Path(self.args.profile)
        folder.mkdir(parents=True, exist_ok=True)
        seconds = str(int(self.args.seconds - self.args.warmup - 2))
        options = ["--duration", seconds, "--rate", "200", "--format", "raw", "--gil"]
        return [
            subprocess.Popen(
                ["py-spy", "record", "--pid", str(process.pid), *options, "--output", str(folder / f"{role}.txt")],
                stdout=subprocess.DEVNULL,
            )
            for role, process in self.workers.items()
        ]

    def describe(self, scraper, role, schedule, warm_ns):
        samples = scraper.samples[role]
        positions = list(self.positions(scraper, role))
        middle = (warm_ns + schedule.end_ns) // 2
        behind = [schedule.behind(at, place) for at, place in positions if middle <= at <= schedule.end_ns]
        window = [(at, place) for at, place in positions if warm_ns <= at <= schedule.end_ns]
        inside = [sample for sample in samples if warm_ns <= sample["at"] <= schedule.end_ns]
        finished = next((at for at, place in positions if place >= self.count), None)
        result = {
            "kept_up": bool(behind) and max(behind) <= BEHIND_LIMIT,
            "most_seconds_behind": round(max(behind), 2) if behind else None,
            "finished": finished is not None,
            "seconds_to_finish_after_load": round((finished - schedule.end_ns) / 1e9, 1) if finished else None,
            "late_trades": max((sample["late"] for sample in samples), default=0),
            "dead_letters": max((sample["dead_letters"] for sample in samples), default=0),
        }
        if len(window) > 1 and not self.kills:
            (first, low), (last, high) = window[0], window[-1]
            seconds = (last - first) / 1e9
            result["trades_per_second"] = round((high - low) * self.args.trades_per_message / seconds)
            if inside[0]["cpu"] is not None:
                result["cpu_cores"] = round((inside[-1]["cpu"] - inside[0]["cpu"]) / seconds, 2)
        if samples and samples[0]["memory"] is not None:
            result["memory_mib"] = {
                "start": round(samples[0]["memory"] / 2**20),
                "peak": round(max(sample["memory"] for sample in samples) / 2**20),
            }
        return result

    def recovery(self, scraper, kill, schedule):
        """Seconds from SIGKILL until the worker reads again and until it is level with the schedule."""
        later = [other["at"] for other in self.kills if other["role"] == kill["role"] and other["at"] > kill["at"]]
        until = min(later, default=float("inf"))
        positions = list(self.positions(scraper, kill["role"]))
        before = [place for at, place in positions if at <= kill["at"]]
        after = [(at, place) for at, place in positions if kill["at"] < at < until]
        reading = next((at for at, place in after if place > kill["base"]), None)
        level = next((at for at, place in after if schedule.behind(at, place) <= BEHIND_LIMIT / 2), None)
        minute = (kill["at"] / 1e9 + self.shift_ms / 1000) % 60

        def since(at):
            return None if at is None else round((at - kill["at"]) / 1e9, 1)

        return {
            "role": kill["role"],
            "seconds_into_load": round((kill["at"] - schedule.start_ns) / 1e9, 1),
            "second_of_minute": round(minute, 1),
            "trades_read_again": max(0, before[-1] - kill["base"]) * self.args.trades_per_message if before else None,
            "reading_after_s": since(reading),
            "caught_up_after_s": since(level),
        }


def problems(result):
    """Reasons to reject a run. Falling behind is a finding, a lost candle or a slow generator is not."""
    found = []
    candles = result["candles"]
    if not candles["expected"] or candles["correct"] != candles["expected"] or candles["stored"] != candles["expected"]:
        found.append(f"candles do not match: {candles}")
    if result["messages_never_readable"]:
        found.append(f"{result['messages_never_readable']} messages never became readable in Redis")
    for role, entry in result["workers"].items():
        if not entry["finished"] or entry["late_trades"] or entry["dead_letters"]:
            found.append(f"{role} did not process every message: {entry}")
    if result["generator"]["handed_over_ms"]["p99"] > 50:
        found.append("the generator ran late")
    return found


def parse(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bootstrap-server", default="127.0.0.1:9092")
    parser.add_argument("--database-url", required=True)
    parser.add_argument("--redis-url", default="redis://127.0.0.1:6379")
    parser.add_argument("--metrics-port", type=int, default=18100, help="first of three free ports")
    parser.add_argument("--rate", type=int, default=1000, help="trades a second")
    parser.add_argument("--trades-per-message", type=int, default=1)
    parser.add_argument("--seconds", type=float, default=140)
    parser.add_argument("--warmup", type=float, default=10, help="seconds left out of every measurement")
    parser.add_argument("--drain", type=float, default=300, help="seconds allowed to finish after the load")
    parser.add_argument("--runs", type=int, default=1)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--kill", nargs="*", choices=list(ROLES), default=[], help="one SIGKILL per role listed")
    parser.add_argument("--kill-window", type=float, default=0.4, help="part of each slice a kill can fall in")
    parser.add_argument(
        "--boundary-after",
        type=float,
        default=0,
        help="stamp trades up to a minute ahead so a minute ends this many seconds into the load",
    )
    parser.add_argument("--profile", help="folder for py-spy samples of each worker")
    parser.add_argument("--output", type=Path, help="add the runs to this JSON file")
    parser.add_argument("--section", default="runs", help="list in the output file that receives the runs")
    args = parser.parse_args(argv)
    validate_targets(args.bootstrap_server, args.redis_url)
    if args.rate % args.trades_per_message:
        parser.error("--rate must be a multiple of --trades-per-message")
    return args


def main(argv=None):
    args = parse(argv)
    failed = False
    for number in range(args.runs):
        result = Run(args, number).execute()
        result["problems"] = problems(result)
        failed |= bool(result["problems"])
        print(json.dumps(result), flush=True)
        if args.output:
            report = json.loads(args.output.read_text()) if args.output.exists() else {"machine": machine()}
            report.setdefault(args.section, []).append(result)
            args.output.write_text(json.dumps(report, indent=1) + "\n")
    return int(failed)


if __name__ == "__main__":
    sys.exit(main())
