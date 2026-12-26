"""Exercise the real candle worker across SIGKILL on disposable local services."""

import argparse
import asyncio
import json
import os
import re
import signal
import sys
from contextlib import asynccontextmanager, closing
from dataclasses import asdict, dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from uuid import uuid4

import psycopg2
from aiokafka import AIOKafkaProducer, TopicPartition
from aiokafka.admin import AIOKafkaAdminClient, NewTopic
from psycopg2.extensions import make_dsn, parse_dsn

from services.consumer.ticker_consumer import TickerConsumer
from services.database.database import ALL_MINUTES
from services.market_data.models import MarketTradeMessage, Trade, Watermark, market_key

ROOT = Path(__file__).resolve().parents[1]
KEY = market_key("demo", "BTC-USD")


def local_dsn(server, url, name):
    if not re.fullmatch(r"127\.0\.0\.1:[0-9]{1,5}", server) or not 1 <= int(server.split(":")[1]) <= 65535:
        raise ValueError("Expected a 127.0.0.1:port bootstrap server")
    params = parse_dsn(url)
    if params.get("host") != "127.0.0.1" or params.keys() - {"host", "port", "user", "password", "dbname"}:
        raise ValueError("Use a simple PostgreSQL URL on 127.0.0.1")
    return make_dsn(
        **params, hostaddr="127.0.0.1", connect_timeout=5, options=f"-c search_path={name} -c statement_timeout=5000"
    )


# What the worker does, by the name of the point right after it.
READ = "read"  # A whole batch, with its commit.
STORED = "stored"  # A candle. The rest of the batch's writes are still to come.
COUNTED = "counted"  # A trade that came too late, on its candle.
WRITTEN = "written"  # Everything of a batch, but not the commit.


async def worker(name, point, position):
    """Run the normal worker until it has read up to this position and passes this point. Then wait to be killed."""
    tp = TopicPartition(name, 0)
    read = []

    class Probe(TickerConsumer):
        def reached(self, passed):
            if passed != point or self._offsets.processed.get(tp, 0) < int(position):
                return False
            feeds = self._partitions[tp].feeds.values()
            open_ids = sorted(
                tid
                for feed in feeds
                for minute in feed.minutes.values()
                for c in minute.candles.values()
                for tid in c.trades.ids
            )
            print(json.dumps({"read": read, "in_memory": open_ids}), flush=True)
            return True

        def stop_after(self, method, passed):
            def call(*args):
                method(*args)
                if self.reached(passed):
                    sys.stdin.readline()
                    raise asyncio.CancelledError  # Go no further, even if the parent is gone.

            return call

        async def _process_partition(self, partition, records):
            read.extend(record.offset for record in records)
            await super()._process_partition(partition, records)

        async def on_batch_end(self):
            # BaseConsumer calls this hook before computing and committing offsets.
            await super().on_batch_end()
            if self.reached(WRITTEN):
                await asyncio.to_thread(sys.stdin.readline)
                raise asyncio.CancelledError

        async def _process_batch(self, batch):
            await super()._process_batch(batch)
            if self.reached(READ):
                await asyncio.to_thread(sys.stdin.readline)
                raise asyncio.CancelledError

    consumer = Probe(group_id=name)
    consumer.topic = name
    consumer.db.insert_candle = consumer.stop_after(consumer.db.insert_candle, STORED)
    consumer.db.add_late_trades = consumer.stop_after(consumer.db.add_late_trades, COUNTED)
    try:
        await consumer.run()
    except asyncio.CancelledError:
        pass


@asynccontextmanager
async def launch(name, server, dsn, point, position):
    process = await asyncio.create_subprocess_exec(
        sys.executable,
        "-c",
        "import asyncio,sys; from scripts.recovery_smoke import worker; asyncio.run(worker(*sys.argv[1:]))",
        name,
        point,
        str(position),
        cwd=ROOT,
        stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.PIPE,
        env=dict(os.environ, DATABASE_URL=dsn, KAFKA_BOOTSTRAP_SERVERS=server),
    )
    try:
        yield process
    finally:
        if process.returncode is None:
            process.kill()
        await asyncio.wait_for(process.wait(), 5)


async def read_checkpoint(process):
    line = await asyncio.wait_for(process.stdout.readline(), 45)
    if not line:
        raise RuntimeError("Worker exited before checkpoint")
    return json.loads(line)


def trade(tid, seconds, price, size):
    return lambda start: MarketTradeMessage.from_trades(
        exchange="demo",
        trades=[
            Trade(
                exchange="demo",
                product_id="BTC-USD",
                trade_id=tid,
                time=start + timedelta(seconds=seconds),
                price=price,
                size=size,
                side="BUY",
            )
        ],
    )


def watermark(seconds):
    return lambda start: Watermark(exchange="demo", through=start + timedelta(seconds=seconds))


# (second at which it is sent, what), by offset. The minute under test ends at second 60.
RECORDS = [
    (10, trade("a", 10, 100, 2)),
    (30, trade("b", 30, 120, 1)),
    (31, trade("b", 30, 120, 1)),
    (32, trade("c", 20, 90, 3)),
    (66, trade("next", 66, 999, 1)),
    (67, watermark(66)),  # Closes the minute.
    (70, trade("d", 50, 110, 2)),  # Late, but in time to correct it.
    (127, watermark(126)),  # Settles the minute and closes the next one.
    (128, trade("e", 40, 500, 9)),  # Too late.
]
# open, high, low, close, volume, trades, vwap, complete, late_trades
WITHOUT_D = (100, 120, 90, 120, 6, 3, 590 / 6, False, 0)
CORRECTED = (100, 120, 90, 110, 8, 4, 101.25, False, 0)
FULL = (*CORRECTED[:7], True, 0)  # Complete once no trade can change it any more.
ONE_REFUSED = (*FULL[:7], False, 1)


@dataclass(frozen=True)
class Step:
    """Start a worker, SIGKILL it at this point, and see what is left."""

    point: str
    position: int  # Records in Kafka at that time, all of them read.
    read: list[int]  # The offsets this worker read.
    committed: int  # Kafka's commit after the kill.
    candle: tuple | None  # The row after the kill.


STEPS = [
    Step(READ, 2, [0, 1], 0, None),
    Step(STORED, 6, [0, 1, 2, 3, 4, 5], 0, WITHOUT_D),
    Step(WRITTEN, 6, [0, 1, 2, 3, 4, 5], 0, WITHOUT_D),
    Step(STORED, 7, [0, 1, 2, 3, 4, 5, 6], 0, CORRECTED),
    Step(WRITTEN, 8, [0, 1, 2, 3, 4, 5, 6, 7], 0, FULL),
    Step(READ, 8, [0, 1, 2, 3, 4, 5, 6, 7], 4, FULL),
    # This worker reads d and not a, b and c. Its candle would be partial.
    Step(READ, 8, [4, 5, 6, 7], 4, FULL),
    Step(COUNTED, 9, [4, 5, 6, 7, 8], 4, ONE_REFUSED),
    Step(READ, 9, [4, 5, 6, 7, 8], 4, ONE_REFUSED),
]


async def crash(process):
    process.kill()
    if await asyncio.wait_for(process.wait(), 5) != -signal.SIGKILL:
        raise RuntimeError("Failed to verify SIGKILL")


def read_candle(cursor, start):
    """The row of the minute under test. The only other row allowed is that of the next minute."""
    cursor.execute(
        f"""SELECT exchange, product_id, timestamp, open, high, low, close, volume, trades, vwap, complete, late_trades
        FROM ({ALL_MINUTES}) AS candles ORDER BY timestamp"""
    )
    rows = cursor.fetchall()
    following = ("demo", "BTC-USD", start + timedelta(minutes=1), 999, 999, 999, 999, 1, 1, 999, False, 0)
    if rows and rows[0][:3] != ("demo", "BTC-USD", start) or rows[1:] not in ([], [following]):
        raise RuntimeError(f"Unexpected candles: {rows}")
    return rows[0][3:] if rows else None


async def exercise(name, server, dsn, cursor, producer, admin):
    start = datetime.now(timezone.utc).replace(second=0, microsecond=0) + timedelta(minutes=3)
    results = []
    sent = 0
    for step in STEPS:
        for seconds, record in RECORDS[sent : step.position]:
            stamp = int((start + timedelta(seconds=seconds)).timestamp() * 1000)
            await producer.send_and_wait(
                name, record(start).model_dump_json().encode(), key=KEY, timestamp_ms=stamp, partition=0
            )
        sent = step.position
        async with launch(name, server, dsn, step.point, step.position) as process:
            report = await read_checkpoint(process)
            await crash(process)
        offsets = await admin.list_consumer_group_offsets(name)
        committed = next((entry.offset for entry in offsets.values()), 0)
        found = Step(step.point, step.position, report["read"], committed, read_candle(cursor, start))
        if found != step:
            raise RuntimeError(f"Expected {step}, got {found}")
        results.append({**asdict(found), "in_memory": report["in_memory"]})
    return {"ok": True, "topic_group_schema": name, "kills": results}


async def run(server, url):
    name = "flux_smoke_" + uuid4().hex
    dsn = local_dsn(server, url, name)
    async with asyncio.timeout(400):
        admin = AIOKafkaAdminClient(bootstrap_servers=server)
        try:
            await admin.start()
            brokers = (await admin.describe_cluster())["brokers"]
            if not brokers or any(b["host"] not in ("127.0.0.1", "localhost", "::1") for b in brokers):
                raise ValueError("Expected local advertised Kafka listeners")
            result = await admin.create_topics([NewTopic(name, 1, 1)])
            if any(error[1] for error in result.topic_errors):
                raise RuntimeError(f"Topic creation failed: {result.topic_errors}")

            with closing(psycopg2.connect(dsn)) as conn, conn.cursor() as cursor:
                conn.autocommit = True
                cursor.execute(f"CREATE SCHEMA {name}")
                async with AIOKafkaProducer(bootstrap_servers=server, acks="all") as producer:
                    return await exercise(name, server, dsn, cursor, producer, admin)
        finally:
            await admin.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bootstrap-server", required=True)
    parser.add_argument("--database-url", required=True)
    args = parser.parse_args()
    print(json.dumps(asyncio.run(run(args.bootstrap_server, args.database_url))))
