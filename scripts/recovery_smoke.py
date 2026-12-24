"""Exercise the real candle worker across SIGKILL on disposable local services."""

import argparse
import asyncio
import json
import os
import re
import signal
import sys
from contextlib import asynccontextmanager, closing
from datetime import datetime, timedelta, timezone
from pathlib import Path
from uuid import uuid4

import psycopg2
from aiokafka import AIOKafkaProducer, TopicPartition
from aiokafka.admin import AIOKafkaAdminClient, NewTopic
from psycopg2.extensions import make_dsn, parse_dsn

from services.consumer.ticker_consumer import TickerConsumer
from services.market_data.models import MarketTradeMessage, Trade, market_key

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


async def worker(name, phase="normal"):
    tp = TopicPartition(name, 0)
    replayed = []

    class Probe(TickerConsumer):
        checkpoint = 6 if phase == "replay" else 2

        async def report(self):
            position = self._offsets.processed[tp]
            ids = sorted(tid for buf in self._engines[tp].buffers.values() for tid in buf.ids)
            print(json.dumps([position, await self.consumer.committed(tp), ids]), flush=True)

        async def on_batch_end(self):
            # BaseConsumer calls this hook before computing and committing offsets.
            await super().on_batch_end()
            if phase == "after-write" and self._offsets.processed.get(tp) == 6:
                await self.report()
                # Never allow a commit here, even if the parent exits and closes stdin.
                await asyncio.to_thread(sys.stdin.readline)
                raise asyncio.CancelledError

        async def _process_batch(self, batch):
            await super()._process_batch(batch)
            if phase == "replay":
                replayed.extend(record.offset for record in batch.get(tp, ()))
            if self._offsets.processed.get(tp, 0) < self.checkpoint:
                return
            if phase == "replay":
                print(json.dumps(replayed), flush=True)
            await self.report()
            if self.checkpoint == 2:
                self.checkpoint = 6
                if await asyncio.to_thread(sys.stdin.readline) == "resume\n":
                    return
            raise asyncio.CancelledError

    consumer = Probe(group_id=name)
    consumer.topic = name
    try:
        await consumer.run()
    except asyncio.CancelledError:
        pass


@asynccontextmanager
async def launch(name, server, dsn, phase="normal"):
    process = await asyncio.create_subprocess_exec(
        sys.executable,
        "-c",
        "import asyncio,sys; from scripts.recovery_smoke import worker; asyncio.run(worker(*sys.argv[1:]))",
        name,
        phase,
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


async def observe(process, expected):
    actual = await read_checkpoint(process)
    if actual != expected:
        raise RuntimeError(f"Expected [position, commit, open IDs] {expected}, got {actual}")
    return dict(zip(("position", "committed", "open_ids"), actual, strict=True))


def payload(start, tid, seconds, price, size):
    trade = Trade(
        exchange="demo",
        product_id="BTC-USD",
        trade_id=tid,
        time=start + timedelta(seconds=seconds),
        price=price,
        size=size,
        side="BUY",
    )
    return MarketTradeMessage.from_trades(exchange="demo", trades=[trade]).model_dump_json().encode()


async def finish(process):
    final = await observe(process, [6, 5, ["next"]])
    if await asyncio.wait_for(process.wait(), 10):
        raise RuntimeError("Restarted worker failed on shutdown")
    return final


async def crash(process):
    process.kill()
    if await asyncio.wait_for(process.wait(), 5) != -signal.SIGKILL:
        raise RuntimeError("Failed to verify SIGKILL")


def read_candle(cursor, start):
    cursor.execute(
        "SELECT exchange, product_id, timestamp, open, high, low, close, volume, trades, vwap FROM candles_1m"
    )
    rows = cursor.fetchall()
    if rows != [("demo", "BTC-USD", start, 100, 120, 90, 110, 8, 4, 101.25)]:
        raise RuntimeError(f"Unexpected recovered candles: {rows}")
    return dict(zip([col.name for col in cursor.description], rows[0], strict=True))


async def exercise(name, server, dsn, cursor, producer, *, after_write=False):
    start = datetime.now(timezone.utc).replace(second=0, microsecond=0) + timedelta(minutes=3)
    a = payload(start, "a", 10, 100, 2)
    b = payload(start, "b", 30, 120, 1)
    # A trade cannot move the clock past its Kafka timestamp, so stamp the records ahead too.
    sent = int((start + timedelta(seconds=66)).timestamp() * 1000)
    for value in (a, b):
        await producer.send_and_wait(name, value, key=KEY, timestamp_ms=sent)

    initial = [2, 0, ["a", "b"]]
    async with launch(name, server, dsn) as first:
        before = await observe(first, initial)
        cursor.execute("SELECT count(*) FROM candles_1m")
        if cursor.fetchone() != (0,):
            raise RuntimeError("Open minute persisted before crash")
        await crash(first)

    extra = {}
    phase = "after-write" if after_write else "normal"
    async with launch(name, server, dsn, phase) as second:
        replay = await observe(second, initial)
        for value in (
            b,
            payload(start, "c", 20, 90, 3),
            payload(start, "d", 50, 110, 2),
            payload(start, "next", 66, 999, 1),
        ):
            await producer.send_and_wait(name, value, key=KEY, timestamp_ms=sent)
        second.stdin.write(b"resume\n")
        await second.stdin.drain()
        if after_write:
            extra["before_second_sigkill"] = await observe(second, [6, 0, ["next"]])
            extra["candle_before_replay"] = read_candle(cursor, start)
            await crash(second)
        else:
            after = await finish(second)

    if after_write:
        async with launch(name, server, dsn, "replay") as third:
            offsets = await read_checkpoint(third)
            if offsets != list(range(6)):
                raise RuntimeError(f"Expected replay of offsets 0 through 5, got {offsets}")
            extra["replayed_offsets"] = offsets
            after = await finish(third)

    row = read_candle(cursor, start)
    if after_write and row != extra["candle_before_replay"]:
        raise RuntimeError("Replay changed the persisted candle")
    return dict(
        ok=True, topic_group_schema=name, before_sigkill=before, replay=replay, final=after, candle=row, **extra
    )


async def run(server, url, *, after_write=False):
    name = "flux_smoke_" + uuid4().hex
    dsn = local_dsn(server, url, name)
    async with asyncio.timeout(120):
        admin = AIOKafkaAdminClient(bootstrap_servers=server)
        try:
            await admin.start()
            brokers = (await admin.describe_cluster())["brokers"]
            if not brokers or any(b["host"] not in ("127.0.0.1", "localhost", "::1") for b in brokers):
                raise ValueError("Expected local advertised Kafka listeners")
            result = await admin.create_topics([NewTopic(name, 1, 1)])
            if any(error[1] for error in result.topic_errors):
                raise RuntimeError(f"Topic creation failed: {result.topic_errors}")
        finally:
            await admin.close()

        with closing(psycopg2.connect(dsn)) as conn, conn.cursor() as cursor:
            conn.autocommit = True
            cursor.execute(f"CREATE SCHEMA {name}")
            async with AIOKafkaProducer(bootstrap_servers=server, acks="all") as producer:
                return await exercise(name, server, dsn, cursor, producer, after_write=after_write)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bootstrap-server", required=True)
    parser.add_argument("--database-url", required=True)
    parser.add_argument(
        "--after-write", action="store_true", help="also crash after the insert and before offset commit"
    )
    args = parser.parse_args()
    print(
        json.dumps(
            asyncio.run(run(args.bootstrap_server, args.database_url, after_write=args.after_write)), default=str
        )
    )
