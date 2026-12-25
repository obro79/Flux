"""Verify snapshot deduplication and committed offsets on disposable loopback Kafka and Redis."""

import argparse
import asyncio
import json
import os
import re
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import redis.asyncio as redis
from aiokafka import AIOKafkaProducer, TopicPartition
from aiokafka.admin import AIOKafkaAdminClient, NewTopic
from prometheus_client import REGISTRY

from services.consumer.indicator_consumer import IndicatorEngineConsumer
from services.consumer.raw_consumer import RawConsumer
from services.market_data.indicator_catalog import INDICATORS
from services.market_data.models import MarketTradeMessage, Trade, market_key


def validate_targets(server, url):
    for address, prefix in ((server, ""), (url, "redis://")):
        match = re.fullmatch(prefix + r"127\.0\.0\.1:([0-9]{1,5})", address)
        if not match or not 1 <= int(match[1]) <= 65535:
            raise ValueError(f"Expected {prefix}127.0.0.1:port")


async def create_topic(server, topic, partitions=1):
    admin = AIOKafkaAdminClient(bootstrap_servers=server)
    try:
        await admin.start()
        brokers = (await admin.describe_cluster())["brokers"]
        if not brokers or any(b["host"] not in ("127.0.0.1", "localhost", "::1") for b in brokers):
            raise ValueError("Kafka must advertise loopback listeners")
        response = await admin.create_topics([NewTopic(topic, partitions, 1)])
        if any(error[1] for error in response.topic_errors):
            raise RuntimeError(f"Cannot create isolated topic: {response.topic_errors}")
    finally:
        await admin.close()


def records(product):
    minute = datetime.now(UTC).replace(second=0, microsecond=0) - timedelta(minutes=1)

    def encode(tid, price, second):
        trade = Trade(
            exchange="demo",
            product_id=product,
            trade_id=tid,
            price=price,
            size=1,
            time=minute.replace(second=second),
            side="BUY",
        )
        return MarketTradeMessage.from_trades(exchange="demo", trades=[trade]).model_dump_json().encode()

    a = encode("A", 100, 1)
    return [a, encode("B", 120, 2), a, encode("A", 999, 1), encode("C", 140, 3)]


async def checkpoint(worker, expected, counts):
    tp = TopicPartition(worker.topic, 0)
    async with asyncio.timeout(30):
        while tp not in worker.consumer.assignment() or (offset := await worker.consumer.committed(tp)) != expected:
            await asyncio.sleep(0.05)
    group = {"consumer_group": worker.group_id}
    decisions = {
        result: REGISTRY.get_sample_value(
            "snapshot_trades_total", dict(group, exchange=worker.exchange_label("demo"), result=result)
        )
        or 0
        for result in ("new", "duplicate", "conflict")
    }
    writes = REGISTRY.get_sample_value("snapshot_write_duration_seconds_count", group)
    if tuple(decisions.values()) != counts or not writes:
        raise RuntimeError(f"Unexpected counters for {worker.group_id}: {decisions}, {writes=}")
    return dict(committed=offset, decisions=decisions, write_batches=writes)


async def exercise(producer, db, topic, product, workers):
    events = records(product)
    result = {}
    for stage, batch, offset, counts, values in (
        ("initial", events[:2], 2, (2, 0, 0), (120, 110)),
        ("skipped", events[2:4], 4, (2, 1, 1), (120, 110)),
        ("final", events[4:], 5, (3, 1, 1), (140, 120)),
    ):
        for event in batch:
            await producer.send_and_wait(topic, event, key=market_key("demo", product))
        evidence = {name: await checkpoint(worker, offset, counts) for name, worker in workers.items()}
        price, sma = await db.mget(f"crypto:demo:{product}:price", f"indicator:demo:{product}:sma_5")
        if None in (price, sma) or (float(price), float(sma)) != values:
            raise RuntimeError(f"Unexpected Redis values at {stage}: {price=}, {sma=}")
        result[stage] = dict(price=float(price), sma_5=float(sma), **evidence)
    for name in workers:
        before = result["initial"][name]["write_batches"]
        if result["skipped"][name]["write_batches"] != before or result["final"][name]["write_batches"] != before + 1:
            raise RuntimeError(f"Unexpected Redis write count for {name}")
    return result


def isolated_workers(topic, server, url):
    # Production constructors read these settings once. Restore them before yielding control.
    settings = {"REDIS_URL": url, "KAFKA_BOOTSTRAP_SERVERS": server}
    previous = {key: os.getenv(key) for key in settings}
    try:
        os.environ.update(settings)
        return {
            "raw": RawConsumer(group_id=topic + "_raw"),
            "indicator": IndicatorEngineConsumer(group_id=topic + "_indicator"),
        }
    finally:
        for key, value in previous.items():
            if value is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = value


async def run(server, url):
    validate_targets(server, url)
    suffix = uuid4().hex
    topic, product = f"flux_snapshot_{suffix}", f"SMOKE-{suffix}"
    keys = [f"crypto:demo:{product}:price", f"crypto:demo:{product}:last_size"]
    keys.extend(f"indicator:demo:{product}:{field}" for field in INDICATORS)
    async with asyncio.timeout(60), redis.from_url(url, socket_timeout=3, socket_connect_timeout=3) as db:
        if await db.exists(*keys):
            raise RuntimeError("Expected an unused Redis market")
        await create_topic(server, topic)
        async with AIOKafkaProducer(bootstrap_servers=server, enable_idempotence=True) as producer:
            workers = isolated_workers(topic, server, url)
            try:
                async with asyncio.TaskGroup() as group:
                    tasks = []
                    for worker in workers.values():
                        worker.topic = topic
                        tasks.append(group.create_task(worker.run()))
                    evidence = await exercise(producer, db, topic, product, workers)
                    for task in tasks:
                        task.cancel()
            finally:
                async with db.pipeline() as pipe:
                    for key in keys:
                        pipe.expire(key, 300)
                    await pipe.execute()
    return dict(ok=True, topic=topic, product=product, groups={k: w.group_id for k, w in workers.items()}, **evidence)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bootstrap-server", required=True)
    parser.add_argument("--redis-url", required=True)
    args = parser.parse_args()
    print(json.dumps(asyncio.run(run(args.bootstrap_server, args.redis_url))))
