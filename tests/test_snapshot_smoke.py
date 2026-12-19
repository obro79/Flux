import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import pytest
from aiokafka import TopicPartition

from scripts import snapshot_smoke as smoke
from services.consumer.base_consumer import BaseConsumer
from services.consumer.offsets import OffsetTracker


@pytest.mark.parametrize(
    "server,url",
    [
        ("example.org:9092", "redis://127.0.0.1:6379"),
        ("127.0.0.1:9092,example.org:9092", "redis://127.0.0.1:6379"),
        ("127.0.0.1:9092", "redis://example.org:6379"),
        ("127.0.0.1:9092", "redis://127.0.0.1:6379?host=remote"),
        ("127.0.0.1:0", "redis://127.0.0.1:6379"),
    ],
)
def test_only_loopback_is_accepted(server, url):
    with pytest.raises(ValueError):
        asyncio.run(smoke.run(server, url))


def test_checks_advertised_listeners_before_topic_creation(monkeypatch):
    admin = AsyncMock()
    admin.describe_cluster.return_value = {"brokers": [{"host": "remote"}]}
    monkeypatch.setattr(smoke, "AIOKafkaAdminClient", lambda **kwargs: admin)
    with pytest.raises(ValueError, match="loopback"):
        asyncio.run(smoke.create_topic("127.0.0.1:9092", "unused"))
    admin.create_topics.assert_not_awaited()
    admin.close.assert_awaited_once()


def test_production_snapshot_batches_with_in_memory_transport(monkeypatch):
    topic = "test_" + uuid4().hex
    tp = TopicPartition(topic, 0)
    store = {}
    db = AsyncMock()
    db.mget.side_effect = lambda *keys: [store[key] for key in keys]

    def init(worker, group_id, redis_url):
        worker.group_id, worker.topic = group_id, topic
        worker._offsets = OffsetTracker()
        worker.consumer = Mock()
        worker.consumer.assignment.return_value = {tp}
        worker.consumer.highwater.return_value = 5
        worker.consumer.commit = AsyncMock()
        worker.consumer.committed = AsyncMock(
            side_effect=lambda partition: worker.consumer.commit.call_args.args[0][partition]
        )

    async def save(self, values, missing):
        store.update(values)

    monkeypatch.setattr(BaseConsumer, "__init__", init)
    monkeypatch.setattr(smoke.RawConsumer, "publish_to_redis", save)
    monkeypatch.setattr(smoke.IndicatorEngineConsumer, "publish_to_redis", save)
    workers = {
        "raw": smoke.RawConsumer(group_id=topic + "_raw"),
        "indicator": smoke.IndicatorEngineConsumer(group_id=topic + "_indicator", use_catalog=True),
    }
    sent = []

    async def send(name, value, key):
        assert name == topic and key == b"demo:UNIQUE"
        message = SimpleNamespace(topic=topic, value=value, offset=len(sent))
        sent.append(value)
        for worker in workers.values():
            await worker._process_batch({tp: [message]})

    producer = AsyncMock()
    producer.send_and_wait.side_effect = send
    report = asyncio.run(smoke.exercise(producer, db, topic, "UNIQUE", workers))
    assert sent[0] == sent[2]
    assert report["skipped"]["price"] == 120
    assert report["final"]["sma_5"] == 120
    for name in workers:
        assert report["skipped"][name] == dict(
            committed=4, decisions=dict(new=2, duplicate=1, conflict=1), write_batches=2
        )
        assert report["final"][name] == dict(
            committed=5, decisions=dict(new=3, duplicate=1, conflict=1), write_batches=3
        )


def test_worker_construction_is_scoped_to_local_clients(monkeypatch):
    monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "unused:9999")
    monkeypatch.delenv("REDIS_URL", raising=False)
    server = "127.0.0.1:19092"
    url = "redis://127.0.0.1:16379"
    kafka = Mock()
    cache = Mock()
    monkeypatch.setattr("services.consumer.base_consumer.aiokafka.AIOKafkaConsumer", kafka)
    monkeypatch.setattr("services.consumer.base_consumer.aiokafka.AIOKafkaProducer", Mock())
    monkeypatch.setattr(smoke.redis, "from_url", cache)
    workers = smoke.isolated_workers("isolated", server, url)
    for name, worker in workers.items():
        assert worker.group_id == f"isolated_{name}"
    assert [call.kwargs["bootstrap_servers"] for call in kafka.call_args_list] == [server, server]
    assert [call.args for call in cache.call_args_list] == [(url,), (url,)]
    assert smoke.os.getenv("KAFKA_BOOTSTRAP_SERVERS") == "unused:9999"
    assert smoke.os.getenv("REDIS_URL") is None
