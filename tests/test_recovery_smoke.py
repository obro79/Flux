import asyncio
import io
import json
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
from aiokafka import TopicPartition

from scripts import recovery_smoke as smoke
from services.consumer import ticker_consumer
from services.consumer.offsets import OffsetTracker


@pytest.mark.parametrize("phase", ["normal", "after-write", "replay"])
def test_worker_checkpoints_follow_real_batch_order(monkeypatch, capsys, phase):
    topic = "isolated"
    tp = TopicPartition(topic, 0)
    start = datetime.now(UTC).replace(second=0, microsecond=0) + timedelta(minutes=3)
    trades = [
        ("a", 10, 100, 2),
        ("b", 30, 120, 1),
        ("b", 30, 120, 1),
        ("c", 20, 90, 3),
        ("d", 50, 110, 2),
        ("next", 66, 999, 1),
    ]
    sent = int((start + timedelta(seconds=66)).timestamp() * 1000)
    records = [
        SimpleNamespace(topic=topic, offset=i, timestamp=sent, value=smoke.payload(start, *trade))
        for i, trade in enumerate(trades)
    ]
    calls = []
    db = Mock()
    db.insert_candle.side_effect = lambda row: calls.append(("write", row["vwap"]))
    kafka = Mock()
    kafka.assignment.return_value = {tp}
    kafka.committed = AsyncMock(side_effect=lambda _: next((v for k, v in reversed(calls) if k == "commit"), 0))
    kafka.commit = AsyncMock(side_effect=lambda offsets: calls.append(("commit", offsets[tp])))

    async def batches(self):
        self.consumer = kafka
        self.group_id = topic
        self._offsets = OffsetTracker()
        await self._process_batch({tp: records[:2]})
        await self._process_batch({tp: records[2:]})

    monkeypatch.setattr(ticker_consumer.BaseConsumer, "__init__", lambda self, **kwargs: None)
    monkeypatch.setattr(ticker_consumer, "Database", lambda: db)
    monkeypatch.setattr(smoke.TickerConsumer, "run", batches)
    monkeypatch.setattr(smoke.sys, "stdin", io.StringIO("resume\n"))
    asyncio.run(smoke.worker(topic, phase))
    reports = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    assert reports[0] == (list(range(6)) if phase == "replay" else [2, 0, ["a", "b"]])
    expected = [("commit", 0), ("write", 101.25)]
    if phase != "after-write":
        expected.append(("commit", 5))
    assert calls == expected
    assert reports[1] == [6, 0 if phase == "after-write" else 5, ["next"]]


def test_duplicate_persisted_rows_fail_verification():
    cursor = Mock()
    start = datetime.now(UTC)
    cursor.fetchall.return_value = [("demo", "BTC-USD", start, 100, 120, 90, 110, 8, 4, 101.25)] * 2
    with pytest.raises(RuntimeError, match="Unexpected recovered candles"):
        smoke.read_candle(cursor, start)


@pytest.mark.parametrize(
    ("server", "url"),
    [
        ("broker:9092", "postgresql://127.0.0.1/db"),
        ("127.0.0.1:9092", "postgresql://remote/db"),
        ("127.0.0.1:9092", "postgresql://127.0.0.1/db?hostaddr=10.1.1.1"),
    ],
)
def test_rejects_nonlocal_targets(server, url):
    with pytest.raises(ValueError):
        smoke.local_dsn(server, url, "test")
