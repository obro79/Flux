import asyncio
import io
import json
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
from aiokafka import TopicPartition

from scripts import recovery_smoke as smoke
from scripts.random_candles import FakeTable
from services.consumer import ticker_consumer
from services.consumer.offsets import OffsetTracker


@pytest.mark.parametrize("step", [step for step in smoke.STEPS if step.read[0] == 0])
def test_worker_stops_at_its_point_and_not_one_step_later(monkeypatch, capsys, step):
    topic = "isolated"
    tp = TopicPartition(topic, 0)
    start = datetime.now(UTC).replace(second=0, microsecond=0) + timedelta(minutes=3)
    records = [
        SimpleNamespace(
            topic=topic,
            offset=offset,
            timestamp=int((start + timedelta(seconds=seconds)).timestamp() * 1000),
            value=record(start).model_dump_json().encode(),
        )
        for offset, (seconds, record) in enumerate(smoke.RECORDS)
    ]
    calls = []

    class Table(FakeTable):
        def insert_candle(self, candle):
            super().insert_candle(candle)
            calls.append("candle")

        def save_feed_state(self, *args):
            calls.append("state")

    kafka = Mock(committed=AsyncMock(return_value=None))
    kafka.commit = AsyncMock(side_effect=lambda offsets: calls.append(("commit", offsets[tp])))
    db = Table()

    async def batches(self):
        self.consumer = kafka
        self.group_id = topic
        self._offsets = OffsetTracker()
        for index in range(0, len(records), 2):
            await self._process_batch({tp: records[index : index + 2]})

    monkeypatch.setattr(ticker_consumer.BaseConsumer, "__init__", lambda self, **kwargs: None)
    monkeypatch.setattr(ticker_consumer, "Database", lambda: db)
    monkeypatch.setattr(smoke.TickerConsumer, "run", batches)
    monkeypatch.setattr(smoke.sys, "stdin", io.StringIO(""))
    asyncio.run(smoke.worker(topic, step.point, str(step.position)))
    [report] = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    assert report["read"] == list(range(step.position + step.position % 2))
    if step.point == smoke.STORED:
        assert calls[-1] == "candle"
    elif step.point == smoke.WRITTEN:
        assert calls[-1] in ("candle", "state")
    else:
        assert calls[-1] == ("commit", step.committed)


def test_any_other_row_fails_verification():
    cursor = Mock()
    start = datetime.now(UTC)
    row = ("demo", "BTC-USD", start, *smoke.FULL)
    following = ("demo", "BTC-USD", start + timedelta(minutes=1), 999, 999, 999, 999, 1, 1, 999, False, 0)
    for rows in ([row], [row, following]):
        cursor.fetchall.return_value = rows
        assert smoke.read_candle(cursor, start) == smoke.FULL
    for rows in ([row, row], [following], [row, following, following]):
        cursor.fetchall.return_value = rows
        with pytest.raises(RuntimeError, match="Unexpected candles"):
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
