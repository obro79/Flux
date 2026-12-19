import asyncio
import csv
import json
from contextlib import asynccontextmanager
from unittest.mock import AsyncMock

import pytest

from scripts import capture
from services.ingestion.exchanges import VENUES, base
from services.market_data.csv_replay import replay_csv


def test_capture_updates_replay_without_kafka(monkeypatch, tmp_path, capsys):
    future = "2099-01-01T00:00:00+00:00"
    row = dict(trade_id="1", price="123", size="0.1", time=future, side="BUY", product_id="BTC-USD")
    frame = json.dumps(
        dict(
            channel="market_trades",
            timestamp=future,
            events=[
                dict(type="snapshot", trades=[dict(row, trade_id="old")]),
                dict(type="update", trades=[row]),
            ],
        )
    )
    frames = iter(["invalid", frame])
    closed = []
    socket = AsyncMock()

    async def receive():
        if (msg := next(frames, None)) is not None:
            return msg
        await asyncio.Event().wait()

    socket.recv.side_effect = receive

    @asynccontextmanager
    async def connect(url, **kwargs):
        try:
            yield socket
        finally:
            closed.append(url)

    monkeypatch.setattr(base.websockets, "connect", connect)
    path = tmp_path / "capture.csv"
    assert (
        capture.main(["--exchange", "coinbase", "--exchange", "coinbase", "--output", str(path), "--seconds", "0.05"])
        == 0
    )
    assert closed == [VENUES["coinbase"].websocket_url]
    assert socket.send.await_count == 2
    with path.open() as f:
        (record,) = csv.DictReader(f)
        assert record["time"] == record["received_at"] == future
        assert record["trade_id"] == "1"
        f.seek(0)
        candles = []
        result = replay_csv(f, on_candle=candles.append, on_reject=pytest.fail)
        assert result["accepted"] == result["candles"] == 1
    assert "clock_adjustments=1" in capsys.readouterr().err


def test_failed_connections_are_reported_and_bounded(monkeypatch, tmp_path, capsys):
    attempts = []

    def fail(url, **kwargs):
        attempts.append(url)
        raise ConnectionError("offline")

    monkeypatch.setattr(base.websockets, "connect", fail)
    path = tmp_path / "empty.csv"
    assert capture.main(["--output", str(path), "--seconds", "0.05"]) == 1
    assert len(set(attempts)) == 4
    assert len(path.read_text().splitlines()) == 1
    stderr = capsys.readouterr().err
    assert stderr.count("connection_errors=1") == 4
    assert "No updates received" in stderr


def test_refuses_overwrite_and_invalid_duration(tmp_path):
    path = tmp_path / "existing.csv"
    path.write_text("keep")
    assert capture.main(["--output", str(path)]) == 2
    assert path.read_text() == "keep"
    for value in ("0", "-1", "nan", "inf"):
        with pytest.raises(SystemExit):
            capture.main(["--output", str(path), "--seconds", value])
