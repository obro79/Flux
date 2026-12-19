import asyncio
import json

import pytest

from services.observatory import publish


def test_sample_and_output_share_one_atomic_frame(monkeypatch, tmp_path):
    path = tmp_path / "status.json"
    path.write_text('{"sampledAt":1}')

    async def metrics():
        return {"sampledAt": 2, "workers": []}

    async def records():
        assert json.loads(path.read_text()) == {"sampledAt": 1}
        return {"markets": [], "candle": None}

    monkeypatch.setattr(publish, "sample", metrics)
    monkeypatch.setattr(publish, "outputs", records)
    asyncio.run(publish.publish(path))
    assert json.loads(path.read_text()) == {"sampledAt": 2, "workers": [], "markets": [], "candle": None}
    assert list(tmp_path.iterdir()) == [path]


def test_invalid_number_keeps_last_complete_frame(monkeypatch, tmp_path):
    path = tmp_path / "frame.json"
    path.write_text('{"sampledAt":10}')

    async def invalid():
        return {"lag": float("nan")}

    monkeypatch.setattr(publish, "sample", invalid)
    monkeypatch.setattr(publish, "outputs", invalid)
    with pytest.raises(ValueError):
        asyncio.run(publish.publish(path))
    assert path.read_text() == '{"sampledAt":10}'
