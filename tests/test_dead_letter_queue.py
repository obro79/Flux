import asyncio
import hashlib
import json
from types import SimpleNamespace

import pytest

from services.consumer.dead_letter_queue import MAX_DLQ_BYTES, publish_to_dlq


class RecordingProducer:
    def __init__(self) -> None:
        self.sent: list[tuple[str, bytes]] = []

    async def send_and_wait(self, topic: str, value: bytes) -> None:
        self.sent.append((topic, value))


def test_publish_to_dlq_wraps_original_message_with_error_context() -> None:
    producer = RecordingProducer()
    message = SimpleNamespace(topic="market_trades", partition=2, offset=42, value=b'{"bad": true}')

    asyncio.run(publish_to_dlq(producer, message, ValueError("missing field"), exchange="kraken"))

    assert len(producer.sent) == 1
    topic, raw = producer.sent[0]
    payload = json.loads(raw)
    assert topic == "market_trades.dlq"
    assert payload["exchange"] == "kraken"
    assert payload["original_topic"] == "market_trades"
    assert payload["original_partition"] == 2
    assert payload["original_offset"] == 42
    assert payload["original_value"] == '{"bad": true}'
    assert payload["error"] == "missing field"
    assert payload["error_type"] == "ValueError"
    assert payload["failed_at"]


def test_publish_to_dlq_keeps_undecodable_bytes() -> None:
    producer = RecordingProducer()
    message = SimpleNamespace(topic="market_trades", partition=2, offset=0, value=b"\xff\xfe")

    asyncio.run(publish_to_dlq(producer, message, ValueError("bad"), exchange="unknown"))

    payload = json.loads(producer.sent[0][1])
    assert payload["original_value"] == "��"


@pytest.mark.parametrize("raw", [b"\xff" * 180_000, b"\x00" * 60_000, ("💧" * 80_000).encode(), b"x" * 2_000_000])
def test_dlq_bounds_encoded_json_and_preserves_raw_fingerprint(raw):
    producer = RecordingProducer()
    message = SimpleNamespace(topic="a" * 249, partition=2, offset=42, value=raw)
    asyncio.run(publish_to_dlq(producer, message, ValueError("💧" * 100_000), exchange="💧" * 100_000))
    [(topic, encoded)] = producer.sent
    assert topic == "market_trades.dlq"
    assert len(encoded) <= MAX_DLQ_BYTES < 1024 * 1024
    payload = json.loads(encoded)
    assert payload["original_truncated"] and payload["error_truncated"]
    assert payload["original_bytes"] == len(raw)
    assert payload["original_sha256"] == hashlib.sha256(raw).hexdigest()
    assert raw.decode(errors="replace").startswith(payload["original_value"])
    assert payload["original_value"]
