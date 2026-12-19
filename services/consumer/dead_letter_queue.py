import hashlib
import json
from datetime import datetime, timezone

# Leave room for Kafka framing, even with the default 1 MiB producer limit.
MAX_DLQ_BYTES = 64 * 1024


async def publish_to_dlq(producer, message, error, *, exchange: str):
    raw = message.value
    detail = str(error)
    # JSON escapes can expand one Unicode character to 12 ASCII bytes.
    # Bound metadata first, then measure the actual encoded envelope.
    payload = {
        "exchange": exchange[:64],
        "original_topic": message.topic,
        "original_partition": message.partition,
        "original_offset": message.offset,
        "original_bytes": len(raw),
        "original_sha256": hashlib.sha256(raw).hexdigest(),
        "original_value": raw[:MAX_DLQ_BYTES].decode(errors="replace"),
        "original_truncated": len(raw) > MAX_DLQ_BYTES,
        "error": detail[:1024],
        "error_truncated": len(detail) > 1024,
        "error_type": type(error).__name__[:64],
        "failed_at": datetime.now(timezone.utc).isoformat(),
    }
    encoded = json.dumps(payload).encode()
    if len(encoded) > MAX_DLQ_BYTES:
        # 4096 preview characters cost at most 48 KiB. The remaining 16 KiB
        # covers bounded metadata and a Kafka topic (up to 249 ASCII bytes).
        payload["original_value"] = payload["original_value"][:4096]
        payload["original_truncated"] = True
        encoded = json.dumps(payload).encode()
    await producer.send_and_wait("market_trades.dlq", encoded)
