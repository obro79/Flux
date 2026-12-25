"""Ingestion metrics use adapter names, never exchange-provided labels."""

from prometheus_client import Counter, Gauge, Histogram

messages_published_total = Counter(
    "messages_published_total",
    "Total messages acknowledged by Kafka",
    labelnames=("exchange", "topic"),
)
reconnects = Counter("ingestion_reconnects_total", "Feed reconnect attempts", ("exchange",))
invalid_frames = Counter("ingestion_invalid_frames_total", "Malformed feed frames", ("exchange",))

connected = Gauge("ingestion_ws_connected", "Subscribed feed socket currently open", ("exchange",))
last_frame = Gauge(
    "ingestion_last_frame_timestamp_seconds", "Unix time of last received data or control frame", ("exchange",)
)
last_ack = Gauge("ingestion_last_ack_timestamp_seconds", "Unix time of last successful Kafka send", ("exchange",))
pending_since = Gauge(
    "ingestion_publish_started_timestamp_seconds",
    "Unix time of the oldest Kafka send not yet confirmed, zero when none",
    ("exchange",),
)
watermark = Gauge(
    "ingestion_watermark_timestamp_seconds",
    "Unix time up to which every trade the exchange sent is in Kafka, zero before the first connection",
    ("exchange",),
)
publish_wait = Histogram(
    "ingestion_publish_wait_seconds",
    "Time from each Kafka send to its confirmation or failure",
    ("exchange",),
    buckets=(0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 120, 300),
)
