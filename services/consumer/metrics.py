from functools import cache

from prometheus_client import Counter, Gauge, Histogram, Info


@cache
def series(metric, *labels: str):
    """metric.labels(...), looked up once. Finding a counter costs more than adding to it.

    Only for labels with few values. A series given to remove() must not be kept here.
    """
    return metric.labels(*labels)


indicator_moments = Info("indicator_moments", "Rolling statistics backend for the indicator catalog")

messages_consumed_total = Counter(
    "messages_consumed_total",
    "Total messages consumed from Kafka",
    labelnames=("consumer_group", "topic", "exchange"),
)
redis_writes_total = Counter(
    "redis_writes_total",
    "Total writes to Redis",
    labelnames=("consumer_group", "exchange", "keyspace"),
)
dlq_messages_total = Counter(
    "dlq_messages_total",
    "Total messages sent to dead letter queue",
    labelnames=("consumer_group", "topic", "error_type", "exchange"),
)
consumer_lag = Gauge(
    "consumer_lag",
    "Current consumer lag in Kafka",
    labelnames=("consumer_group", "topic", "partition"),
)

candle_trades_total = Counter(
    "candle_trades_total",
    "Trade decisions made by the candle builder",
    labelnames=("result",),
)
candle_corrections_total = Counter(
    "candle_corrections_total",
    "Candles written again because a trade or the feed's own word came after they were stored",
)
candle_flushes_total = Counter(
    "candle_flushes_total",
    "Candle writes acknowledged by PostgreSQL, including idempotent retries",
)

_DURATION_BUCKETS = (0.0001, 0.0005, 0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60)
consumer_batch_duration_seconds = Histogram(
    "consumer_batch_duration_seconds",
    "Successful nonempty batch duration including flush and commit, excluding poll",
    ("consumer_group",),
    buckets=_DURATION_BUCKETS,
)
consumer_commit_duration_seconds = Histogram(
    "consumer_commit_duration_seconds",
    "Kafka offset commit attempt duration, including failures",
    ("consumer_group",),
    buckets=_DURATION_BUCKETS,
)
consumer_pinned_offsets = Gauge(
    "consumer_pinned_offsets",
    "Sum of processed minus acknowledged offset positions after a successful batch",
    ("consumer_group",),
)
consumer_event_age_seconds = Histogram(
    "consumer_event_age_seconds",
    "First valid trade age per partition per batch at handling, including replay, floored at zero",
    ("consumer_group",),
    buckets=(0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 300, 1800, 3600, 86400),
)
consumer_future_events_total = Counter(
    "consumer_future_events_total",
    "Event age samples with trade timestamps ahead of the consumer clock",
    ("consumer_group",),
)

snapshot_trades_total = Counter(
    "snapshot_trades_total",
    "Trade decisions before creating Redis snapshots",
    ("consumer_group", "exchange", "result"),
)
snapshot_dedup_entries = Gauge(
    "snapshot_dedup_entries",
    "Trade IDs retained by the local snapshot consumer",
    ("consumer_group",),
)
snapshot_dedup_evictions_total = Counter(
    "snapshot_dedup_evictions_total",
    "Trade IDs removed when the snapshot cache reaches capacity",
    ("consumer_group",),
)
snapshot_write_duration_seconds = Histogram(
    "snapshot_write_duration_seconds",
    "Redis snapshot batch write duration including retries and failures",
    ("consumer_group",),
    buckets=_DURATION_BUCKETS,
)
