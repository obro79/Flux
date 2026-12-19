"""One bounded, read-only snapshot of the local Flux processes."""

import asyncio
import json
import math
from contextlib import closing
from http.client import HTTPConnection, HTTPException
from time import time

from prometheus_client.parser import text_string_to_metric_families
from prometheus_client.samples import Sample

_VENUES = ("coinbase", "kraken", "bitstamp", "bitfinex")
_WORKERS = {
    "candles": (18102, "candle_builder"),
    "quotes": (18103, "raw_consumer"),
    "indicators": (18104, "indicator_engine"),
}
_TOPIC = "market_trades"
_MAX_BYTES = 512 * 1024


def _read(port: int, path: str) -> bytes:
    # No redirects, proxies or caller-supplied hosts.
    with closing(HTTPConnection("127.0.0.1", port, timeout=1.2)) as client:
        client.request("GET", path)
        with client.getresponse() as response:
            if response.status != 200 and not (path == "/ready" and response.status == 503):
                raise ValueError("Unexpected response status")
            body = response.read(_MAX_BYTES + 1)
            if len(body) > _MAX_BYTES or response.length:
                raise ValueError("Oversized or incomplete response")
            return body


def _scrape(port: int) -> list[Sample]:
    body = _read(port, "/metrics").decode("utf-8")
    samples = [
        point
        for family in text_string_to_metric_families(body)
        for point in family.samples
        if math.isfinite(point.value) and 0 <= point.value <= 2**53 - 1
    ]
    if not samples:
        raise ValueError("No usable samples")
    return samples


def _ready() -> dict:
    data = json.loads(_read(18100, "/ready"))
    checks = data.get("checks") if isinstance(data, dict) else None
    if not isinstance(checks, dict) or any(type(checks.get(key)) is not bool for key in ("redis", "postgres")):
        raise ValueError("Invalid readiness checks")
    return {"up": True, "redis": checks["redis"], "postgres": checks["postgres"]}


async def _probe(fetch, *args):
    try:
        async with asyncio.timeout(1.4):
            return await asyncio.to_thread(fetch, *args)
    except (OSError, HTTPException, ValueError, OverflowError, RecursionError):
        return None


def _sum(points: list[Sample], name: str, **labels: str) -> int | None:
    values = [p.value for p in points if p.name == name and labels.items() <= p.labels.items()]
    return int(sum(values)) if values else None


def _batch_p95(points: list[Sample]) -> float | None:
    """Interpolate cumulative batch buckets since startup, as histogram_quantile does."""
    try:
        buckets = sorted(
            (float(p.labels["le"]), p.value) for p in points if p.name == "consumer_batch_duration_seconds_bucket"
        )
    except (KeyError, ValueError):
        return None
    if len(buckets) < 2 or buckets[-1][0] != math.inf or not buckets[-1][1]:
        return None
    rank = 0.95 * buckets[-1][1]
    lower = previous = 0
    for upper, count in buckets:
        if not upper > lower or count < previous:
            return None
        if count >= rank:
            # The final open-ended bucket has no finite upper bound.
            estimate = lower if math.isinf(upper) else lower + (upper - lower) * (rank - previous) / (count - previous)
            return round(estimate * 1000, 3) if math.isfinite(estimate * 1000) else None
        lower, previous = upper, count
    return None


def _feed(points: list[Sample], venue: str) -> dict:
    rows = [p for p in points if p.labels.get("exchange") == venue]
    ack = next((p.value for p in rows if p.name == "ingestion_last_ack_timestamp_seconds"), 0)
    return {
        "venue": venue,
        "connected": _sum(rows, "ingestion_ws_connected") == 1,
        "published": _sum(rows, "messages_published_total", topic=_TOPIC) or 0,
        "ackAt": int(ack * 1000) if ack else None,
        "reconnects": _sum(rows, "ingestion_reconnects_total") or 0,
        "rejected": _sum(rows, "ingestion_rejected_trades_total") or 0,
    }


def _worker(role: str, points: list[Sample] | None) -> dict:
    _, group = _WORKERS[role]
    rows = [p for p in points or [] if p.labels.get("consumer_group") == group]
    if role == "candles":
        decisions = [p for p in points or [] if p.name == "candle_trades_total"]
        writes = _sum(points or [], "candle_flushes_total")
    else:
        decisions = [p for p in rows if p.name == "snapshot_trades_total"]
        writes = _sum(rows, "redis_writes_total", keyspace="crypto" if role == "quotes" else "indicator")
    counts = {
        result: sum(int(p.value) for p in decisions if p.labels.get("result") == result)
        for result in ("accepted", "new", "duplicate", "conflict", "late")
    }
    return {
        "role": role,
        "up": points is not None,
        "consumed": _sum(rows, "messages_consumed_total", topic=_TOPIC) or 0,
        "lag": _sum(rows, "consumer_lag", topic=_TOPIC),
        "pinned": _sum(rows, "consumer_pinned_offsets"),
        "trades": counts["accepted" if role == "candles" else "new"],
        "duplicates": counts["duplicate"],
        "conflicts": counts["conflict"] if role != "candles" else 0,
        "late": counts["late"] if role == "candles" else 0,
        "dlq": _sum(rows, "dlq_messages_total", topic=_TOPIC) or 0,
        "writes": writes or 0,
        "p95Ms": _batch_p95(rows),
    }


async def sample() -> dict:
    """Collect all five targets concurrently. Missing workers are distinct from idle ones."""
    api, ingestion, *workers = await asyncio.gather(
        _probe(_ready), _probe(_scrape, 18101), *(_probe(_scrape, port) for port, _ in _WORKERS.values())
    )
    return {
        "sampledAt": int(time() * 1000),
        "ingestionUp": ingestion is not None,
        "feeds": [_feed(ingestion or [], venue) for venue in _VENUES],
        "workers": [_worker(role, points) for role, points in zip(_WORKERS, workers, strict=True)],
        "api": api or {"up": False, "redis": False, "postgres": False},
    }
