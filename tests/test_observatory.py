import asyncio
import json
from threading import Barrier
from unittest.mock import MagicMock

import pytest

from services.observatory import sample as sampler

FEEDS = b"""
# TYPE messages_published_total counter
messages_published_total{exchange="coinbase",topic="market_trades"} 42
messages_published_total{exchange="coinbase",topic="other"} 83
messages_published_total{exchange="private-host",topic="market_trades"} 88
ingestion_ws_connected{exchange="coinbase"} 1
ingestion_last_ack_timestamp_seconds{exchange="coinbase"} 1797500000.125
ingestion_reconnects_total{exchange="coinbase"} 3
ingestion_rejected_trades_total{exchange="coinbase"} 2
ingestion_last_ack_timestamp_seconds{exchange="kraken"} NaN
"""

CANDLES = b"""
messages_consumed_total{consumer_group="candle_builder",topic="market_trades",exchange="coinbase"} 6
messages_consumed_total{consumer_group="candle_builder",topic="market_trades",exchange="kraken"} 7
consumer_lag{consumer_group="candle_builder",topic="market_trades",partition="0"} 3
consumer_lag{consumer_group="candle_builder",topic="market_trades",partition="1"} 4
consumer_pinned_offsets{consumer_group="candle_builder"} 5
dlq_messages_total{consumer_group="candle_builder",topic="market_trades",exchange="unknown",error_type="secret"} 3
candle_trades_total{result="accepted"} 50
candle_trades_total{result="duplicate"} 2
candle_trades_total{result="late"} 1
candle_flushes_total 6
# TYPE consumer_batch_duration_seconds histogram
consumer_batch_duration_seconds_bucket{consumer_group="candle_builder",le="0.01"} 90
consumer_batch_duration_seconds_bucket{consumer_group="candle_builder",le="0.02"} 100
consumer_batch_duration_seconds_bucket{consumer_group="candle_builder",le="+Inf"} 100
"""

SNAPSHOTS = b"""
messages_consumed_total{consumer_group="raw_consumer",topic="market_trades",exchange="bitstamp"} 7
snapshot_trades_total{consumer_group="raw_consumer",result="new",exchange="bitstamp"} 25
snapshot_trades_total{consumer_group="raw_consumer",result="duplicate",exchange="coinbase"} 2
snapshot_trades_total{consumer_group="raw_consumer",result="conflict",exchange="kraken"} 1
snapshot_trades_total{consumer_group="indicator_engine",result="new",exchange="coinbase"} 26
redis_writes_total{consumer_group="raw_consumer",exchange="bitstamp",keyspace="crypto"} 14
redis_writes_total{consumer_group="indicator_engine",exchange="coinbase",keyspace="indicator"} 40
consumer_lag{consumer_group="raw_consumer",topic="market_trades",partition="0"} 0
consumer_pinned_offsets{consumer_group="indicator_engine"} +Inf
"""


def test_parallel_snapshot_is_allowlisted_and_separates_worker_groups(monkeypatch):
    arrivals = Barrier(5)
    fixtures = {
        18100: b'{"checks":{"redis":true,"postgres":false,"private":"secret"}}',
        18101: FEEDS,
        18102: CANDLES,
        18103: SNAPSHOTS,
        18104: SNAPSHOTS,
    }

    def read(port, path):
        assert path == ("/ready" if port == 18100 else "/metrics")
        arrivals.wait(timeout=1)
        return fixtures[port]

    monkeypatch.setattr(sampler, "_read", read)
    result = asyncio.run(sampler.sample())
    assert set(result) == {"sampledAt", "ingestionUp", "feeds", "workers", "api"}
    assert result["sampledAt"] > 10**12
    assert result["api"] == {"up": True, "redis": True, "postgres": False}
    assert result["ingestionUp"]
    assert [row["venue"] for row in result["feeds"]] == ["coinbase", "kraken", "bitstamp", "bitfinex"]
    assert result["feeds"][0] == dict(
        venue="coinbase", connected=True, published=42, ackAt=1797500000125, reconnects=3, rejected=2
    )
    assert result["feeds"][1]["ackAt"] is None
    candles, quotes, indicators = result["workers"]
    assert candles == dict(
        role="candles",
        up=True,
        consumed=13,
        lag=7,
        pinned=5,
        trades=50,
        duplicates=2,
        conflicts=0,
        late=1,
        dlq=3,
        writes=6,
        p95Ms=15,
    )
    assert quotes == dict(
        role="quotes",
        up=True,
        consumed=7,
        lag=0,
        pinned=None,
        trades=25,
        duplicates=2,
        conflicts=1,
        late=0,
        dlq=0,
        writes=14,
        p95Ms=None,
    )
    assert indicators["role"] == "indicators"
    assert indicators["writes"] == 40 and indicators["trades"] == 26
    assert indicators["lag"] is indicators["pinned"] is None
    public = json.dumps(result, allow_nan=False)
    assert "secret" not in public and "private" not in public


def test_faults_are_isolated_and_missing_lag_is_not_zero(monkeypatch):
    def read(port, path):
        if port == 18100:
            return b'{"checks":{"postgres":"secret","redis":true}}'
        if port == 18101:
            raise ConnectionRefusedError("secret")
        if port == 18102:
            return b"bad metric"
        if port == 18103:
            raise TimeoutError("secret")
        return SNAPSHOTS

    monkeypatch.setattr(sampler, "_read", read)
    result = asyncio.run(sampler.sample())
    assert not result["ingestionUp"] and not result["api"]["up"]
    assert all(not row["connected"] for row in result["feeds"])
    assert [worker["up"] for worker in result["workers"]] == [False, False, True]
    assert result["workers"][0]["lag"] is None
    assert "secret" not in json.dumps(result)


@pytest.mark.parametrize("status,body", [(302, b"redirect"), (200, b"x" * (sampler._MAX_BYTES + 1))])
def test_bounds_response_and_never_follows_redirects(monkeypatch, status, body):
    client = MagicMock()
    response = client.getresponse.return_value.__enter__.return_value
    response.status = status
    response.read.return_value = body
    response.length = 0
    factory = MagicMock(return_value=client)
    monkeypatch.setattr(sampler, "HTTPConnection", factory)
    with pytest.raises(ValueError):
        sampler._read(18101, "/metrics")
    factory.assert_called_once_with("127.0.0.1", 18101, timeout=1.2)
    client.request.assert_called_once_with("GET", "/metrics")
    client.close.assert_called_once()
    if status == 200:
        response.read.assert_called_once_with(sampler._MAX_BYTES + 1)


def test_degraded_503_readiness_still_returns_dependency_checks(monkeypatch):
    client = MagicMock()
    response = client.getresponse.return_value.__enter__.return_value
    response.status = 503
    response.read.return_value = b'{"status":"degraded","checks":{"redis":false,"postgres":true}}'
    response.length = 0
    monkeypatch.setattr(sampler, "HTTPConnection", MagicMock(return_value=client))
    assert sampler._ready() == dict(up=True, redis=False, postgres=True)
