import asyncio
import json
from contextlib import aclosing
from unittest.mock import AsyncMock, MagicMock

import pytest
from aiokafka.errors import KafkaError
from prometheus_client import REGISTRY
from websockets.protocol import State

from services.ingestion.exchanges import VENUES, base
from services.ingestion.exchanges.kraken import KrakenExchange


def sample(metric, venue="kraken"):
    return REGISTRY.get_sample_value(f"ingestion_{metric}", {"exchange": venue})


def trade_frame():
    return json.dumps(
        {
            "channel": "trade",
            "type": "update",
            "data": [
                {
                    "symbol": "BTC/USD",
                    "side": "buy",
                    "trade_id": 8,
                    "price": 100,
                    "qty": 1,
                    "timestamp": "2026-01-01T00:00:00Z",
                }
            ],
        }
    )


def test_all_venues_export_connection_and_pending_state_before_startup():
    for name, adapter in VENUES.items():
        adapter()
        assert sample("ws_connected", name) == 0
        assert sample("publish_started_timestamp_seconds", name) == 0


def test_socket_state_and_frame_receipt_are_independent_of_kafka(monkeypatch):
    venue = KrakenExchange()
    connect = MagicMock()
    socket = connect.return_value.__aenter__.return_value
    socket.state = State.OPEN
    monkeypatch.setattr(base.websockets, "connect", connect)
    ack_before = sample("last_ack_timestamp_seconds")
    venue.last_frame.set(0)

    async def receive():
        assert sample("ws_connected") == 1
        if socket.recv.await_count == 1:
            return '{"channel":"heartbeat"}'
        assert sample("last_frame_timestamp_seconds") > 0
        return trade_frame()

    socket.recv = AsyncMock(side_effect=receive)

    async def run():
        async with aclosing(venue.messages()) as messages:
            received, _ = await anext(messages)
            assert sample("last_frame_timestamp_seconds") == received.timestamp()
            assert sample("last_ack_timestamp_seconds") == ack_before
            socket.state = State.CLOSED
            assert sample("ws_connected") == 0
        socket.state = State.OPEN
        assert sample("ws_connected") == 0

    asyncio.run(run())


@pytest.mark.parametrize("error", [None, KafkaError, asyncio.CancelledError])
def test_pending_wait_and_ack_lifecycle(error):
    venue = KrakenExchange()
    venue.last_ack.set(0)
    attempts = sample("publish_wait_seconds_count")
    producer = AsyncMock()

    async def send(*args, **kwargs):
        assert sample("publish_started_timestamp_seconds") > 0
        assert sample("last_ack_timestamp_seconds") == 0
        assert sample("publish_wait_seconds_count") == attempts
        if error:
            raise error()

    producer.send_and_wait.side_effect = send
    publish = venue.publish(producer, venue.parse(trade_frame()))
    if error:
        with pytest.raises(error):
            asyncio.run(publish)
        assert sample("last_ack_timestamp_seconds") == 0
    else:
        asyncio.run(publish)
        assert sample("last_ack_timestamp_seconds") > 0
    assert sample("publish_started_timestamp_seconds") == 0
    assert sample("publish_wait_seconds_count") == attempts + 1


@pytest.mark.parametrize("error", [ConnectionError, asyncio.CancelledError])
def test_subscription_failure_never_marks_connection_ready(monkeypatch, error):
    venue = KrakenExchange()
    connect = MagicMock()
    socket = connect.return_value.__aenter__.return_value
    socket.state = State.OPEN
    socket.send = AsyncMock(side_effect=error())
    monkeypatch.setattr(base.websockets, "connect", connect)
    with pytest.raises(error):
        asyncio.run(anext(venue.messages()))
    assert sample("ws_connected") == 0
    connect.return_value.__aexit__.assert_awaited_once()


def test_coinbase_frame_with_a_non_object_event_is_counted():
    before = sample("invalid_frames_total", "coinbase") or 0
    frame = {"channel": "market_trades", "timestamp": "2026-01-01T00:00:00Z", "events": [5]}
    assert VENUES["coinbase"]().parse(json.dumps(frame)) is None
    assert sample("invalid_frames_total", "coinbase") == before + 1
