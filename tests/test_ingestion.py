import asyncio
import json
from unittest.mock import AsyncMock, MagicMock

import pytest

from services.ingestion.exchanges import base
from services.ingestion.exchanges.coinbase import CoinbaseExchange
from services.ingestion.exchanges.kraken import KrakenExchange
from services.market_data.models import MarketTradeMessage, Trade


def test_market_keys_preserve_trade_order_and_exclude_snapshots():
    venue = CoinbaseExchange()
    timestamp = "2026-01-01T00:00:00Z"
    row = dict(price="10", size="1", time=timestamp, product_id="BTC-USD", trade_id="1", side="BUY")
    message = venue.normalize(
        dict(
            channel="market_trades",
            timestamp=timestamp,
            events=[
                dict(type="snapshot", trades=[dict(row, trade_id="0")]),
                dict(type="update", trades=[row, dict(row, product_id="ETH-USD", trade_id="2")]),
                dict(type="update", trades=[dict(row, trade_id="3")]),
            ],
        )
    )
    producer = AsyncMock()
    asyncio.run(venue.publish(producer, message))
    sent = producer.send_and_wait.await_args_list
    assert [call.kwargs["key"] for call in sent] == [b"coinbase:BTC-USD", b"coinbase:ETH-USD"]
    batches = [MarketTradeMessage.model_validate_json(call.args[1]) for call in sent]
    assert [[t.trade_id for t in batch.events[0].trades] for batch in batches] == [["1", "3"], ["2"]]


def test_reconnect_resubscribes_and_cleans_up_on_cancellation(monkeypatch):
    exchange = KrakenExchange()
    monkeypatch.setattr(exchange, "ensure_topics", AsyncMock())
    socket = AsyncMock()
    socket.recv.side_effect = [b"{", "null", '{"success":false}', TimeoutError(), asyncio.CancelledError()]
    connect = MagicMock()
    connect.return_value.__aenter__.return_value = socket
    monkeypatch.setattr(base.websockets, "connect", connect)
    producer = AsyncMock()
    monkeypatch.setattr(base, "AIOKafkaProducer", MagicMock(return_value=producer))
    sleep = AsyncMock()
    monkeypatch.setattr(base.asyncio, "sleep", sleep)
    with pytest.raises(asyncio.CancelledError):
        asyncio.run(exchange.run())
    assert producer.stop.await_count == 3
    assert [call.args[0] for call in sleep.await_args_list] == [1, 2]
    assert socket.send.await_count == 3
    assert json.loads(socket.send.await_args.args[0])["params"]["snapshot"] is False
    producer.send_and_wait.assert_not_awaited()


def test_kafka_failure_closes_feed_before_retry(monkeypatch):
    exchange = KrakenExchange()
    monkeypatch.setattr(exchange, "ensure_topics", AsyncMock())
    connect = MagicMock()
    socket = connect.return_value.__aenter__.return_value
    socket.recv = AsyncMock(
        return_value=json.dumps(
            {
                "channel": "trade",
                "type": "update",
                "data": [
                    {
                        "symbol": "BTC/USD",
                        "side": "buy",
                        "price": 100,
                        "qty": 1,
                        "trade_id": 8,
                        "timestamp": "2026-01-01T00:00:00Z",
                    }
                ],
            }
        )
    )
    monkeypatch.setattr(base.websockets, "connect", connect)
    producer = AsyncMock()
    producer.send_and_wait.side_effect = base.KafkaError("unavailable")
    monkeypatch.setattr(base, "AIOKafkaProducer", MagicMock(return_value=producer))

    async def stop_at_retry(delay):
        connect.return_value.__aexit__.assert_awaited_once()
        producer.stop.assert_awaited_once()
        raise asyncio.CancelledError

    monkeypatch.setattr(base.asyncio, "sleep", stop_at_retry)
    with pytest.raises(asyncio.CancelledError):
        asyncio.run(exchange.run())
    producer.send_and_wait.assert_awaited_once()


def test_topic_creation_tolerates_concurrent_startup(monkeypatch):
    admin = AsyncMock()
    admin.list_topics.return_value = []
    admin.create_topics.return_value.topic_errors = [
        ("market_trades", 36, "Already exists"),
        ("market_trades.dlq", 0, None),
    ]
    monkeypatch.setattr(base, "AIOKafkaAdminClient", MagicMock(return_value=admin))
    asyncio.run(KrakenExchange().ensure_topics(["market_trades", "market_trades.dlq"]))
    admin.create_topics.assert_awaited_once()
    admin.close.assert_awaited_once()


@pytest.mark.parametrize("failure", [("market_trades.dlq", 29), ("market_trades.dlq", 29, "Access denied")])
def test_topic_failure_after_concurrent_creation_reaches_retry_loop(monkeypatch, failure):
    admin = AsyncMock()
    admin.list_topics.return_value = []
    admin.create_topics.return_value.topic_errors = [("market_trades", 36), failure]
    monkeypatch.setattr(base, "AIOKafkaAdminClient", MagicMock(return_value=admin))
    with pytest.raises(base.KafkaError, match="market_trades.dlq"):
        asyncio.run(KrakenExchange().ensure_topics(["market_trades", "market_trades.dlq"]))
    admin.close.assert_awaited_once()


def test_shutdown_ends_while_kafka_is_down(monkeypatch):
    # An idempotent aiokafka producer retries its batch until the broker returns,
    # and stop() waits for that batch.
    monkeypatch.setattr(base, "PRODUCER_STOP_SECONDS", 0.01)
    exchange = KrakenExchange()
    monkeypatch.setattr(exchange, "ensure_topics", AsyncMock())

    async def run():
        sending, broker_back = asyncio.Event(), asyncio.Event()

        async def send(*args, **kwargs):
            sending.set()
            await broker_back.wait()

        async def one_trade():
            trade = Trade(
                exchange="kraken",
                product_id="BTC-USD",
                trade_id="1",
                price=1,
                size=1,
                side="BUY",
                time="2026-01-01T00:00:00Z",
            )
            yield None, MarketTradeMessage.from_trades(exchange="kraken", trades=[trade])

        producer = AsyncMock(send_and_wait=send, stop=broker_back.wait)
        monkeypatch.setattr(base, "AIOKafkaProducer", MagicMock(return_value=producer))
        monkeypatch.setattr(exchange, "messages", one_trade)
        adapter = asyncio.create_task(exchange.run())
        await sending.wait()
        adapter.cancel()
        done, _ = await asyncio.wait([adapter], timeout=1)
        broker_back.set()
        assert done and adapter.cancelled()

    asyncio.run(run())
