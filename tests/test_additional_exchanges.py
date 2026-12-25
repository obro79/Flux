import asyncio
import json
from unittest.mock import AsyncMock

import pytest

from services.ingestion.exchanges import VENUES
from services.ingestion.exchanges.bitfinex import BitfinexExchange
from services.ingestion.exchanges.bitstamp import BitstampExchange
from services.market_data.models import MarketTradeMessage

ASSETS = "BTC ETH SOL XRP DOGE ADA LINK AVAX LTC SUI XLM DOT".split()
BITFINEX = (
    "tBTCUSD tETHUSD tSOLUSD tXRPUSD tDOGE:USD tADAUSD tLINK:USD tAVAX:USD tLTCUSD tSUIUSD tXLMUSD tDOTUSD".split()
)
STAMP = {
    "event": "trade",
    "channel": "live_trades_ethusd",
    "data": {
        "id": 42156789,
        "timestamp": "1735689600",
        "microtimestamp": "1735689600123456",
        "amount": 0.013,
        "amount_str": "0.01300000",
        "price": 3420.52,
        "type": 1,
    },
}
ACK = {"event": "subscribed", "channel": "trades", "symbol": "tSOLUSD", "pair": "SOLUSD", "chanId": 19111}
ROW = [404262833, 1735689600123, -0.32, 162.85]


def published(venue, payload):
    message = venue.parse(json.dumps(payload))
    assert message is not None
    producer = AsyncMock()

    async def confirmed(*args, **kwargs):
        future = asyncio.get_running_loop().create_future()
        future.set_result(None)
        return future

    producer.send.side_effect = confirmed
    asyncio.run(venue.publish(producer, message))
    producer.send.assert_awaited_once()
    sent = producer.send.await_args
    assert sent.args[0] == "market_trades"
    batch = MarketTradeMessage.model_validate_json(sent.args[1])
    (trade,) = batch.events[0].trades
    assert batch.timestamp == trade.time
    return sent.kwargs["key"], trade


def test_bitstamp_live_trades():
    venue = BitstampExchange()
    assert venue.subscriptions() == [
        {"event": "bts:subscribe", "data": {"channel": f"live_trades_{asset.lower()}usd"}} for asset in ASSETS
    ]
    assert venue.parse('{"event":"bts:subscription_succeeded","channel":"live_trades_ethusd","data":{}}') is None
    assert venue.parse('{"event":"bts:heartbeat"}') is None
    key, trade = published(venue, STAMP)
    assert key == b"bitstamp:ETH-USD"
    assert trade.trade_id == "42156789"
    assert trade.taker_side == "SELL"
    assert trade.time.isoformat() == "2025-01-01T00:00:00.123456+00:00"
    assert trade.size == 0.013
    assert trade.price == 3420.52
    assert published(venue, dict(STAMP, data=dict(STAMP["data"], type=0)))[1].side == "BUY"
    assert venue.parse(json.dumps(dict(STAMP, channel="live_trades_ethusr"))) is None


@pytest.mark.parametrize(
    "bad", [{"type": 2}, {"type": True}, {"microtimestamp": "1735689600"}, {"price": 0}, {"id": None}]
)
def test_invalid_bitstamp_rows(bad):
    assert BitstampExchange().parse(json.dumps(dict(STAMP, data={**STAMP["data"], **bad}))) is None


def test_bitfinex_only_publishes_executions_from_current_session():
    venue = BitfinexExchange()
    assert venue.subscriptions() == [
        {"event": "subscribe", "channel": "trades", "symbol": symbol} for symbol in BITFINEX
    ]
    assert venue.parse(json.dumps(ACK)) is None
    for frame in ([19111, "hb"], [19111, [ROW]], [19111, "tu", ROW], [1, "te", ROW], [19111, "te", []]):
        assert venue.parse(json.dumps(frame)) is None
    key, trade = published(venue, [19111, "te", ROW])
    assert key == b"bitfinex:SOL-USD"
    assert trade.size == 0.32
    assert trade.price == 162.85
    assert trade.side == "SELL"
    assert trade.time.isoformat() == "2025-01-01T00:00:00.123000+00:00"
    assert published(venue, [19111, "te", [404262834, 1735689600124, 0.32, 162.85]])[1].side == "BUY"
    venue.subscriptions()
    assert venue.parse(json.dumps([19111, "te", ROW])) is None


def test_pause_during_bitfinex_maintenance():
    venue = BitfinexExchange()
    venue.parse(json.dumps(ACK))
    venue.parse('{"event":"info","code":20060}')
    assert venue.parse(json.dumps([19111, "te", ROW])) is None
    with pytest.raises(ConnectionError):
        venue.parse('{"event":"info","code":20061}')


@pytest.mark.parametrize(
    ("venue", "payload"),
    [
        (BitstampExchange, {"event": "bts:error"}),
        (BitstampExchange, {"event": "bts:request_reconnect"}),
        (BitfinexExchange, {"event": "info", "code": 20051}),
        (BitfinexExchange, {"event": "error", "code": 10300}),
    ],
)
def test_control_messages_trigger_reconnect(venue, payload):
    with pytest.raises(ConnectionError):
        venue().parse(json.dumps(payload))


def test_coinbase_and_kraken_subscribe_to_the_whole_catalog():
    assert VENUES["coinbase"]().subscriptions()[0]["product_ids"] == [f"{asset}-USD" for asset in ASSETS]
    assert VENUES["kraken"]().subscriptions()[0]["params"]["symbol"] == [f"{asset}/USD" for asset in ASSETS]


@pytest.mark.parametrize(("asset", "symbol"), zip(ASSETS, BITFINEX, strict=True))
def test_all_venues_publish_the_same_usd_product(asset, symbol):
    product = f"{asset}-USD"
    timestamp = "2025-01-01T00:00:00Z"
    trade = dict(price=10, trade_id="42", side="buy")
    frames = {
        "coinbase": dict(
            channel="market_trades",
            timestamp=timestamp,
            events=[dict(type="update", trades=[dict(trade, product_id=product, time=timestamp, size=1)])],
        ),
        "kraken": dict(channel="trade", data=[dict(trade, symbol=f"{asset}/USD", timestamp=timestamp, qty=1)]),
        "bitstamp": dict(STAMP, channel=f"live_trades_{asset.lower()}usd"),
        "bitfinex": [19111, "te", ROW],
    }
    for name, frame in frames.items():
        venue = VENUES[name]()
        if name == "bitfinex":
            venue.parse(json.dumps(dict(ACK, symbol=symbol)))
        key, normalized = published(venue, frame)
        assert key == f"{name}:{product}".encode()
        assert normalized.product_id == product
