import json

import pytest
from pydantic import ValidationError

from services.market_data.models import ConnectionLost, MarketTradeMessage, Trade, Watermark, parse_record


def test_market_trade_message_parses_coinbase_market_trades_payload() -> None:
    payload = {
        "channel": "market_trades",
        "exchange": "coinbase",
        "timestamp": "2026-04-13T22:37:22.952905057Z",
        "events": [
            {
                "type": "update",
                "trades": [
                    {
                        "exchange": "coinbase",
                        "product_id": "BTC-USD",
                        "trade_id": "1000273158",
                        "price": "74214",
                        "size": "0.0173",
                        "time": "2026-04-13T22:37:22.888019Z",
                        "side": "BUY",
                    }
                ],
            }
        ],
    }

    message = MarketTradeMessage(**payload)

    assert message.channel == "market_trades"
    assert message.exchange == "coinbase"
    assert len(message.events) == 1
    trade = message.events[0].trades[0]
    assert trade.exchange == "coinbase"
    assert trade.product_id == "BTC-USD"
    assert trade.trade_id == "1000273158"
    assert trade.price == 74214.0
    assert trade.size == 0.0173
    assert trade.side == "BUY"
    assert trade.time.isoformat() == "2026-04-13T22:37:22.888019+00:00"


def valid_trade():
    return dict(
        exchange="demo",
        trade_id="1",
        product_id="ETH-USD",
        price="1",
        size="2",
        side="SELL",
        time="2026-01-01T00:00:00Z",
    )


@pytest.mark.parametrize("field", ["price", "size"])
@pytest.mark.parametrize("value", [False, True, 0, -1, "NaN", "inf", "-inf", 1e999])
def test_invalid_amounts_are_rejected(field, value):
    with pytest.raises(ValidationError):
        Trade(**{**valid_trade(), field: value})


@pytest.mark.parametrize(
    "changes",
    [
        {"trade_id": " "},
        {"exchange": ""},
        {"product_id": "BTC:USD"},
        {"time": "2026-01-01T00:00:00"},
        {"side": "invalid"},
    ],
)
def test_invalid_trade_metadata(changes):
    with pytest.raises(ValidationError):
        Trade(**{**valid_trade(), **changes})


@pytest.mark.parametrize(
    "changes",
    [
        {"exchange": "coinbase"},
        {"channel": "fake"},
        {"timestamp": "2026-01-01T00:00:00"},
        {"events": []},
        {"events": [{"trades": []}]},
    ],
)
def test_invalid_envelopes_are_rejected(changes):
    payload = dict(exchange="demo", timestamp=valid_trade()["time"], events=[{"trades": [valid_trade()]}])
    with pytest.raises(ValidationError):
        MarketTradeMessage(**{**payload, **changes})


START, END = "2026-01-01T00:00:00Z", "2026-01-01T00:00:09Z"


@pytest.mark.parametrize(
    "record",
    [
        Watermark(exchange="kraken", through=START),
        ConnectionLost(exchange="kraken", start=START, end=END),
        ConnectionLost(exchange="kraken", start=None, end=END),
        MarketTradeMessage.from_trades(exchange="demo", trades=[Trade(**valid_trade())]),
    ],
)
def test_every_record_of_the_topic_survives_json(record):
    assert parse_record(json.loads(record.model_dump_json())) == record


@pytest.mark.parametrize(
    "payload",
    [
        None,
        [],
        {"channel": ["watermark"]},
        {"channel": "watermark", "exchange": "kraken"},
        {"channel": "watermark", "exchange": "kraken", "through": "2026-01-01T00:00:00"},
        {"channel": "connection_lost", "exchange": "kraken", "end": END},
        {"channel": "connection_lost", "exchange": "kraken", "start": END, "end": START},
    ],
)
def test_invalid_records_are_rejected(payload):
    with pytest.raises(ValidationError):
        parse_record(payload)
