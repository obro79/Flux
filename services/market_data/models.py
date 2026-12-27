from __future__ import annotations

from datetime import datetime, timedelta
from typing import Annotated, Literal, Self

from pydantic import AwareDatetime, BaseModel, Field, StringConstraints, field_validator, model_validator

Identifier = Annotated[str, StringConstraints(pattern=r"^[^:\s\x00]+$")]
Amount = Annotated[float, Field(gt=0, allow_inf_nan=False)]
Side = Literal["BUY", "SELL"]
# The workers refuse a trade that is further ahead of its Kafka record.
MAX_TRADE_SKEW = timedelta(minutes=5)


def market_key(exchange: str, product_id: str) -> bytes:
    """Stable Kafka partition key for all publishers."""
    return f"{exchange}:{product_id}".encode()


class Trade(BaseModel):
    exchange: Identifier
    trade_id: Annotated[str, StringConstraints(pattern=r"^\S+$")]
    product_id: Identifier
    price: Amount
    size: Amount
    side: Side
    time: AwareDatetime

    @field_validator("price", "size", mode="before")
    @classmethod
    def reject_boolean(cls, value: object) -> object:
        if isinstance(value, bool):
            raise ValueError("Expected a number")
        return value

    @property
    def taker_side(self) -> Side:
        """Keep the original venue side on the wire. Coinbase reports the maker."""
        if self.exchange == "coinbase":
            return "SELL" if self.side == "BUY" else "BUY"
        return self.side


class Event(BaseModel):
    type: Literal["update", "snapshot"] = "update"
    trades: list[Trade] = Field(min_length=1)


class MarketTradeMessage(BaseModel):
    channel: Literal["market_trades"] = "market_trades"
    exchange: Identifier
    timestamp: AwareDatetime
    events: list[Event] = Field(min_length=1)

    @model_validator(mode="after")
    def check_exchange(self) -> Self:
        # Plain loops: this runs for every message, and any() with a generator takes twice as long.
        for event in self.events:
            for trade in event.trades:
                if trade.exchange != self.exchange:
                    raise ValueError("Every trade must match the envelope exchange")
        return self

    @classmethod
    def from_trades(
        cls,
        *,
        exchange: str,
        trades: list[Trade],
        event_type: str = "update",
        timestamp: datetime | None = None,
    ) -> Self:
        event = Event(type=event_type, trades=trades)
        return cls(
            exchange=exchange,
            timestamp=timestamp if timestamp is not None else max(trade.time for trade in event.trades),
            events=[event],
        )


class Watermark(BaseModel):
    """Every trade the exchange sent on this connection up to `through` is in the topic before this record.

    The publisher writes one about every second, also when a market is quiet, to every partition.
    `through` is the publisher's clock, not a trade time: a trade can take a moment to come from
    the exchange, so allow a grace period after a minute ends before trusting it for that minute.
    Without a connection there are no watermarks. The synthetic demo publisher writes none.
    """

    channel: Literal["watermark"] = "watermark"
    exchange: Identifier
    through: AwareDatetime


class ConnectionLost(BaseModel):
    """Trades the exchange sent between `start` and `end` may be missing for good.

    It comes before the first watermark after the loss. While an outage lasts the record is
    repeated with the same `start` and a later `end`. `start` is None when the publisher has just
    been started and does not know: then it is the last watermark of this exchange in the topic.
    A trade can take a while to come from the exchange, so one stamped before `start` can be missing
    too. The candle worker therefore also doubts the minutes that were not settled at `start`.
    """

    channel: Literal["connection_lost"] = "connection_lost"
    exchange: Identifier
    start: AwareDatetime | None
    end: AwareDatetime

    @model_validator(mode="after")
    def check_order(self) -> Self:
        if self.start is not None and self.end < self.start:
            raise ValueError("A lost connection cannot end before it starts")
        return self


type FeedState = Watermark | ConnectionLost


def parse_record(payload: object) -> MarketTradeMessage | FeedState:
    """Validate one record of the market_trades topic. Its channel says what it is."""
    channel = payload.get("channel") if isinstance(payload, dict) else None
    if channel == "watermark":
        return Watermark.model_validate(payload)
    if channel == "connection_lost":
        return ConnectionLost.model_validate(payload)
    return MarketTradeMessage.model_validate(payload)
