from __future__ import annotations

from datetime import datetime
from typing import Annotated, Literal, Self

from pydantic import AwareDatetime, BaseModel, Field, StringConstraints, field_validator, model_validator

Identifier = Annotated[str, StringConstraints(pattern=r"^[^:\s\x00]+$")]
Amount = Annotated[float, Field(gt=0, allow_inf_nan=False)]
Side = Literal["BUY", "SELL"]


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
