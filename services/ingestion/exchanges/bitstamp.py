from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from typing import Any

from services.market_data.models import MarketTradeMessage, Trade
from services.products import ASSETS

from .base import BaseExchange


class BitstampExchange(BaseExchange):
    name = "bitstamp"
    websocket_url = "wss://ws.bitstamp.net"
    # A quiet live_trades feed is valid. WebSocket ping/pong detects dropped connections.
    receive_timeout = None
    symbols = products = {f"live_trades_{asset.lower()}usd": f"{asset}-USD" for asset in ASSETS}

    def subscriptions(self) -> list[dict[str, Any]]:
        return [{"event": "bts:subscribe", "data": {"channel": channel}} for channel in self.products]

    def subscribed(self, payload: dict[str, Any]) -> Iterator[str]:
        if payload.get("event") == "bts:subscription_succeeded":
            yield payload["channel"]

    def normalize(self, payload: dict[str, Any]) -> MarketTradeMessage | None:
        event = payload.get("event")
        if event in ("bts:error", "bts:request_reconnect", "bts:unsubscription_succeeded"):
            raise ConnectionError(f"Bitstamp: {event}")
        if event != "trade":
            return None
        product = self.products[payload["channel"]]
        data = payload["data"]
        if type(data["type"]) is not int or data["type"] not in (0, 1):
            raise ValueError("Invalid Bitstamp trade type")
        if type(data["id"]) is not int or data["id"] <= 0:
            raise ValueError("Invalid Bitstamp execution ID")
        micros = str(data["microtimestamp"])
        if not micros.isdecimal() or len(micros) != 16:
            raise ValueError("Expected Unix microseconds")
        trade = Trade(
            exchange=self.name,
            trade_id=str(data["id"]),
            product_id=product,
            time=datetime(1970, 1, 1, tzinfo=UTC) + timedelta(microseconds=int(micros)),
            price=data["price"],
            size=data["amount"],
            side="BUY" if data["type"] == 0 else "SELL",
        )
        return MarketTradeMessage.from_trades(exchange=self.name, trades=[trade])
