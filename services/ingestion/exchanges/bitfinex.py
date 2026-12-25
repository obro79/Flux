from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from typing import Any

from services.market_data.models import MarketTradeMessage, Trade
from services.products import ASSETS

from .base import BaseExchange


class BitfinexExchange(BaseExchange):
    name = "bitfinex"
    websocket_url = "wss://api-pub.bitfinex.com/ws/2"
    symbols = products = {(f"t{asset}:USD" if len(asset) > 3 else f"t{asset}USD"): f"{asset}-USD" for asset in ASSETS}

    def __init__(self, bootstrap_servers: str | None = None) -> None:
        super().__init__(bootstrap_servers)
        self.channels: dict[int, str] = {}
        self.maintenance = False

    def subscriptions(self) -> list[dict[str, Any]]:
        # chanId is assigned by the server and scoped to a single connection.
        self.channels.clear()
        self.maintenance = False
        return [{"event": "subscribe", "channel": "trades", "symbol": symbol} for symbol in self.products]

    def subscribed(self, payload: dict[str, Any]) -> Iterator[str]:
        if payload.get("event") == "subscribed" and payload.get("channel") == "trades":
            yield payload["symbol"]

    def complete(self) -> bool:
        return super().complete() and not self.maintenance

    def normalize(self, payload: dict[str, Any]) -> None:
        event = payload.get("event")
        if event in ("error", "unsubscribed"):
            raise ConnectionError(f"Bitfinex: {event} {payload.get('code')}")
        if event == "info":
            code = payload.get("code")
            if code in (20051, 20061):
                raise ConnectionError(f"Bitfinex requested resubscription: {code}")
            if code == 20060 or payload.get("platform") == {"status": 0}:
                self.maintenance = True
        if event == "subscribed" and payload.get("channel") == "trades":
            channel = payload["chanId"]
            if type(channel) is not int:
                raise ValueError("Invalid Bitfinex channel ID")
            self.channels[channel] = self.products[payload["symbol"]]

    def normalize_array(self, payload: list[Any]) -> MarketTradeMessage | None:
        # Ignore snapshots, heartbeats and the subsequent update (tu) of each execution (te).
        if self.maintenance or len(payload) != 3 or payload[1] != "te":
            return None
        channel, _, row = payload
        if type(channel) is not int or not isinstance(row, list):
            raise ValueError("Invalid Bitfinex execution")
        trade_id, millis, amount, price = row
        if type(trade_id) is not int or trade_id <= 0 or type(millis) is not int or not 10**12 <= millis < 10**13:
            raise ValueError("Expected Bitfinex execution ID and Unix milliseconds")
        if type(amount) not in (int, float):
            raise ValueError("Expected signed Bitfinex amount")
        trade = Trade(
            exchange=self.name,
            trade_id=str(trade_id),
            product_id=self.channels[channel],
            time=datetime(1970, 1, 1, tzinfo=UTC) + timedelta(milliseconds=millis),
            price=price,
            size=abs(amount),
            side="BUY" if amount > 0 else "SELL",
        )
        return MarketTradeMessage.from_trades(exchange=self.name, trades=[trade])
