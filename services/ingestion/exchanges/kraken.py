from collections.abc import Iterator
from typing import Any

from services.market_data.models import MarketTradeMessage
from services.products import ASSETS

from .base import BaseExchange
from .normalizers import normalize_kraken_message


class KrakenExchange(BaseExchange):
    name = "kraken"
    websocket_url = "wss://ws.kraken.com/v2"
    symbols = symbol_map = {f"{asset}/USD": f"{asset}-USD" for asset in ASSETS}

    def subscriptions(self) -> list[dict[str, Any]]:
        return [
            {
                "method": "subscribe",
                "params": {"channel": "trade", "snapshot": False, "symbol": list(self.symbol_map)},
            }
        ]

    def subscribed(self, payload: dict[str, Any]) -> Iterator[str]:
        if payload.get("method") == "subscribe" and payload["result"]["channel"] == "trade":
            yield payload["result"]["symbol"]

    def normalize(self, payload: dict[str, Any]) -> MarketTradeMessage | None:
        return normalize_kraken_message(payload, symbol_map=self.symbol_map)
