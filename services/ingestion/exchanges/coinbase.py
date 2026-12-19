from typing import Any

from services.market_data.models import MarketTradeMessage
from services.products import PRODUCTS

from .base import BaseExchange
from .normalizers import normalize_coinbase_message


class CoinbaseExchange(BaseExchange):
    name = "coinbase"
    websocket_url = "wss://advanced-trade-ws.coinbase.com"
    tickers = PRODUCTS

    def subscriptions(self) -> list[dict[str, Any]]:
        return [
            {"type": "subscribe", "product_ids": list(self.tickers), "channel": "market_trades"},
            {"type": "subscribe", "channel": "heartbeats"},
        ]

    def normalize(self, payload: dict[str, Any]) -> MarketTradeMessage | None:
        return normalize_coinbase_message(payload)
