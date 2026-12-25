from collections.abc import Callable, Mapping
from typing import Any

from prometheus_client import Counter

from services.market_data.models import Event, MarketTradeMessage, Trade

rejected_trades = Counter("ingestion_rejected_trades_total", "Malformed or unmapped feed trades", ("exchange",))


def _keep_valid(rows: object, exchange: str, to_trade: Callable[[Any], Trade]) -> list[Trade]:
    """Convert each row by itself, so one bad trade is counted and its siblings survive."""
    if not isinstance(rows, list):
        raise ValueError("Expected an array of trades")
    trades = []
    for row in rows:
        try:
            trades.append(to_trade(row))
        except (KeyError, TypeError, ValueError):
            rejected_trades.labels(exchange).inc()
    return trades


def _trade_id(value: object) -> object:
    """Feeds may send whole numbers. Leave anything else for Trade to accept or reject."""
    return str(value) if type(value) is int else value


def _coinbase_trade(row: Mapping[str, Any]) -> Trade:
    return Trade(
        exchange="coinbase",
        trade_id=_trade_id(row["trade_id"]),
        product_id=row["product_id"],
        price=row["price"],
        size=row["size"],
        side=str(row["side"]).upper(),
        time=row["time"],
    )


def normalize_coinbase_message(payload: Mapping[str, Any]) -> MarketTradeMessage | None:
    if payload.get("channel") != "market_trades":
        return None
    events = []
    for event in payload["events"]:
        trades = _keep_valid(event["trades"], "coinbase", _coinbase_trade)
        if trades:
            events.append(Event(type=event.get("type", "update"), trades=trades))
    if not events:
        return None
    return MarketTradeMessage(
        exchange="coinbase",
        events=events,
        timestamp=payload["timestamp"],
    )


def normalize_kraken_message(
    payload: Mapping[str, Any],
    *,
    symbol_map: Mapping[str, str],
) -> MarketTradeMessage | None:
    if payload.get("channel") != "trade":
        return None

    def kraken_trade(row: Mapping[str, Any]) -> Trade:
        # Kraken v2 carries the symbol and timestamp on each trade.
        return Trade(
            exchange="kraken",
            trade_id=_trade_id(row["trade_id"]),
            product_id=symbol_map[row["symbol"]],
            price=row["price"],
            size=row["qty"],
            side=str(row["side"]).upper(),
            time=row["timestamp"],
        )

    trades = _keep_valid(payload["data"], "kraken", kraken_trade)
    if not trades:
        return None
    return MarketTradeMessage.from_trades(
        exchange="kraken",
        trades=trades,
        event_type=payload.get("type", "update"),
        timestamp=payload.get("timestamp"),
    )
