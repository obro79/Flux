from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from prometheus_client import Counter

from services.market_data.models import Event, MarketTradeMessage, Trade

rejected_trades = Counter("ingestion_rejected_trades_total", "Malformed or unmapped feed trades", ("exchange",))


def _trades(rows: object, *, exchange: str, symbol_map: Mapping[str, str] | None = None) -> list[Trade]:
    if not isinstance(rows, list):
        raise ValueError("Expected an array of trades")
    trades = []
    for row in rows:
        try:
            if not isinstance(row, Mapping):
                raise ValueError("Expected a trade object")
            trade_id = row["trade_id"]
            if type(trade_id) is int:
                trade_id = str(trade_id)
            if symbol_map is not None:
                # Kraken v2 carries the symbol and timestamp on each trade.
                product_id = symbol_map[row["symbol"]]
                size, time = row["qty"], row["timestamp"]
            else:
                product_id = row["product_id"]
                size, time = row["size"], row["time"]
            trades.append(
                Trade(
                    exchange=exchange,
                    trade_id=trade_id,
                    product_id=product_id,
                    price=row["price"],
                    size=size,
                    side=str(row["side"]).upper(),
                    time=time,
                )
            )
        except (KeyError, TypeError, ValueError):
            rejected_trades.labels(exchange).inc()
    return trades


def normalize_coinbase_message(payload: Mapping[str, Any]) -> MarketTradeMessage | None:
    if payload.get("channel") != "market_trades":
        return None
    events = []
    for event in payload["events"]:
        if not isinstance(event, Mapping):
            continue
        trades = _trades(event["trades"], exchange="coinbase")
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
    trades = _trades(payload["data"], exchange="kraken", symbol_map=symbol_map)
    if not trades:
        return None
    return MarketTradeMessage.from_trades(
        exchange="kraken",
        trades=trades,
        event_type=payload.get("type", "update"),
        timestamp=payload.get("timestamp"),
    )
