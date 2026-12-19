"""Bounded, JSON-ready replay history for portable offline reports."""

import math
from datetime import datetime
from functools import lru_cache
from typing import TextIO

from services.consumer.indicators import IndicatorSet
from services.market_data.csv_replay import ReplayEvent, replay_csv
from services.market_data.dedup import RecentTrades

MAX_EVENTS = 50_000


# Trades in the same minute reuse their candle timestamp.
@lru_cache(maxsize=128)
def _iso(value: datetime | None) -> str:
    if value is None:
        return ""
    precision = "microseconds" if value.microsecond % 1000 else "milliseconds"
    return value.isoformat(timespec=precision).removesuffix("+00:00") + "Z"


def _number(raw: str) -> float | None:
    try:
        value = float(raw)
    except ValueError:
        return None
    return value if math.isfinite(value) else None


def _event_data(event: ReplayEvent) -> dict:
    """Use the validated trade when available and salvage readable fields from invalid rows."""
    trade, raw = event.trade, event.raw
    candle = event.candle
    if candle is not None:
        candle = {**candle, "timestamp": _iso(candle["timestamp"])}
    return {
        "row": event.row,
        "id": trade.trade_id if trade else raw.get("trade_id", ""),
        "time": _iso(trade.time if trade else None),
        "arrival": _iso(event.arrival),
        "price": trade.price if trade else _number(raw.get("price", "")),
        "size": trade.size if trade else _number(raw.get("size", "")),
        "side": trade.side if trade else raw.get("side", ""),
        "status": event.status,
        "detail": event.detail,
        "candle": candle,
    }


def build_trace(source: TextIO, grace_seconds: int = 5, *, with_indicators: bool = False) -> list[dict]:
    """Group a single global-clock replay by market, in first appearance order."""
    markets: dict[tuple[str, str], dict] = {}
    recent = RecentTrades() if with_indicators else None
    engines: dict[tuple[str, str], IndicatorSet] = {}
    snapshots: dict[tuple[str, str], dict] = {}
    count = 0

    def record(event: ReplayEvent) -> None:
        nonlocal count
        count += 1
        if count > MAX_EVENTS:
            raise ValueError(f"trace supports at most {MAX_EVENTS:,} events")
        trade, raw = event.trade, event.raw
        exchange = trade.exchange if trade else raw.get("exchange") or "unknown"
        product = trade.product_id if trade else raw.get("product_id") or "unknown"
        key = (exchange, product)
        if key not in markets:
            markets[key] = {"exchange": exchange, "product": product, "events": []}
        data = _event_data(event)
        if recent is not None and trade is not None:
            # First arrivals count even after a candle closes. Repeats keep
            # the latest market snapshot, not the snapshot at first sight.
            data["projection"] = recent.observe(trade)
            if data["projection"] == "new":
                if key not in engines:
                    engines[key] = IndicatorSet()
                snapshots[key] = engines[key].add(trade.price)
            data["indicators"] = snapshots[key]
        markets[key]["events"].append(data)

    replay_csv(source, grace_seconds=grace_seconds, on_event=record)
    return list(markets.values())
