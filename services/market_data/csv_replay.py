"""Stream trades in arrival order into candles, with the arithmetic that the Kafka worker uses."""

import csv
import math
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import TextIO

from services.market_data.candles import CandleAggregator
from services.market_data.models import Trade

REQUIRED = ("exchange", "product_id", "trade_id", "time", "price", "size", "side")
CANDLE_COLUMNS = ("exchange", "product_id", "timestamp", "open", "high", "low", "close", "volume", "trades", "vwap")


def parse_timestamp(value: str, name: str) -> datetime:
    try:
        stamp = datetime.fromisoformat(value)
        if stamp.tzinfo is None:
            raise ValueError
        return stamp.astimezone(UTC)
    except (ValueError, OverflowError) as exc:
        raise ValueError(f"{name} must be an ISO 8601 timestamp with Z or a UTC offset") from exc


def parse_positive(value: str, name: str) -> float:
    try:
        number = float(value)
        if math.isfinite(number) and number > 0:
            return number
    except ValueError:
        pass
    raise ValueError(f"{name} must be a positive finite number")


def read_csv_header(reader: Iterator[list[str]], required: tuple[str, ...], *, prefix: str = "CSV ") -> list[str]:
    """Validate a trade or candle header while preserving its original column order."""
    header = [name.strip() for name in next(reader, [])]
    if header:
        header[0] = header[0].removeprefix("\ufeff")
    if "" in header or len(set(header)) != len(header):
        raise ValueError(f"{prefix}column names must be unique and nonempty")
    missing = [name for name in required if name not in header]
    if missing:
        raise ValueError(f"missing {prefix}columns: " + ", ".join(missing))
    return header


def csv_record(header: list[str], fields: list[str]) -> dict[str, str]:
    if len(fields) != len(header):
        raise ValueError(f"expected {len(header)} columns, got {len(fields)}")
    return dict(zip(header, map(str.strip, fields), strict=True))


def _rows(source: TextIO) -> Iterator[tuple[int, list[str], list[str]]]:
    """Validate the file once and retain physical line numbers for diagnostics."""
    reader = csv.reader(source, strict=True)
    try:
        header = read_csv_header(reader, REQUIRED)
        for fields in reader:
            yield reader.line_num, header, fields
    except csv.Error as exc:
        raise ValueError(f"CSV syntax error near line {reader.line_num}: {exc}") from exc


def _parse(header: list[str], fields: list[str]) -> tuple[Trade, datetime]:
    data = csv_record(header, fields)
    for name in REQUIRED:
        if not data[name]:
            raise ValueError(f"{name} is required")
    if data["side"] not in ("BUY", "SELL"):
        raise ValueError("side must be BUY or SELL")
    event = parse_timestamp(data["time"], "time")
    arrival = parse_timestamp(data["received_at"], "received_at") if data.get("received_at") else event
    if arrival < event:
        raise ValueError("received_at precedes time")
    price, size = parse_positive(data["price"], "price"), parse_positive(data["size"], "size")
    if not 0 < price * size < math.inf:
        raise ValueError("price times size is outside floating-point range")
    for name in ("exchange", "product_id", "trade_id"):
        value = data[name]
        if "\x00" in value or any(char.isspace() for char in value):
            raise ValueError(f"{name} must not contain whitespace or NUL")
        if name != "trade_id" and ":" in value:
            raise ValueError(f"{name} must not contain a colon")
    return Trade(
        exchange=data["exchange"],
        product_id=data["product_id"],
        trade_id=data["trade_id"],
        time=event,
        side=data["side"],
        price=price,
        size=size,
    ), arrival


def _detail(status: str, watermark: datetime) -> str:
    if status == "duplicate":
        return "trade_id already seen in this market minute"
    if status == "late":
        return f"minute closed at or before watermark {watermark.isoformat()}"
    return ""


@dataclass(slots=True)
class ReplayEvent:
    row: int
    status: str
    detail: str
    trade: Trade | None
    arrival: datetime | None
    raw: dict[str, str]
    candle: dict | None


def replay_csv(
    source: TextIO,
    *,
    on_candle: Callable[[dict], None] | None = None,
    on_reject: Callable[[dict], None] | None = None,
    grace_seconds: int = 5,
    on_event: Callable[[ReplayEvent], None] | None = None,
) -> dict[str, int]:
    """Deliver results incrementally. Discard partial results on fatal CSV errors."""
    if not 0 <= grace_seconds <= 86400:
        raise ValueError("grace_seconds must be between 0 and 86400")
    engine = CandleAggregator(grace_period=timedelta(seconds=grace_seconds))
    counts = dict.fromkeys(("rows", "accepted", "duplicate", "late", "invalid", "candles"), 0)

    def emit(candles: list[dict]) -> None:
        for candle in candles:
            if any(isinstance(x, float) and not math.isfinite(x) for x in candle.values()):
                raise ValueError(f"candle overflow at {candle['timestamp']}")
            if on_candle is not None:
                on_candle(candle)
            counts["candles"] += 1

    watermark = None
    for row, header, fields in _rows(source):
        counts["rows"] += 1
        try:
            trade, arrival = _parse(header, fields)
        except ValueError as exc:
            status, detail = "invalid", str(exc)
            if on_event is not None:
                raw = dict(zip(header, map(str.strip, fields), strict=False))
                on_event(ReplayEvent(row, status, detail, None, None, raw, None))
        else:
            # Seal before insertion so an arrival exactly at the deadline is late.
            if watermark is None or arrival > watermark:
                watermark = arrival
                emit(engine.flush_ready(watermark))
            status = engine.add_trade(trade)
            detail = _detail(status, watermark)
            if on_event is not None:
                snapshot = engine.snapshot(trade) if status == "accepted" else None
                on_event(ReplayEvent(row, status, detail, trade, arrival, {}, snapshot))

        counts[status] += 1
        if status != "accepted" and on_reject is not None:
            on_reject(dict(row=row, reason=status, detail=detail, fields=fields))

    emit(engine.flush_all())
    return counts
