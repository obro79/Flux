"""Compare a trade replay with an independent export of minute candles."""

import csv
import math
import re
from datetime import datetime
from typing import TextIO

from services.market_data.csv_replay import (
    CANDLE_COLUMNS,
    csv_record,
    parse_positive,
    parse_timestamp,
    read_csv_header,
    replay_csv,
)

REQUIRED = CANDLE_COLUMNS[:8]
MEASURES = CANDLE_COLUMNS[3:]
# Match the browser importer. Python's numeric and datetime parsers also
# accept extensions such as underscores and out-of-range offset minutes.
ISO = re.compile(r"\d{4}-\d\d-\d\d[T ]\d\d:\d\d:\d\d(?:\.\d+)?(?:Z|[+-](?:[01]\d|2[0-3]):?[0-5]\d)", re.ASCII)
NUMBER = re.compile(r"\+?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?", re.ASCII)
type Key = tuple[str, str, str]


def _key(candle: dict) -> Key:
    return candle["timestamp"], candle["exchange"], candle["product_id"]


def _utc(stamp: datetime) -> str:
    return stamp.isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _reference_row(row: dict[str, str]) -> dict:
    candle = {}
    for name in ("exchange", "product_id"):
        if not row[name] or re.search(r"[:\s\x00]", row[name]):
            raise ValueError(f"invalid {name}")
        candle[name] = row[name]

    if not ISO.fullmatch(row["timestamp"]):
        raise ValueError("expected ISO timestamp with seconds and UTC offset")
    stamp = parse_timestamp(row["timestamp"], "timestamp")
    # fromisoformat truncates fractions beyond microseconds.
    if stamp.second or stamp.microsecond or re.search(r"[.,]\d*[1-9]", row["timestamp"]):
        raise ValueError("timestamp must start a UTC minute")
    candle["timestamp"] = _utc(stamp)

    for field in MEASURES:
        if field not in REQUIRED and not row.get(field):
            continue
        if field == "trades":
            if not re.fullmatch(r"[0-9]+", row[field]) or not 0 < int(row[field]) < 2**53:
                raise ValueError("trades must be a positive safe integer")
            candle[field] = int(row[field])
        else:
            if not NUMBER.fullmatch(row[field]):
                raise ValueError(f"{field} must be numeric")
            candle[field] = parse_positive(row[field], field)
    return candle


def _read_reference(source: TextIO) -> dict[Key, dict]:
    reader = csv.reader(source, strict=True)
    candles = {}
    try:
        header = read_csv_header(reader, REQUIRED, prefix="")
        for fields in reader:
            candle = _reference_row(csv_record(header, fields))
            key = _key(candle)
            if key in candles:
                raise ValueError(f"duplicate candle {key}")
            candles[key] = candle
        if not candles:
            raise ValueError("no reference candles")
    except (ValueError, csv.Error) as exc:
        raise ValueError(f"reference line {reader.line_num}: {exc}") from exc
    return candles


def _matches(field: str, actual: float, reference: float, tolerance_bps: float, exact: bool) -> bool:
    if exact or field == "trades":
        return actual == reference
    tolerance = abs(reference) * (tolerance_bps / 10000)
    # Include decimal boundaries such as 100.01 vs 100 at one basis point.
    return (
        math.isclose(actual, reference, rel_tol=1e-10, abs_tol=max(1e-12, tolerance))
        or reference - tolerance <= actual <= reference + tolerance
    )


def reconcile(
    trades: TextIO, reference: TextIO, *, grace_seconds: int = 5, tolerance_bps: float = 0, exact: bool = False
) -> dict:
    """Use exact equality of parsed numeric values when requested, including computed VWAP."""
    if exact and tolerance_bps != 0:
        raise ValueError("exact cannot be combined with nonzero tolerance_bps")
    if not math.isfinite(tolerance_bps) or tolerance_bps < 0:
        raise ValueError("tolerance_bps must be finite and nonnegative")
    expected = _read_reference(reference)
    actual = {}

    def collect(candle: dict) -> None:
        row = {**candle, "timestamp": _utc(candle["timestamp"])}
        actual[_key(row)] = row

    def check_trade(rejection: dict) -> None:
        if rejection["reason"] == "invalid":
            raise ValueError(f"trade line {rejection['row']}: {rejection['detail']}")

    quality = replay_csv(trades, on_candle=collect, on_reject=check_trade, grace_seconds=grace_seconds)
    if not actual:
        raise ValueError("no accepted trades")

    counts = dict.fromkeys(("match", "changed", "missing", "extra"), 0)
    differences = []
    for key in sorted(expected.keys() | actual.keys()):
        observed, target = actual.get(key), expected.get(key)
        fields = []
        if observed is None:
            status = "missing"
        elif target is None:
            status = "extra"
        else:
            fields = [
                f for f in MEASURES if f in target and not _matches(f, observed[f], target[f], tolerance_bps, exact)
            ]
            status = "changed" if fields else "match"
        counts[status] += 1
        if status != "match":
            timestamp, exchange, product = key
            differences.append(
                {
                    "exchange": exchange,
                    "product_id": product,
                    "timestamp": timestamp,
                    "status": status,
                    "actual": observed,
                    "reference": target,
                    "fields": fields,
                }
            )
    return {
        "grace_seconds": grace_seconds,
        "tolerance_bps": tolerance_bps,
        "exact": exact,
        "quality": quality,
        "counts": counts,
        "differences": differences,
    }
