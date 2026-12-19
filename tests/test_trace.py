import io
import json
from pathlib import Path

import pytest

from services.market_data.trace import build_trace

HEADER = "exchange,product_id,trade_id,time,price,size,side\n"


def test_trace_snapshots_follow_arrival_order():
    with (Path(__file__).parents[1] / "examples/trades.csv").open() as source:
        (market,) = build_trace(source)
    assert market["exchange"] == "coinbase" and market["product"] == "BTC-USD"
    events = market["events"]
    assert [e["status"] for e in events] == ["accepted", "duplicate", "accepted", "accepted", "late", "invalid"]
    assert events[0]["candle"]["open"] == 102
    assert events[0]["candle"]["trades"] == 1
    assert events[3]["candle"] == dict(
        timestamp="2026-01-01T12:00:00.000Z", open=99, high=102, low=99, close=102, volume=3, trades=2, vwap=101
    )
    assert events[3]["arrival"] == "2026-01-01T12:01:04.000Z"
    assert events[3]["time"] == "2026-01-01T12:00:15.000Z"
    for i in (1, 4, 5):
        assert events[i]["candle"] is None and events[i]["detail"]
    assert events[5]["price"] == 0
    assert events[5]["time"] == events[5]["arrival"] == ""


def test_trace_groups_after_global_watermark_and_handles_bad_rows():
    markets = build_trace(
        io.StringIO(
            HEADER + "x,B,01,2026-01-01T01:01:00.123456+01:00,10,2,BUY\n"
            "x,A,02,2026-01-01T00:00:10Z,11,1,SELL\n"
            "x,B,03,2026-01-01T00:00:10Z,nan,inf,SELL\n"
            "x,A\n\n"
        ),
        grace_seconds=0,
    )
    json.dumps(markets, allow_nan=False)
    assert [m["product"] for m in markets] == ["B", "A", "unknown"]
    first, bad = markets[0]["events"]
    assert first["arrival"] == first["time"] == "2026-01-01T00:01:00.123456Z"
    assert first["id"] == "01"
    assert bad["price"] is bad["size"] is None
    assert [e["status"] for e in markets[1]["events"]] == ["late", "invalid"]
    assert markets[2]["events"][0]["row"] == 6


def test_trace_event_limit_includes_rejections():
    assert len(build_trace(io.StringIO(HEADER + "\n" * 50000))[0]["events"]) == 50000
    with pytest.raises(ValueError, match="50,000"):
        build_trace(io.StringIO(HEADER + "\n" * 50001))


def test_trace_rejects_overflow():
    with pytest.raises(ValueError, match="overflow"):
        build_trace(
            io.StringIO(HEADER + "x,B,1,2026-01-01T00:00:10Z,1e308,1,BUY\nx,B,2,2026-01-01T00:00:11Z,1e308,1,BUY\n")
        )


def test_indicator_projection_is_independent_of_candle_acceptance():
    source = HEADER + (
        "x,A,1,2026-01-01T00:00:10Z,10,1,BUY\n"
        "x,A,2,2026-01-01T00:00:11Z,20,1,BUY\n"
        "x,A,1,2026-01-01T00:00:10Z,10,1,BUY\n"
        "x,A,1,2026-01-01T00:00:10Z,90,1,BUY\n"
        "x,A,1,2026-01-01T00:01:10Z,30,1,BUY\n"
        "x,A,3,2026-01-01T00:00:10Z,40,1,SELL\n"
        "x,A,1,2026-01-01T00:00:10Z,10,1,BUY\n"
        "x,A,4,2026-01-01T00:01:10Z,0,1,BUY\n"
    )
    (plain,) = build_trace(io.StringIO(source))
    (enriched,) = build_trace(io.StringIO(source), with_indicators=True)
    *valid, invalid = enriched["events"]
    assert invalid == plain["events"][-1]
    assert [e["projection"] for e in valid] == ["new", "new", "duplicate", "conflict", "new", "new", "duplicate"]
    assert [e["indicators"]["sma_5"] for e in valid] == [10, 15, 15, 15, 20, 25, 25]
    assert valid[-2]["status"] == valid[-1]["status"] == "late"
    for event in valid:
        del event["projection"], event["indicators"]
    assert enriched == plain
