import csv
import io
import json
import sys
from pathlib import Path

import pytest

from scripts.replay_csv import main
from services.market_data.csv_replay import replay_csv

EXAMPLE = Path(__file__).parents[1] / "examples/trades.csv"
HEADER = "exchange,product_id,trade_id,time,price,size,side\n"


def test_sample(tmp_path, capsys):
    candles, rejects = tmp_path / "out.csv", tmp_path / "rejects.csv"
    assert main([str(EXAMPLE), "--output", str(candles), "--rejects", str(rejects)]) == 0
    assert capsys.readouterr().err.strip() == "rows=6 accepted=3 duplicate=1 late=1 invalid=1 candles=2"
    with candles.open() as stream:
        first, second = csv.DictReader(stream)
    assert [float(first[k]) for k in ("open", "high", "low", "close", "volume", "trades", "vwap")] == [
        99,
        102,
        99,
        102,
        3,
        2,
        101,
    ]
    assert second["timestamp"] == "2026-01-01 12:01:00+00:00"
    with rejects.open() as stream:
        errors = list(csv.DictReader(stream))
    assert [(e["row"], e["reason"]) for e in errors] == [("3", "duplicate"), ("6", "late"), ("7", "invalid")]
    assert json.loads(errors[-1]["fields"])[4] == "0"


def test_event_watermark_and_stdin(monkeypatch, capsys):
    source = io.StringIO(HEADER + "ex,X,1,2026-01-01T01:01:00+01:00,2,3,BUY\nex,Y,2,2026-01-01T00:00:59Z,3,4,SELL\n")
    monkeypatch.setattr(sys, "stdin", source)
    assert main(["-", "--grace-seconds", "0"]) == 0
    result = capsys.readouterr()
    assert "line 3: late" in result.err
    assert "ex,X,2026-01-01 00:01:00+00:00" in result.out
    assert "ex,Y," not in result.out


@pytest.mark.parametrize(
    "bad",
    [
        "ex,X,1,2026-01-01T00:00:00,1,1,BUY",
        "ex,X,1,2026-01-01T00:00:00Z,nan,1,SELL",
        "ex,X,1,2026-01-01T00:00:00Z,1,-1,SELL",
        "ex,X,1,2026-01-01T00:00:00Z,1,1,bid",
        "ex,X,,2026-01-01T00:00:00Z,1,1,BUY",
        "ex,X,1",
        "ex:X,X,1,2026-01-01T00:00:00Z,2,3,BUY",
        "ex,X Y,1,2026-01-01T00:00:00Z,2,3,BUY",
        "ex,X,a\x00b,2026-01-01T00:00:00Z,2,3,BUY",
        "",
    ],
)
def test_invalid_row_does_not_advance_clock(bad):
    source = io.StringIO(HEADER + bad + "\nex,X,1,2025-01-01T00:00:00Z,2,3,BUY\n")
    errors, candles = [], []
    counts = replay_csv(source, on_candle=candles.append, on_reject=errors.append)
    assert counts["invalid"] == counts["accepted"] == len(candles) == len(errors) == 1
    assert errors[0]["row"] == 2 and errors[0]["detail"]


@pytest.mark.parametrize("data", ["", HEADER + '"broken', HEADER.strip() + ",time\n"])
def test_bad_csv_is_fatal(data, tmp_path, monkeypatch, capsys):
    target = tmp_path / "output.csv"
    monkeypatch.setattr(sys, "stdin", io.StringIO(data))
    assert main(["-", "--output", str(target)]) == 2
    assert "replay failed" in capsys.readouterr().err
    assert not target.exists()


def test_no_clobber(tmp_path):
    target = tmp_path / "existing.csv"
    target.write_text("keep")
    output = tmp_path / "candles.csv"
    assert main([str(EXAMPLE), "--output", str(output), "--rejects", str(target)]) == 2
    assert target.read_text() == "keep"
    assert not output.exists()
    assert main([str(EXAMPLE), "--output", str(output), "--rejects", str(output)]) == 2
    assert not output.exists()
