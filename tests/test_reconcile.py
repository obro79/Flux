import json
from io import StringIO

import pytest

from scripts.reconcile import main
from services.market_data.reconcile import reconcile

TRADES = "exchange,product_id,trade_id,time,price,size,side\n"
TRADE = "ex,B,1,2026-01-01T00:00:10Z,100,2,BUY\n"
HEADER = "exchange,product_id,timestamp,open,high,low,close,volume"
ROW = "ex,B,2026-01-01T01:00:00+01:00,100,100,100,100,2"


def compare(reference, *, trades=TRADE, **options):
    return reconcile(StringIO(TRADES + trades), StringIO(reference), **options)


def test_optional_fields_offsets_and_quality():
    duplicate = TRADE
    late = "ex,B,2,2025-12-31T23:59:00Z,200,2,SELL\n"
    report = compare(f"{HEADER},vwap,trades\n{ROW},100.000000001,", trades=TRADE + duplicate + late)
    assert report["exact"] is False
    assert report["quality"] == dict(rows=3, accepted=1, duplicate=1, late=1, invalid=0, candles=1)
    assert report["counts"] == dict(match=1, changed=0, missing=0, extra=0)
    assert report["differences"] == []


def test_differences_are_sorted_by_utc_then_market():
    reference = f"{HEADER},trades,vwap\n{ROW},2,101\n" + ROW.replace("ex,B", "ex,A") + ",1,100"
    earlier = "ex,Z,1,2025-12-31T23:59:59Z,10,2,BUY\n"
    report = compare(reference, trades=earlier + TRADE)
    assert report["counts"] == dict(match=0, changed=1, missing=1, extra=1)
    extra, missing, changed = report["differences"]
    assert extra["reference"] is None and extra["product_id"] == "Z"
    assert missing["actual"] is None and missing["product_id"] == "A"
    assert extra["fields"] == missing["fields"] == []
    assert changed["fields"] == ["trades", "vwap"]
    assert changed["timestamp"] == changed["reference"]["timestamp"] == "2026-01-01T00:00:00.000Z"
    assert changed["actual"]["trades"] == 1


def test_tolerance_is_reference_based_and_never_applies_to_trade_count():
    reference = f"{HEADER},trades,vwap\n{ROW},2,80"
    for bps, fields in [(2499, ["trades", "vwap"]), (2500, ["trades"])]:
        assert compare(reference, tolerance_bps=bps)["differences"][0]["fields"] == fields


@pytest.mark.parametrize(
    "bad",
    [
        "",
        HEADER,
        HEADER + ",volume",
        f"{HEADER}\n{ROW},",
        f"{HEADER}\n{ROW}\n" + ROW.replace("01:00:00+01:00", "00:00:00Z"),
        f"{HEADER},trades\n{ROW},1.5",
        f"{HEADER},vwap\n{ROW},NaN",
        f"{HEADER}\n" + ROW.replace("01:00:00", "01:00:00.0000001"),
        f"{HEADER}\n" + ROW.replace("+01:00", "+00:60"),
        f"{HEADER}\n" + ROW.replace("100", "1_00"),
        f"{HEADER}\n" + ROW.replace("100", "0"),
        f'{HEADER}\n"broken',
    ],
)
def test_rejects_bad_reference(bad):
    with pytest.raises(ValueError, match="reference line"):
        compare(bad)


@pytest.mark.parametrize(
    "options",
    [
        {"trades": ""},
        {"trades": TRADE + "bad\n"},
        {"grace_seconds": -1},
        {"tolerance_bps": -1},
        {"tolerance_bps": float("nan")},
        {"tolerance_bps": float("inf")},
    ],
)
def test_invalid_inputs_never_pass(options):
    with pytest.raises(ValueError):
        compare(f"{HEADER}\n{ROW}", **options)


def test_cli_status_output_and_no_overwrite(tmp_path, capsys):
    trades, reference, target = (tmp_path / name for name in ("trades.csv", "reference.csv", "out.json"))
    args = [str(trades), str(reference)]
    trades.write_text(TRADES + TRADE)
    reference.write_text(f"{HEADER}\n{ROW}")
    assert main(args) == 0
    assert json.loads(capsys.readouterr().out)["counts"]["match"] == 1
    args.extend(["--output", str(target)])
    trades.write_text(TRADES + TRADE + "broken\n")
    assert main(args) == 2
    assert "trade line 3" in capsys.readouterr().err
    assert not target.exists()
    trades.write_text(TRADES + TRADE.replace("100", "101"))
    assert main(args) == 1
    assert not capsys.readouterr().out
    assert main(args) == 2
    assert "overwrite" in capsys.readouterr().err
    assert json.loads(target.read_text())["counts"]["changed"] == 1


def test_one_basis_point_includes_decimal_boundary():
    reference = f"{HEADER}\n{ROW}"
    report = compare(reference, trades=TRADE.replace("100", "100.01"), tolerance_bps=1)
    assert report["counts"]["match"] == 1


def test_exact_reports_tiny_volume_and_vwap_differences_hidden_by_default_floors():
    trades = TRADE.replace(",2,BUY", ",1e-12,BUY")
    reference = f"{HEADER},vwap,trades\n{ROW[:-1]}1e-13,100.000000001,"
    assert compare(reference, trades=trades)["differences"] == []
    report = compare(reference, trades=trades, exact=True)
    assert report["exact"] is True
    assert report["differences"][0]["fields"] == ["volume", "vwap"]


def test_exact_compares_parsed_values_and_rejects_nonzero_tolerance():
    reference = f"{HEADER}\n{ROW.replace('100', '1e2')}"
    assert compare(reference, exact=True)["counts"]["match"] == 1
    adjacent = TRADE.replace("100", "100.00000000000001")
    assert compare(reference, trades=adjacent)["counts"]["match"] == 1
    assert compare(reference, trades=adjacent, exact=True)["differences"][0]["fields"] == [
        "open",
        "high",
        "low",
        "close",
    ]
    with pytest.raises(ValueError, match="exact"):
        compare(reference, exact=True, tolerance_bps=1)


def test_cli_exact_policy_is_exclusive_and_recorded(tmp_path, capsys):
    trades, reference = tmp_path / "trades.csv", tmp_path / "reference.csv"
    trades.write_text(TRADES + TRADE)
    reference.write_text(f"{HEADER},vwap\n{ROW},100.000000001")
    args = [str(trades), str(reference)]
    assert main(args) == 0
    assert json.loads(capsys.readouterr().out)["exact"] is False
    assert main([*args, "--exact"]) == 1
    result = json.loads(capsys.readouterr().out)
    assert result["exact"] is True
    assert result["differences"][0]["fields"] == ["vwap"]
    with pytest.raises(SystemExit) as error:
        main([*args, "--exact", "--tolerance-bps", "0"])
    assert error.value.code == 2
    assert "--tolerance-bps" in capsys.readouterr().err
