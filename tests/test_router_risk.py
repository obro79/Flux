import json
import sys

import pytest
import test_router_study as fixtures

from scripts import router_risk as risk

sample = fixtures.sample


def test_reversals_and_interpolated_savings():
    pairs = [
        risk.Pair(1, 2, 3, -1, True),
        risk.Pair(2, 2, -2, 5, False),
        risk.Pair(3, 3, 0, -4, True),
        risk.Pair(4, 2, 1, 0, True),
    ]
    short = risk.describe(pairs, 250)
    long = risk.describe(pairs, 1000)
    for data in (short, long):
        assert data["n"] == 4
        assert data["meanQuote"] == 2.5
        assert data["allFeedsUpdated"] == 3
        assert data["gainToLoss"] == data["lossToGain"] == 1
        assert data["ties"] == 1
    assert short["p10Savings"] == pytest.approx(-1.4)
    assert short["p50Savings"] == 0.5
    assert short["p90Savings"] == pytest.approx(2.4)
    assert long["p50Savings"] == -0.5
    assert short["wins"] == long["losses"] == 2


def test_empty_sample():
    data = risk.describe([], 250)
    for key in ("meanQuote", "meanSavings", "p10Savings", "p50Savings", "p90Savings"):
        assert data[key] is None
    assert data["n"] == data["wins"] == data["gainToLoss"] == data["allFeedsUpdated"] == 0


def test_cli_conditions_on_quote_not_outcome(tmp_path, sample, monkeypatch):
    rows, summary = sample
    for row in rows:
        # Pair 3 splits despite a zero quote. Pair 4 completes only at 250 ms.
        row["legs"] = 2
        if row["pair"] == 1 or row["delay_ms"] == 250:
            row["updated_feeds"] = 4
    for item in summary["scenarios"]:
        item["split"] = 6
    fixtures.write(tmp_path, reversed(rows), summary)
    output = tmp_path / "risk.json"
    monkeypatch.setattr(sys, "argv", ["risk", str(tmp_path), "--output", str(output)])
    risk.main()
    report = json.loads(output.read_text())
    assert len(report["scenarios"]) == 30
    assert "origin" not in report and report["final"] is False
    for item in report["scenarios"]:
        positive, split = item["positiveQuote"], item["split"]
        assert positive["n"] == 2 and positive["meanQuote"] == 3
        assert split["n"] == 3 and split["meanQuote"] == 2
        assert positive["allFeedsUpdated"] == split["allFeedsUpdated"] == 1
        assert positive["lossToGain"] == split["lossToGain"] == 1
        assert split["meanSavings"] == 1
        assert split["ties"] == 1
        assert positive["losses"] == int(item["delay"] == 250)


def test_reuses_study_validation(tmp_path, sample):
    rows, summary = sample
    rows[0]["change_usd"] = 999
    fixtures.write(tmp_path, rows, summary)
    with pytest.raises(ValueError, match="arrival change"):
        risk.analyze_risk(tmp_path)
