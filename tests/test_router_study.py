import csv
import json
import sys
from itertools import product

import pytest

from scripts import analyze_router_study as study


@pytest.fixture
def sample():
    # Pair 4 fills only at 250 ms. Its gain belongs in the collector's
    # summary but must not inflate the paired comparison.
    rows, scenarios = [], []
    for (side, size), profile, delay in product(study.ORDERS, study.PROFILES, study.DELAYS):
        short = delay == 250
        scenarios.append(
            dict(
                side=side,
                quantity=size,
                profile=profile,
                delay=delay,
                total=6,
                complete=4 if short else 3,
                partial=0 if short else 1,
                unavailable=1,
                noBaseline=1,
                split=5,
                wins=2,
                losses=int(short),
                ties=1,
                meanQuotedSavings=2,
                meanSavings=1.25 if short else 1,
                medianSavings=1,
                p10Savings=-0.7 if short else 0.2,
                p90Savings=3.4 if short else 1.8,
                medianChange=0 if short else -1,
                medianRetainedPct=100 if short else 50,
            )
        )
        for pair, quote in enumerate([2, 4, 0, 2, 1, None], 1):
            saved = ([-1, 4, 0, 2, None, None] if short else [1, 2, 0, None, None, None])[pair - 1]
            status = "complete" if saved is not None else {4: "partial", 5: "unavailable", 6: "no-baseline"}[pair]
            change = saved - quote if saved is not None else None
            rows.append(
                dict(
                    pair=pair,
                    decision_at_utc=f"2026-12-18T01:00:0{pair}.000Z",
                    side=side,
                    requested_base=size,
                    profile=profile,
                    delay_ms=delay,
                    elapsed_ms=delay,
                    status=status,
                    baseline_exchange="kraken" if pair != 6 else "",
                    legs=1 if pair == 3 else 2,
                    gross_savings_usd=quote,
                    quoted_savings_usd=quote,
                    savings_usd=saved,
                    change_usd=change,
                    retained_pct=100 * saved / quote if quote and saved is not None else None,
                    updated_feeds=3,
                    route_slip_usd=0 if pair == 6 else change,
                    single_slip_usd=2 * change if change is not None else None,
                )
            )
    return rows, dict(
        startedAt="2026-12-18T01:00:00.000Z",
        recordedAt="2026-12-18T01:00:07.000Z",
        pairs=6,
        final=False,
        profiles=study.PROFILES,
        scenarios=scenarios,
        origin="private",
    )


def write(directory, rows, summary):
    with (directory / "observations.csv").open("w", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=study.HEADER)
        writer.writeheader()
        writer.writerows(rows)
    (directory / "summary.json").write_text(json.dumps(summary))


def test_paired_cli(tmp_path, sample, monkeypatch):
    write(tmp_path, *sample)
    output = tmp_path / "report.json"
    monkeypatch.setattr(sys, "argv", ["study", str(tmp_path), "--output", str(output)])
    study.main()
    report = json.loads(output.read_text())
    assert "origin" not in report
    assert report["final"] is False
    assert len(report["scenarios"]) == 30
    short, long = report["scenarios"][:2]
    assert short["complete"] == 4 and long["complete"] == 3
    assert long["partial"] == long["missing"] == long["noBaseline"] == 1
    assert short["splitWins"] == 2 and short["splitTies"] == 0
    assert short["paired"] == dict(
        n=3,
        meanQuote=2,
        medianQuote=2,
        meanSavings=1,
        medianSavings=0,
        positivePct=100 / 3,
        positiveQuotes=2,
        aggregateRetainedPct=50,
        wins=1,
        losses=1,
        ties=1,
        splitWins=1,
        splitLosses=1,
        splitTies=0,
    )
    assert long["paired"]["positivePct"] == 200 / 3
    assert long["paired"]["aggregateRetainedPct"] == 50


def test_no_positive_quotes():
    assert study.paired([])["meanSavings"] is None
    row = study.Observation("complete", 1, 0, 0, 0, None)
    assert study.paired([row])["aggregateRetainedPct"] is None


@pytest.mark.parametrize(
    "index,field,value",
    [
        (0, "status", "partial"),
        (0, "change_usd", 3),
        (0, "route_slip_usd", 3),
        (0, "retained_pct", 50),
        (0, "savings_usd", "NaN"),
        (0, "baseline_exchange", "other"),
        (0, "legs", 1),
        (0, "decision_at_utc", "2026-12-18T01:00:03.000Z"),
        (0, "elapsed_ms", 249),
        (6, "elapsed_ms", 1101),
        (6, "baseline_exchange", "coinbase"),
        (2, "retained_pct", 0),
        (4, "savings_usd", 0),
        (5, "single_slip_usd", 1),
        (0, "gross_savings_usd", -1),
        (0, "updated_feeds", 5),
        (0, "pair", 2),
        (0, "profile", "tier"),
    ],
)
def test_reject_corrupt_observation(tmp_path, sample, index, field, value):
    rows, summary = sample
    rows[index][field] = value
    write(tmp_path, rows, summary)
    with pytest.raises(ValueError):
        study.analyze(tmp_path)


@pytest.mark.parametrize("field", ["partial", "wins", "losses", "meanSavings", "medianRetainedPct", "split"])
def test_reject_summary_disagreement(tmp_path, sample, field):
    rows, summary = sample
    summary["scenarios"][0][field] += 1
    write(tmp_path, rows, summary)
    with pytest.raises(ValueError):
        study.analyze(tmp_path)


def test_require_all_profiles_and_pairs(tmp_path, sample):
    rows, summary = sample
    write(tmp_path, rows[:-1], summary)
    with pytest.raises(ValueError, match="missing observation"):
        study.analyze(tmp_path)
    write(tmp_path, rows, {**summary, "profiles": {**study.PROFILES, "active": study.PROFILES["zero"]}})
    with pytest.raises(ValueError, match="fee profiles"):
        study.analyze(tmp_path)


def test_cli_preserves_input(tmp_path, sample, monkeypatch):
    write(tmp_path, *sample)
    source = tmp_path / "summary.json"
    original = source.read_bytes()
    monkeypatch.setattr(sys, "argv", ["study", str(tmp_path), "--output", str(source)])
    with pytest.raises(SystemExit):
        study.main()
    assert source.read_bytes() == original
