import csv
import gzip
import hashlib
import io
import json
import sys
from collections import Counter
from decimal import Decimal
from pathlib import Path

import pytest

from scripts import verify_policy_study as audit


@pytest.fixture
def bundle(tmp_path):
    return make_bundle(tmp_path)


@pytest.fixture
def repeat(tmp_path):
    return make_bundle(tmp_path, later=True)


def make_bundle(tmp_path, *, later=False):
    # Collect the later switch first. The public history must still be chronological.
    start = 1_800_000_000_000 + (4001 if later else 0)
    window = {
        "startedAt": audit.utc(start).replace("+00:00", "Z"),
        "recordedAt": audit.utc(start + 4000).replace("+00:00", "Z"),
    }
    report = dict(
        **window,
        decisions=36,
        csvRows=576,
        assets=[dict(asset=asset, decisions=3, **window) for asset in audit.ASSETS],
        scenarios=[],
        commonDelays=[],
        tails=[dict(delay=delay, n=n, current=-0.75, aware=0) for delay, n in [(250, 10), (1000, 10), (None, 20)]],
    )
    buffer = io.StringIO()
    writer = csv.writer(buffer)
    writer.writerow(audit.HEADER)
    for asset in audit.ASSETS:
        for delay, side, usd, profile in sorted(audit.GRID):
            if delay == 250:
                report["commonDelays"].append(
                    dict(
                        asset=asset,
                        side=side,
                        usd=usd,
                        profile=profile,
                        matched=2,
                        delays=[
                            dict(delay=d, currentTotal=0.25, awareTotal=1, currentLosses=1, awareLosses=0, overrides=1)
                            for d in (250, 1000)
                        ],
                    )
                )
            quantity = usd // 10000
            base = [side, usd, quantity, delay, profile, "kraken", 2, 1]
            partial = ["partial", "false", "true", "true", "", ""]
            full = ["complete", "true", "true", "true"]
            writer.writerow([asset, start + 2000, *base, 2, 18, 20, "single", "risk", *partial])
            writer.writerow([asset, start, *base, 1, 16, 20, "single", "risk", *full, -0.75, 0])
            writer.writerow([asset, start + 1000, *base, 0, 20, 20, "keep", "edge", *full, 1, 1])
            report["scenarios"].append(
                dict(
                    asset=asset,
                    delay=delay,
                    side=side,
                    usd=usd,
                    profile=profile,
                    n=3,
                    matched=2,
                    overrides=2,
                    matchedOverrides=1,
                    cold=0,
                    currentFull=2,
                    awareFull=3,
                    currentTotal=0.25,
                    awareTotal=1,
                    currentLosses=1,
                    awareLosses=0,
                    avoided=1,
                    missed=0,
                    switches=[
                        [start, 1, 1, "kraken", -0.75, quantity, 16, 20, "complete"],
                        [start + 2000, 1, 2, "kraken", None, quantity, 18, 20, "partial"],
                    ],
                )
            )
    raw = buffer.getvalue().encode()
    report["csvSha256"] = hashlib.sha256(raw).hexdigest()

    def save():
        archive = "policy-repeat.csv.gz" if later else "policy-study.csv.gz"
        module = "policy-repeat.mjs" if later else "policy-data.mjs"
        (tmp_path / archive).write_bytes(gzip.compress(raw))
        (tmp_path / module).write_text("export default " + json.dumps(report) + ";\n")

    save()
    return report, save


def test_cli_reports_paired_totals_and_raw_digest(tmp_path, bundle, monkeypatch, capsys):
    report, _ = bundle
    monkeypatch.setattr(sys, "argv", ["verify_policy_study.py", str(tmp_path)])
    audit.main()
    output = capsys.readouterr().out
    assert report["csvSha256"] in output
    assert "576 rows, 36 decisions, 192 cells" in output
    assert "96 delay cohorts, 192 orders complete at both delays" in output
    assert "delta USD=144.00000000 mean_per_matched=0.3750000000" in output
    assert "delta USD=9.00000000 mean_per_matched=0.3750000000" in output


def test_repeat_cli_checks_both_recordings_one_millisecond_apart(tmp_path, bundle, repeat, monkeypatch, capsys):
    monkeypatch.setattr(sys, "argv", ["verify_policy_study.py", str(tmp_path), "--repeat"])
    audit.main()
    output = capsys.readouterr().out
    assert output.count("576 rows, 36 decisions, 192 cells") == 2
    assert output.count("384 complete pairs, 192 excluded from savings") == 2
    assert output.count("192 orders (quote only) and 0 (latency aware)") == 2
    assert output.count("192 losses avoided, 0 gains missed") == 2
    assert output.count("+37.500 US cents") == 2
    for report, _ in (bundle, repeat):
        assert report["csvSha256"] in output
        assert report["startedAt"] in output


def test_no_complete_pairs_do_not_report_savings(capsys):
    cells = {(asset, key): Counter(n=1) for asset in audit.ASSETS for key in audit.GRID}
    audit.print_comparison(cells)
    assert capsys.readouterr().out.strip() == "0 complete pairs, 192 excluded from savings"


def test_repeat_aggregate_preserves_negative_dollar_totals(capsys):
    cells = {
        (asset, key): Counter(n=2, matched=2, currentTotal=Decimal("-2.50"), awareTotal=Decimal("-2.75"))
        for asset in audit.ASSETS
        for key in audit.GRID
    }
    audit.print_comparison(cells)
    assert "-12.500 US cents" in capsys.readouterr().out


@pytest.mark.parametrize("start", ["2027-01-15T08:00:04.000Z", "2027-01-15T08:00:03.999Z"])
def test_repeat_rejects_touching_or_overlapping_windows_even_with_later_orders(tmp_path, bundle, repeat, start):
    report, save = repeat
    report["startedAt"] = report["assets"][-1]["startedAt"] = start
    save()
    with pytest.raises(ValueError, match="strictly after"):
        audit.verify_repeat(tmp_path)


@pytest.mark.parametrize(
    "mutate,problem",
    [
        (lambda r: r.update(startedAt="invalid"), "UTC timestamp"),
        (lambda r: r.update(recordedAt="2027-01-15T08:00:09Z"), "wrong global recordedAt"),
        (lambda r: r.update(csvSha256="0" * 64), "SHA-256"),
        (lambda r: r["assets"].pop(), "asset list mismatch"),
        (lambda r: r["scenarios"].pop(), "missing cells"),
        (lambda r: r["scenarios"][0].update(awareTotal=0), "awareTotal"),
    ],
)
def test_repeat_rechecks_csv_and_report(tmp_path, bundle, repeat, mutate, problem):
    report, save = repeat
    mutate(report)
    save()
    with pytest.raises(ValueError, match=problem):
        audit.verify_repeat(tmp_path)


def test_repeat_requires_observations_even_if_all_cells_are_listed(tmp_path, bundle, repeat):
    report, save = repeat
    header = (",".join(audit.HEADER) + "\r\n").encode()
    report.update(decisions=0, csvRows=0, csvSha256=hashlib.sha256(header).hexdigest())
    for asset in report["assets"]:
        asset["decisions"] = 0
    for cell in report["scenarios"]:
        cell.update(dict.fromkeys(audit.COUNTS + audit.TOTALS, 0), switches=[])
    for cohort in report["commonDelays"]:
        cohort["matched"] = 0
        for values in cohort["delays"]:
            values.update(currentTotal=0, awareTotal=0, currentLosses=0, awareLosses=0, overrides=0)
    for tail in report["tails"]:
        tail.update(n=0, current=None, aware=None)
    save()
    (tmp_path / "policy-repeat.csv.gz").write_bytes(gzip.compress(header))
    with pytest.raises(ValueError, match="repeat: missing scenario observations"):
        audit.verify_repeat(tmp_path)


def test_repeat_cli_rejects_bad_original_before_printing_success(tmp_path, bundle, repeat, monkeypatch, capsys):
    report, save = bundle
    report["csvSha256"] = repeat[0]["csvSha256"]
    save()
    monkeypatch.setattr(sys, "argv", ["verify_policy_study.py", "--repeat", str(tmp_path)])
    with pytest.raises(SystemExit) as error:
        audit.main()
    assert error.value.code == 2
    output = capsys.readouterr()
    assert not output.out
    assert "SHA-256" in output.err


@pytest.mark.parametrize(
    "mutate,problem",
    [
        (lambda r: r.update(csvSha256="0" * 64), "SHA-256"),
        (lambda r: r["scenarios"][0]["switches"].reverse(), "switch history"),
        (lambda r: r["scenarios"][0]["switches"][0].__setitem__(1, True), "switch history"),
        (lambda r: r["scenarios"][0].update(delay=250.5), "scenario identifiers"),
        (lambda r: r["scenarios"][0]["switches"][1].__setitem__(4, 0), "switch history"),
        (lambda r: r["scenarios"][0].update(matchedOverrides=2), "matchedOverrides"),
        (lambda r: r["scenarios"][0].update(awareTotal=0.99), "awareTotal"),
        (lambda r: r["assets"][0].update(decisions=1), "decision count"),
        (lambda r: r["assets"][0].update(startedAt="2027-01-15T08:00:00.001Z"), "outside recording"),
        (lambda r: r["scenarios"].pop(), "missing cells"),
        (lambda r: r["commonDelays"].pop(), "missing delay cohorts"),
        (lambda r: r["commonDelays"].append(r["commonDelays"][0]), "duplicate delay cohort"),
        (lambda r: r["commonDelays"][0].update(matched=3), "wrong shared count"),
        (lambda r: r["commonDelays"][0]["delays"].reverse(), "unexpected delay"),
        (lambda r: r["commonDelays"][0]["delays"][1].update(awareTotal=2), "awareTotal"),
        (lambda r: r["commonDelays"][0]["delays"][0].update(overrides=2), "overrides"),
        (lambda r: r["tails"][0].update(n=9), "tail count"),
        (lambda r: r["tails"][1].update(current=0), "current tail"),
        (lambda r: r["tails"][2].update(aware=-0.75), "aware tail"),
        (lambda r: r["tails"].pop(), "three tail summaries"),
    ],
)
def test_rejects_inconsistent_report(tmp_path, bundle, mutate, problem):
    report, save = bundle
    mutate(report)
    save()
    with pytest.raises(ValueError, match=problem):
        audit.verify(tmp_path)


@pytest.mark.parametrize(
    "before,after,error",
    [
        (b"single,risk", b"keep,risk", "wrong choice"),
        (b"kraken,2,1,2", b"kraken,2,1.5,2", "quote changed"),
        (b"1800000002000", b"1800000002001", "missing scenarios"),
    ],
)
def test_rejects_inconsistent_csv_even_with_matching_digest(tmp_path, bundle, before, after, error):
    report, _ = bundle
    path = tmp_path / "policy-study.csv.gz"
    raw = gzip.decompress(path.read_bytes()).replace(before, after, 1)
    path.write_bytes(gzip.compress(raw))
    report["csvSha256"] = hashlib.sha256(raw).hexdigest()
    (tmp_path / "policy-data.mjs").write_text("export default " + json.dumps(report) + ";")
    with pytest.raises(ValueError, match=error):
        audit.verify(tmp_path)


def test_tail_membership_is_independent_and_pooled_count_rounds_up():
    pairs = {250: [(-9, 0), (-2, -2)], 1000: [(-8, 0), (-4, -4), (-6, -6)] + [(1, 1)] * 18}
    audit.check_tails(
        [
            dict(delay=250, n=1, current=-9, aware=-2),
            dict(delay=1000, n=2, current=-7, aware=-5),
            dict(delay=None, n=2, current=Decimal("-8.5"), aware=-5),
        ],
        pairs,
    )


def test_empty_tail_requires_null_for_both_strategies():
    tails = [dict(delay=delay, n=0, current=None, aware=None) for delay in (250, 1000, None)]
    audit.check_tails(tails, {250: [], 1000: []})
    tails[1]["current"] = 0
    with pytest.raises(ValueError, match="expected null current tail"):
        audit.check_tails(tails, {250: [], 1000: []})


def test_recorded_common_delays():
    report, _, _ = audit.verify(Path(__file__).resolve().parents[1] / "web")
    cohorts = report["commonDelays"]
    assert len(cohorts) == 96
    assert sum(c["matched"] for c in cohorts) == 16691
    for i, (current, aware, switches, quote_usd, aware_usd) in enumerate(
        [
            (256, 219, 157, "170066.04700895", "170058.67033370"),
            (421, 285, 465, "169524.83958924", "169481.73135497"),
        ]
    ):
        rows = [c["delays"][i] for c in cohorts]
        assert sum(row["currentLosses"] for row in rows) == current
        assert sum(row["awareLosses"] for row in rows) == aware
        assert sum(row["overrides"] for row in rows) == switches
        assert round(sum(row["currentTotal"] for row in rows), 8) == Decimal(quote_usd)
        assert round(sum(row["awareTotal"] for row in rows), 8) == Decimal(aware_usd)
