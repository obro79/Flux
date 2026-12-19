import csv
import gzip
import hashlib
import io
import json
import sys
from decimal import Decimal

import pytest

from scripts import pack_policy_study as packer

START = 1_800_000_000_000


def observation(asset, config, i):
    delay, side, usd, profile = config
    # Two overrides, one kept split, then an override that restores a full
    # fill but cannot support a matched savings comparison.
    reason = ("risk", "risk", "edge", "risk", "cold")[i]
    override = reason == "risk"
    full = i != 3
    current = (-2, 1, -1, None, 0.00000001)[i]
    return dict(
        asset=asset,
        asOf=START + i * 1000,
        side=side,
        usd=usd,
        quantity=usd // 10000,
        delay=delay,
        profile=profile,
        baseline="kraken",
        legs=2,
        quote=1,
        riskUsd=(1, 2, 0, 3, None)[i],
        attempts=20,
        samples=10 if reason == "cold" else 20,
        choice="single" if override else "keep",
        reason=reason,
        status="complete" if full else "partial",
        currentFull=full,
        singleFull=True,
        awareFull=True,
        currentSavings=current,
        awareSavings=0 if full and override else current,
    )


@pytest.fixture
def sample():
    summary = dict(
        origin="http://localhost/private",
        final=True,
        assets={
            asset: dict(
                startedAt="2027-01-15T08:00:00.000Z",
                recordedAt="2027-01-15T08:00:06.000Z",
                decisions=5,
                observations=80,
                skips=2,
                interrupted=0,
                final=True,
            )
            for asset in packer.ASSETS
        },
    )
    rows = [observation(asset, c, i) for c in reversed(packer.CONFIGS) for i in range(5) for asset in packer.ASSETS]
    return summary, rows


def write(directory, summary, rows):
    (directory / "summary.json").write_text(json.dumps(summary))
    (directory / "observations.ndjson").write_text("".join(json.dumps(row) + "\n" for row in rows))


def test_public_bundle(tmp_path, sample, monkeypatch):
    write(tmp_path, *sample)
    output = tmp_path / "out"
    monkeypatch.setattr(sys, "argv", ["pack", str(tmp_path), "--output", str(output)])
    packer.main()
    module = (output / "policy-data.mjs").read_text()
    assert "private" not in module
    data = json.loads(module.removeprefix("export default ").removesuffix(";\n"))
    assert data["decisions"] == 60 and len(data["assets"]) == 12
    assert len(data["scenarios"]) == 192
    assert data["scenarios"][0] == dict(
        asset="BTC",
        delay=250,
        side="buy",
        usd=10000,
        profile="entry",
        n=5,
        matched=4,
        overrides=3,
        matchedOverrides=2,
        cold=1,
        currentFull=4,
        awareFull=5,
        currentTotal=-1.99999999,
        awareTotal=-0.99999999,
        currentLosses=2,
        awareLosses=1,
        avoided=1,
        missed=1,
        switches=[
            [START, 1, 1, "kraken", -2, 1, 20, 20, "complete"],
            [START + 1000, 1, 2, "kraken", 1, 1, 20, 20, "complete"],
            [START + 3000, 1, 3, "kraken", None, 1, 20, 20, "partial"],
        ],
    )
    compressed = (output / "policy-study.csv.gz").read_bytes()
    raw = gzip.decompress(compressed)
    assert hashlib.sha256(raw).hexdigest() == data["csvSha256"]
    rows = list(csv.DictReader(io.StringIO(raw.decode())))
    assert len(rows) == data["csvRows"] == 960
    assert {r["currentSavings"] for r in rows} == {"-2", "1", "-1", "", "0.00000001"}
    assert {r["currentFull"] for r in rows} == {"true", "false"}
    packer.main()
    assert (output / "policy-study.csv.gz").read_bytes() == compressed


@pytest.mark.parametrize(
    "change",
    [
        {"side": "bogus"},
        {"delay": 300},
        {"usd": 1},
        {"legs": 0},
        {"samples": 21},
        {"quantity": False},
        {"reason": "edge"},
        {"choice": "keep"},
        {"status": "unavailable"},
        {"riskUsd": None},
        {"riskUsd": -1},
        {"baseline": "missing"},
        {"baseline": "coinbase"},
        {"awareSavings": 1},
        {"awareFull": False},
        {"currentSavings": None},
        {"quote": float("nan")},
        {"quote": 0.5},
        {"asOf": START - 1},
        {"private": "extra"},
    ],
)
def test_invalid_observation(tmp_path, sample, change):
    summary, rows = sample
    rows[0].update(change)
    write(tmp_path, summary, rows)
    with pytest.raises(ValueError):
        packer.pack(tmp_path, tmp_path / "public")
    assert not (tmp_path / "public").exists()


@pytest.mark.parametrize("defect", ["unfinished", "asset", "count", "duplicate", "missing", "skew"])
def test_incomplete_run(tmp_path, sample, defect):
    summary, rows = sample
    if defect == "unfinished":
        summary["final"] = False
    if defect == "asset":
        summary["assets"].pop("ETH")
    if defect == "count":
        summary["assets"]["BTC"]["observations"] += 1
    if defect == "duplicate":
        rows.append(rows[0])
    if defect == "missing":
        rows.pop()
    if defect == "skew":
        rows[0]["asOf"] += 1
    write(tmp_path, summary, rows)
    with pytest.raises(ValueError):
        packer.pack(tmp_path, tmp_path / "out")


@pytest.mark.parametrize(
    "reason,status,full",
    [("partial", "partial", False), ("capacity", "no-baseline", True), ("capacity", "unavailable", False)],
)
def test_no_benchmark(reason, status, full):
    row = observation("BTC", packer.CONFIGS[0], 0)
    row.update(
        reason=reason,
        status=status,
        choice="keep",
        baseline=None,
        singleFull=False,
        currentFull=full,
        awareFull=full,
        currentSavings=None,
        awareSavings=None,
        riskUsd=None,
        quote=None,
        samples=0,
        attempts=0,
    )
    assert packer.validate(row) == packer.CONFIGS[0]


def test_zero_coverage_and_single_venue(tmp_path, sample):
    summary, rows = sample
    summary["assets"]["DOT"].update(decisions=0, observations=0)
    rows = [r for r in rows if r["asset"] != "DOT"]
    for row in rows:
        if row["asset"] == "BTC":
            row.update(
                quote=0,
                legs=1,
                reason="single",
                choice="keep",
                riskUsd=None,
                attempts=0,
                samples=0,
                currentSavings=0,
                awareSavings=0,
                status="complete",
                currentFull=True,
            )
    write(tmp_path, summary, rows)
    data = packer.pack(tmp_path, tmp_path / "out")
    for cohort in data["commonDelays"]:
        if cohort["asset"] == "DOT":
            assert cohort["matched"] == 0
            assert all(v == 0 for d in cohort["delays"] for k, v in d.items() if k != "delay")
    for group in data["scenarios"]:
        if group["asset"] in ("DOT", "BTC"):
            assert group["switches"] == []
        if group["asset"] == "DOT":
            assert all(group[key] == 0 for key in packer.METRICS)
        if group["asset"] == "BTC":
            assert group["matched"] == 5
            assert group["overrides"] == group["cold"] == 0


def test_switches_sorted_and_unrounded(tmp_path, sample):
    summary, rows = sample
    for row in rows:
        if row["asOf"] == START:
            row.update(
                quote=1.2345678901234567,
                riskUsd=1.2345678901234569,
                quantity=0.00000001,
                currentSavings=-0.00000000123456789,
            )
        elif row["asOf"] == START + 3000:
            row["status"] = "unavailable"
    write(tmp_path, summary, reversed(rows))
    data = packer.pack(tmp_path, tmp_path / "out")
    assert json.loads(json.dumps(data)) == data
    for group in data["scenarios"]:
        switches = group["switches"]
        assert len(switches) == group["overrides"] == 3
        assert sum(item[4] is not None for item in switches) == group["matchedOverrides"] == 2
        assert [item[0] for item in switches] == [START, START + 1000, START + 3000]
        assert switches[0] == [
            START,
            1.2345678901234567,
            1.2345678901234569,
            "kraken",
            -0.00000000123456789,
            0.00000001,
            20,
            20,
            "complete",
        ]
        assert switches[-1][4] is None and switches[-1][-1] == "unavailable"


def test_tails_exclude_unmatched_and_rank_strategies_independently(tmp_path, sample):
    summary, rows = sample
    for row in rows:
        if row["delay"] == 1000 and row["currentSavings"] == -2:
            row["currentSavings"] = -5.25
    write(tmp_path, summary, rows)
    data = packer.pack(tmp_path, tmp_path / "out")
    # 384 matched at each delay. The combined tail is selected from all 768,
    # rather than averaging the two per-delay tails.
    assert data["tails"] == [
        dict(delay=250, n=20, current=-2, aware=-1),
        dict(delay=1000, n=20, current=-5.25, aware=-1),
        dict(delay=None, n=39, current=-5.25, aware=-1),
    ]


def test_tail_empty_exact_cutoff_and_decimal_mean():
    assert packer.tail(250, []) == dict(delay=250, n=0, current=None, aware=None)
    matched = [(Decimal("0.1"), 0)] + [(Decimal("0.2"), Decimal("0.2"))] * 19
    assert packer.tail(250, matched) == dict(delay=250, n=1, current=0.1, aware=0)
    matched.append((1, 1))
    assert packer.tail(250, matched) == dict(delay=250, n=2, current=0.15, aware=0.1)


def test_shared_delays_intersect_by_decision_within_each_order(tmp_path, sample):
    summary, rows = sample
    for row in rows:
        if (row["asset"], row["side"], row["usd"], row["profile"]) != ("BTC", "buy", 10000, "entry"):
            continue
        # Each horizon has three complete rows, but only two dates coincide.
        if (row["delay"], row["asOf"] - START) in ((250, 0), (1000, 1000)):
            row.update(status="partial", currentFull=False, currentSavings=None, awareSavings=None)
        if row["delay"] == 1000 and row["asOf"] == START + 2000:
            row.update(reason="risk", choice="single", riskUsd=2, currentSavings=3, awareSavings=0)
    write(tmp_path, summary, rows)
    data = packer.pack(tmp_path, tmp_path / "out")
    first, *rest = data["commonDelays"]
    assert len(rest) == 95 and all(row["matched"] == 4 for row in rest)
    assert first["matched"] == 2
    assert first["delays"] == [
        dict(delay=250, currentTotal=-0.99999999, awareTotal=-0.99999999, currentLosses=1, awareLosses=1, overrides=0),
        dict(delay=1000, currentTotal=3.00000001, awareTotal=1e-8, currentLosses=0, awareLosses=0, overrides=1),
    ]
    assert [
        s["matched"]
        for s in data["scenarios"]
        if s["asset"] == "BTC" and s["usd"] == 10000 and s["profile"] == "entry" and s["side"] == "buy"
    ] == [3, 3]
