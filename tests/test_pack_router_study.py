import csv
import gzip
import hashlib
import json
import sys
from itertools import product

import pytest

from scripts import analyze_router_study as study
from scripts import pack_router_study as packer


@pytest.fixture
def source(tmp_path):
    folder = tmp_path / "input"
    folder.mkdir()
    summary = dict(
        startedAt="2026-12-18T01:00:20.000Z",
        recordedAt="2026-12-18T01:02:22.000Z",
        final=True,
        seconds=122,
        pairs=2,
        interrupted=2,
        unhealthy=1,
        recoveryPolls=0,
        origin="</script>/Users/private",
        profiles=study.PROFILES,
        scenarios=[],
    )
    # One matched decision straddles the minute boundary. The second
    # decision has a gain at 250 ms but only a partial fill at 1 s.
    rows = []
    for (side, size), profile, delay in product(study.ORDERS, study.PROFILES, (1000, 250)):
        short = delay == 250
        value = 0.123456789 if short else -1
        summary["scenarios"].append(
            dict(
                side=side,
                quantity=size,
                profile=profile,
                delay=delay,
                total=2,
                complete=2 if short else 1,
                partial=int(not short),
                unavailable=0,
                noBaseline=0,
                split=2,
                wins=2 if short else 0,
                losses=int(not short),
                ties=0,
                meanQuotedSavings=1,
                meanSavings=value,
                medianSavings=value,
                p10Savings=value,
                p90Savings=value,
                medianChange=value - 1,
                medianRetainedPct=100 * value,
            )
        )
        for pair in (1, 2):
            time = ("01:01:19.999" if short else "01:01:20.000") if pair == 1 else "01:02:20.000"
            result = ["complete", "kraken", 2, 1, 1, value, value - 1, 100 * value, 4, 1 - value, 0]
            if pair == 2 and not short:
                result = ["partial", "kraken", 2, 1, 1, "", "", "", 4, "", 0]
            rows.append([pair, f"2026-12-18T{time}Z", side, size, profile, delay, delay, *result])
    with (folder / "observations.csv").open("w", newline="") as stream:
        csv.writer(stream).writerows([study.HEADER, *rows])
    (folder / "summary.json").write_text(json.dumps(summary))
    return folder


def test_cli_exports_exact_bytes_and_paired_timeline(tmp_path, source, monkeypatch):
    output = tmp_path / "public"
    monkeypatch.setattr(sys, "argv", ["pack", str(source), "--output", str(output)])
    packer.main()
    module = (output / "study-data.mjs").read_text()
    assert module.startswith("export default ") and module.endswith(";\n")
    assert "private" not in module and "</script>" not in module and str(tmp_path) not in module
    data = json.loads(module.removeprefix("export default ").removesuffix(";\n"))
    raw = (source / "observations.csv").read_bytes()
    archive = (output / "router-study.csv.gz").read_bytes()
    assert gzip.decompress(archive) == raw
    assert data["csvSha256"] == hashlib.sha256(raw).hexdigest()
    assert data["csvRows"] == 60
    assert len(data["commonProfiles"]) == len(data["risk"]) == 30
    assert all(row["paired"]["n"] == 1 for row in data["commonProfiles"])
    assert all(row["split"]["gainToLoss"] == 1 for row in data["risk"])
    assert data["interrupted"] == 2 and data["unhealthy"] == 1 and data["recoveryPolls"] == 0
    assert data["seconds"] == 122 and data["final"] is True
    assert data["scenarios"] == study.analyze(source)["scenarios"]
    assert len(data["timeline"]) == 15
    for series in data["timeline"]:
        assert series["points"] == [[0, 1, 1, 0.123457, -1], [1, 0, None, None, None], [2, 0, None, None, None]]
    packer.main()
    assert (output / packer.MODULE).read_text() == module
    assert (output / packer.ARCHIVE).read_bytes() == archive


def test_requires_explicit_checkpoint_and_valid_metadata(tmp_path, source):
    path = source / "summary.json"
    summary = json.loads(path.read_text())
    path.write_text(json.dumps({**summary, "final": False}))
    output = tmp_path / "public"
    with pytest.raises(ValueError, match="unfinished"):
        packer.pack(source, output)
    assert not output.exists()
    assert not packer.pack(source, output, allow_checkpoint=True)["final"]
    path.write_text(json.dumps({**summary, "seconds": "</script>"}))
    with pytest.raises(ValueError, match="seconds"):
        packer.pack(source, output)


def test_reject_mismatch_before_replacing_files(tmp_path, source):
    output = tmp_path / "public"
    output.mkdir()
    (output / packer.MODULE).write_text("previous")
    with (source / "observations.csv").open("a") as stream:
        stream.write("corrupt\n")
    with pytest.raises(ValueError, match="column count"):
        packer.pack(source, output)
    assert (output / packer.MODULE).read_text() == "previous"
    assert not (output / packer.ARCHIVE).exists()


def test_reject_unsafe_output(tmp_path, source):
    with pytest.raises(ValueError, match="separate"):
        packer.pack(source, source)
    output = tmp_path / "public"
    output.mkdir()
    (output / packer.ARCHIVE).symlink_to(source / "observations.csv")
    with pytest.raises(ValueError, match="unsafe"):
        packer.pack(source, output)
