import hashlib
import json
import sys

import pytest

from scripts import policy_timing as timing


def asset(times):
    return {
        "final": True,
        "planMs": times,
        "decisions": len(times),
        "observations": 16 * len(times),
        "skips": 2,
        "interrupted": 1,
    }


@pytest.fixture
def collection():
    return {
        "final": True,
        "startedAt": "2026-12-18T19:00:01.000Z",
        "assets": {"BTC": asset(list(reversed(range(100)))), "ETH": asset([250, 250.25])},
    }


def test_cli_pools_individual_retained_batches(tmp_path, monkeypatch, capsys, collection):
    path = tmp_path / "collection.json"
    path.write_text(json.dumps(collection))
    monkeypatch.setattr(sys, "argv", ["policy_timing", str(path)])
    timing.main()
    report = json.loads(capsys.readouterr().out)
    assert report["assets"]["BTC"] == {
        "batches": 100,
        "medianMs": 49,
        "p95Ms": 94,
        "p99Ms": 98,
        "maxMs": 99,
        "atLeast250Ms": 0,
        "skips": 2,
        "interrupted": 1,
    }
    assert report["overall"] == {
        "batches": 102,
        "medianMs": 50,
        "p95Ms": 96,
        "p99Ms": 250,
        "maxMs": 250.25,
        "atLeast250Ms": 2,
        "skips": 4,
        "interrupted": 2,
    }


def test_brief_output_distinguishes_retained_batches_from_exclusions(tmp_path, monkeypatch, capsys, collection):
    path = tmp_path / "collection.json"
    path.write_text(json.dumps(collection))
    monkeypatch.setattr(sys, "argv", ["policy_timing", str(path), "--brief"])
    timing.main()
    output = capsys.readouterr().out
    assert "102 batches of 16 scenarios" in output
    assert "Median 50 ms, p95 96 ms, maximum 250.25 ms" in output
    assert "Excluded 4 skips and 2 interruptions" in output
    assert "hashes" not in output


@pytest.mark.parametrize("ms", [None, False, "3", -0.5, float("nan"), float("inf")])
def test_invalid_times(collection, ms):
    collection["assets"]["ETH"] = asset([ms])
    with pytest.raises(ValueError, match="ETH invalid planMs"):
        timing.summarize(collection)


@pytest.mark.parametrize(
    "changes",
    [{"final": False}, {"skips": True}, {"interrupted": -1}, {"decisions": 1}, {"observations": 1}, asset([])],
)
def test_invalid_counts_and_incomplete_batches(collection, changes):
    collection["assets"]["ETH"].update(changes)
    with pytest.raises(ValueError, match="ETH"):
        timing.summarize(collection)


def test_no_assets(collection):
    collection["assets"].clear()
    with pytest.raises(ValueError):
        timing.summarize(collection)


@pytest.fixture
def plan(tmp_path):
    source = tmp_path / "web/router.mjs"
    source.parent.mkdir()
    source.write_bytes(b"test")
    return {"lockedUtc": "2026-12-18T19:00:00+00:00", "sha256": {"web/router.mjs": hashlib.sha256(b"test").hexdigest()}}


def test_plan_checks_source_bytes(plan, collection, tmp_path):
    assert timing.verify_plan(plan, collection, tmp_path) == {"verifiedSources": 1, "archivedSources": []}
    (tmp_path / "web/router.mjs").write_bytes(b"changed")
    with pytest.raises(ValueError, match="digest mismatch"):
        timing.verify_plan(plan, collection, tmp_path)


def test_recorded_sources_require_plan(monkeypatch, capsys):
    monkeypatch.setattr(sys, "argv", ["policy_timing", "collection.json", "--recorded-sources"])
    with pytest.raises(SystemExit):
        timing.main()
    assert "--recorded-sources requires --plan" in capsys.readouterr().err


def test_recorded_sources_report_exact_overrides(plan, collection, tmp_path, monkeypatch, capsys):
    name = "web/depth.mjs"
    plan["sha256"][name] = hashlib.sha256(b"original").hexdigest()
    archived = tmp_path / timing.ARCHIVE / name
    archived.parent.mkdir(parents=True)
    archived.write_bytes(b"original")
    (tmp_path / name).write_bytes(b"updated")
    with pytest.raises(ValueError, match="digest mismatch for web/depth.mjs"):
        timing.verify_plan(plan, collection, tmp_path)

    monkeypatch.setattr(timing, "ROOT", tmp_path)
    inputs = tmp_path / "collection.json"
    lock = tmp_path / "plan.json"
    inputs.write_text(json.dumps(collection))
    lock.write_text(json.dumps(plan))
    argv = ["policy_timing", str(inputs), "--plan", str(lock), "--recorded-sources"]
    monkeypatch.setattr(sys, "argv", argv)
    timing.main()
    report = json.loads(capsys.readouterr().out)
    assert report["verifiedSources"] == 2
    assert report["archivedSources"] == [name]
    monkeypatch.setattr(sys, "argv", [*argv, "--brief"])
    timing.main()
    output = capsys.readouterr().out
    assert "Verified 2 source hashes" in output
    assert name in output and "web/router.mjs" not in output

    (tmp_path / "web/router.mjs").unlink()
    with pytest.raises(ValueError, match="missing source"):
        timing.verify_plan(plan, collection, tmp_path, recorded_sources=True)


@pytest.mark.parametrize("invalid", ["tampered", "linked", "dangling", "directory", "linked-parent"])
def test_bad_archive_cannot_fall_back_to_matching_checkout(plan, collection, tmp_path, invalid):
    target = tmp_path / "web/router.mjs"
    archived = tmp_path / timing.ARCHIVE / "web/router.mjs"
    archived.parent.parent.mkdir(parents=True)
    if invalid == "linked-parent":
        archived.parent.symlink_to(target.parent, target_is_directory=True)
    else:
        archived.parent.mkdir()
        if invalid == "tampered":
            archived.write_bytes(b"changed")
        elif invalid == "directory":
            archived.mkdir()
        else:
            archived.symlink_to(target if invalid == "linked" else tmp_path / "missing")
    assert timing.verify_plan(plan, collection, tmp_path)["archivedSources"] == []
    with pytest.raises(ValueError, match="source"):
        timing.verify_plan(plan, collection, tmp_path, recorded_sources=True)


@pytest.mark.parametrize("stamp", ["2026-12-18T19:00:01Z", "2026-12-18T19:00:02Z", "2026-12-18T19:00:00"])
def test_plan_requires_earlier_utc_lock(plan, collection, tmp_path, stamp):
    plan["lockedUtc"] = stamp
    with pytest.raises(ValueError):
        timing.verify_plan(plan, collection, tmp_path)


def test_plan_rejects_unrelated_and_linked_sources(plan, collection, tmp_path):
    target = tmp_path / "web/router.mjs"
    (tmp_path / "web/alias.mjs").symlink_to(target)
    for name in ("web/alias.mjs", str(target), "web/../web/router.mjs", "web/private.json", "tests/other.cjs"):
        plan["sha256"] = {name: hashlib.sha256(b"test").hexdigest()}
        with pytest.raises(ValueError, match="source"):
            timing.verify_plan(plan, collection, tmp_path)
        with pytest.raises(ValueError, match="source"):
            timing.verify_plan(plan, collection, tmp_path, recorded_sources=True)
