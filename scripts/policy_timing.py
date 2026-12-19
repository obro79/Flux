"""Report browser wall time for the history read and 16 plans per retained policy batch."""

import argparse
import hashlib
import json
import math
import re
import stat
from datetime import UTC, datetime
from pathlib import Path

from scripts.pack_policy_study import ASSETS, CONFIGS, integer, require, unique

ROOT = Path(__file__).resolve().parents[1]
ARCHIVE = Path("docs/results/policy-repeat-sources")


def utc(text):
    stamp = datetime.fromisoformat(text)
    require(stamp.tzinfo == UTC, "expected UTC timestamp")
    return stamp


def source_file(root: Path, relative: Path) -> Path | None:
    # Only genuine absence permits using the checkout. Reject even dangling
    # links before following any directory beneath the repository root.
    path = root
    for part in relative.parts:
        path /= part
        try:
            mode = path.lstat().st_mode
        except FileNotFoundError:
            return None
        require(not stat.S_ISLNK(mode) and path.resolve() == path, f"linked source {relative}")
    require(stat.S_ISREG(mode), f"invalid source {relative}")
    return path


def verify_plan(plan, collection, root=ROOT, *, recorded_sources=False):
    """Verify the checkout by default. Report every archived source used on request."""
    require(utc(plan["lockedUtc"]) < utc(collection["startedAt"]), "plan must precede collection")
    sources = plan["sha256"]
    require(isinstance(sources, dict) and sources, "missing plan digests")
    root = root.resolve()
    archived = []
    for name, digest in sources.items():
        allowed = name in ("tests/browser/policy-study.cjs", "web/vercel.json") or re.fullmatch(
            r"web/[a-z0-9-]+\.mjs", name
        )
        require(allowed, f"invalid plan source {name}")
        path = source_file(root, ARCHIVE / name) if recorded_sources else None
        if path is None:
            path = source_file(root, Path(name))
            require(path is not None, f"missing source {name}")
        else:
            archived.append(name)
        require(hashlib.sha256(path.read_bytes()).hexdigest() == digest, f"source digest mismatch for {name}")
    return {"verifiedSources": len(sources), "archivedSources": archived}


def stats(times, skips, interrupted):
    ordered = sorted(times)
    n = len(ordered)

    def rank(percent):
        return ordered[(n * percent - 1) // 100]

    return {
        "batches": n,
        "medianMs": rank(50),
        "p95Ms": rank(95),
        "p99Ms": rank(99),
        "maxMs": ordered[-1],
        "atLeast250Ms": sum(t >= 250 for t in ordered),
        "skips": skips,
        "interrupted": interrupted,
    }


def summarize(collection):
    assets = collection["assets"]
    require(collection["final"] is True and isinstance(assets, dict) and assets, "expected a final collection")
    timings = []
    skips = interrupted = 0
    results = {}
    for asset, row in assets.items():
        require(asset in ASSETS and isinstance(row, dict) and row["final"] is True, f"invalid asset {asset}")
        for key in ("decisions", "observations", "skips", "interrupted"):
            require(integer(row[key]), f"{asset} invalid {key}")
        times = row["planMs"]
        require(isinstance(times, list) and times, f"{asset} no retained batches")
        require(len(times) == row["decisions"], f"{asset} timing count mismatch")
        require(len(times) * len(CONFIGS) == row["observations"], f"{asset} observation count mismatch")
        for ms in times:
            require(type(ms) in (int, float) and math.isfinite(ms) and ms >= 0, f"{asset} invalid planMs")
        results[asset] = stats(times, row["skips"], row["interrupted"])
        timings.extend(times)
        skips += row["skips"]
        interrupted += row["interrupted"]
    return {
        "scope": "Browser wall time for history and 16 plans per retained batch. Skips and interruptions excluded.",
        "method": "Nearest rank across individual batches",
        "overall": stats(timings, skips, interrupted),
        "assets": results,
    }


def read(path):
    return json.loads(path.read_text(encoding="utf-8"), object_pairs_hook=unique)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("collection", type=Path)
    parser.add_argument("--plan", type=Path, help="Check the lock time and source hashes against this checkout")
    parser.add_argument(
        "--recorded-sources", action="store_true", help=f"Check recorded files in {ARCHIVE} where present"
    )
    parser.add_argument("--brief", action="store_true", help="Print combined timings in plain text")
    args = parser.parse_args()
    if args.recorded_sources and not args.plan:
        parser.error("--recorded-sources requires --plan")
    try:
        collection = read(args.collection)
        report = summarize(collection)
        if args.plan:
            audit = verify_plan(read(args.plan), collection, root=ROOT, recorded_sources=args.recorded_sources)
            report.update(audit)
        if args.brief:
            overall = report["overall"]
            print(f"Browser planning time across {overall['batches']:,} batches of {len(CONFIGS)} scenarios")
            print(f"  Median {overall['medianMs']:g} ms, p95 {overall['p95Ms']:g} ms, maximum {overall['maxMs']:g} ms")
            print(f"  Excluded {overall['skips']:,} skips and {overall['interrupted']:,} interruptions")
            if args.plan:
                print(f"  Verified {report['verifiedSources']} source hashes against the pre-recorded plan")
                if report["archivedSources"]:
                    print(f"  Archived sources in {ARCHIVE}: {', '.join(report['archivedSources'])}")
            return
        print(json.dumps(report, indent=2, allow_nan=False))
    except (OSError, KeyError, TypeError, ValueError, OverflowError) as error:
        parser.error(str(error))


if __name__ == "__main__":
    main()
