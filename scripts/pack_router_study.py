"""Package a validated BTC router study for the static browser report."""

import argparse
import csv
import gzip
import hashlib
import json
import math
from datetime import timedelta
from itertools import product
from pathlib import Path
from shutil import copyfile, copyfileobj
from statistics import fmean
from tempfile import TemporaryDirectory

from scripts.analyze_router_study import ORDERS, PROFILES, analyze, require, timestamp
from scripts.router_risk import conditional_scenarios

MODULE = "study-data.mjs"
ARCHIVE = "router-study.csv.gz"
MINUTE = timedelta(minutes=1)


def timeline(path, report):
    start = timestamp(report["startedAt"])
    minutes = math.ceil((timestamp(report["recordedAt"]) - start) / MINUTE)
    # Only decision time determines the bucket, even when the second observer
    # registered a millisecond later on the other side of a minute boundary.
    buckets = {
        (side, size, profile): [[] for _ in range(minutes)] for (side, size), profile in product(ORDERS, PROFILES)
    }
    pending = {}
    rows = 0
    with path.open(newline="") as stream:
        for row in csv.DictReader(stream):
            rows += 1
            if row["status"] != "complete":
                continue
            scenario = row["side"], int(row["requested_base"]), row["profile"]
            key = scenario, int(row["pair"])
            delay = int(row["delay_ms"])
            value = float(row["savings_usd"])
            if delay == 250:
                minute = (timestamp(row["decision_at_utc"]) - start) // MINUTE
                value = minute, float(row["quoted_savings_usd"]), value
            pair = pending.setdefault(key, {})
            pair[delay] = value
            if len(pair) == 2:
                minute, quote, short = pair[250]
                buckets[scenario][minute].append((quote, short, pair[1000]))
                del pending[key]

    series = []
    for (side, size, profile), groups in buckets.items():
        points = []
        for minute, values in enumerate(groups):
            means = [round(fmean(column), 6) for column in zip(*values, strict=True)] if values else [None] * 3
            points.append([minute, len(values), *means])
        series.append(dict(side=side, quantity=size, profile=profile, points=points))
    return rows, series


def pack(directory: Path, output: Path, *, allow_checkpoint=False):
    require(directory.resolve() != output.resolve(), "choose a separate output directory")
    require(not output.is_symlink(), "output directory cannot be a symlink")
    for name in (MODULE, ARCHIVE):
        target = output / name
        require(not target.is_symlink() and (not target.exists() or target.is_file()), f"unsafe output {name}")

    # The collector appends CSV and atomically replaces its summary at each
    # checkpoint. Validate the exact private copy that will be hashed and served.
    with TemporaryDirectory() as scratch:
        snapshot = Path(scratch)
        for name in ("summary.json", "observations.csv"):
            copyfile(directory / name, snapshot / name)
        report = analyze(snapshot)
        require(report["final"] or allow_checkpoint, "unfinished study, use --allow-checkpoint for local previews")
        summary = json.loads((snapshot / "summary.json").read_text())
        for field in ("interrupted", "unhealthy", "recoveryPolls", "seconds"):
            value = summary[field]
            require(type(value) is int and value >= 0, f"invalid {field}")
            report[field] = value
        require(2 <= report["seconds"] <= 7200, "invalid study duration")
        duration = timestamp(report["recordedAt"]) - timestamp(report["startedAt"])
        require(duration <= timedelta(seconds=report["seconds"] + 45), "invalid recording window")
        source = snapshot / "observations.csv"
        with source.open("rb") as stream:
            report["csvSha256"] = hashlib.file_digest(stream, "sha256").hexdigest()
        report["csvRows"], report["timeline"] = timeline(source, report)
        report["risk"] = conditional_scenarios(source, report)
        payload = json.dumps(report, allow_nan=False, ensure_ascii=True, separators=(",", ":")).replace("<", "\\u003c")

        output.mkdir(parents=True, exist_ok=True)
        with TemporaryDirectory(dir=output) as staging:
            stage = Path(staging)
            (stage / MODULE).write_text(f"export default {payload};\n", encoding="ascii")
            with (
                (stage / ARCHIVE).open("wb") as stream,
                gzip.GzipFile(filename="", fileobj=stream, mode="wb", mtime=0) as compressed,
            ):
                with source.open("rb") as data:
                    copyfileobj(data, compressed)
            for name in (ARCHIVE, MODULE):
                (stage / name).replace(output / name)
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--allow-checkpoint", action="store_true", help="allow unfinished local previews")
    args = parser.parse_args()
    try:
        pack(args.directory, args.output, allow_checkpoint=args.allow_checkpoint)
    except (OSError, KeyError, TypeError, ValueError) as error:
        parser.error(str(error))


if __name__ == "__main__":
    main()
