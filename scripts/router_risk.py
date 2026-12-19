"""Describe arrival savings conditional on the original routing decision."""

import argparse
import csv
import json
from pathlib import Path
from shutil import copyfile
from statistics import mean
from tempfile import TemporaryDirectory
from typing import NamedTuple

from scripts.analyze_router_study import DELAYS, analyze, quantile, require


class Pair(NamedTuple):
    quote: float
    legs: int
    short: float
    long: float
    updated: bool


def matched(path):
    # The source can be in any order. Drop a pair whenever either delay
    # lacks a complete comparison, before selecting either quote-time cohort.
    pending = {}
    groups = {}
    with path.open(newline="") as stream:
        for row in csv.DictReader(stream):
            if row["status"] != "complete":
                continue
            scenario = row["side"], int(row["requested_base"]), row["profile"]
            key = scenario, int(row["pair"])
            arrivals = pending.setdefault(key, {})
            arrivals[int(row["delay_ms"])] = float(row["savings_usd"]), int(row["updated_feeds"])
            if len(arrivals) == 2:
                (short, a), (long, b) = (arrivals[delay] for delay in DELAYS)
                pair = Pair(float(row["quoted_savings_usd"]), int(row["legs"]), short, long, a == b == 4)
                groups.setdefault(scenario, []).append(pair)
                del pending[key]
    return groups


def describe(pairs, delay):
    savings = sorted(p.short if delay == 250 else p.long for p in pairs)
    return dict(
        n=len(pairs),
        meanQuote=mean(p.quote for p in pairs) if pairs else None,
        meanSavings=mean(savings) if pairs else None,
        p10Savings=quantile(savings, 0.1),
        p50Savings=quantile(savings, 0.5),
        p90Savings=quantile(savings, 0.9),
        wins=sum(v > 0 for v in savings),
        ties=savings.count(0),
        losses=sum(v < 0 for v in savings),
        gainToLoss=sum(p.short > 0 > p.long for p in pairs),
        lossToGain=sum(p.short < 0 < p.long for p in pairs),
        allFeedsUpdated=sum(p.updated for p in pairs),
    )


def analyze_risk(directory: Path) -> dict:
    # Validate and read the same bytes even if the collector appends a checkpoint.
    with TemporaryDirectory() as scratch:
        snapshot = Path(scratch)
        for name in ("summary.json", "observations.csv"):
            copyfile(directory / name, snapshot / name)
        report = analyze(snapshot)
        scenarios = conditional_scenarios(snapshot / "observations.csv", report)

    report["scenarios"] = scenarios
    report["limits"] = (
        "BTC simulations in USD. Both delays must be complete. Positive quotes and multi-leg routes may overlap. "
        "Reversals compare 250 ms to 1000 ms and exclude ties. Feed updates require all four at both delays. "
        "Decisions are dependent. These results cannot establish executable savings or predict future fills."
    )
    return report


def conditional_scenarios(path, report):
    groups = matched(path)
    scenarios = []
    for item in report["scenarios"]:
        side, quantity, profile, delay = (item[k] for k in ("side", "quantity", "profile", "delay"))
        pairs = groups.get((side, quantity, profile), [])
        require(len(pairs) == item["paired"]["n"], "mismatched paired sample")
        scenarios.append(
            dict(
                side=side,
                quantity=quantity,
                profile=profile,
                delay=delay,
                positiveQuote=describe([p for p in pairs if p.quote > 0], delay),
                split=describe([p for p in pairs if p.legs > 1], delay),
            )
        )
    return scenarios


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    try:
        for name in ("observations.csv", "summary.json"):
            if args.output.exists() and args.output.samefile(args.directory / name):
                parser.error("output would overwrite study input")
        report = analyze_risk(args.directory)
        args.output.write_text(json.dumps(report, allow_nan=False, separators=(",", ":")) + "\n")
    except (OSError, KeyError, TypeError, ValueError) as error:
        parser.error(str(error))


if __name__ == "__main__":
    main()
