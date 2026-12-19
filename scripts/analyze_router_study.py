"""Validate router-study.cjs exports and compare delays on a common complete cohort."""

import argparse
import csv
import json
import math
from collections import Counter
from datetime import datetime, timedelta
from itertools import product
from pathlib import Path
from statistics import mean, median
from typing import NamedTuple

from scripts.router_fee_cohort import common_profiles

VENUES = ("coinbase", "kraken", "bitstamp", "bitfinex")
PROFILES = {
    name: dict(zip(VENUES, rates, strict=True))
    for name, rates in {"zero": (0, 0, 0, 0), "reference": (60, 80, 40, 0), "active": (18, 18, 18, 0)}.items()
}
ORDERS = (("buy", 1), ("buy", 5), ("sell", 5), ("buy", 10), ("buy", 15))
DELAYS = (250, 1000)
HEADER = (
    "pair,decision_at_utc,side,requested_base,profile,delay_ms,elapsed_ms,status,"
    "baseline_exchange,legs,gross_savings_usd,quoted_savings_usd,savings_usd,change_usd,"
    "retained_pct,updated_feeds,route_slip_usd,single_slip_usd"
).split(",")


class Observation(NamedTuple):
    status: str
    legs: int
    quote: float | None
    savings: float | None
    change: float | None
    retained: float | None


def require(condition, message):
    if not condition:
        raise ValueError(message)


def timestamp(text):
    return datetime.strptime(text, "%Y-%m-%dT%H:%M:%S.%fZ")


def number(text):
    if text == "":
        return None
    value = float(text)
    require(math.isfinite(value), "nonfinite number")
    return value


def check(actual, expected, field):
    if expected is None:
        require(actual is None, f"expected blank {field}")
    else:
        require(type(actual) in (int, float) and math.isclose(actual, expected, rel_tol=1e-10, abs_tol=1e-9), field)


def observation(row):
    status, baseline = row["status"], row["baseline_exchange"]
    legs = int(row["legs"])
    require(1 <= legs <= 4 and baseline in ("", *VENUES), "invalid legs or baseline")
    gross, quote, savings, change, retained, route, single = (number(row[key]) for key in HEADER[10:15] + HEADER[16:])
    require((gross is not None) == (quote is not None) == bool(baseline), "missing quote or baseline")
    if baseline:
        require(gross >= 0 and quote >= 0, "negative quote")
        require(legs > 1 or quote == 0, "one leg cannot beat the best single")
    else:
        require(single is None, "unexpected baseline slippage")
    if row["profile"] == "zero":
        require(gross == quote, "zero-fee gross savings")
    if status == "complete":
        require(baseline and None not in (route, single, savings, change), "incomplete accounting")
        check(change, savings - quote, "arrival change")
        check(change, single - route, "slippage difference")
        check(retained, 100 * savings / quote if quote > 0 else None, "retained percent")
    else:
        require(status in ("partial", "unavailable", "no-baseline"), "unknown status")
        require(savings is change is retained is None, "incomplete comparison has savings")
        require(route is None or single is None, "both alternatives filled")
        if status == "no-baseline":
            require(not baseline and route is not None, "invalid no-baseline")
        elif not baseline:
            require(route is None, "complete route without baseline")
    return Observation(status, legs, quote, savings, change, retained)


def read_groups(path, count, start, end):
    groups = {(side, size, profile, delay): {} for (side, size), profile, delay in product(ORDERS, PROFILES, DELAYS)}
    times, gross, quotes = {}, {}, {}
    with path.open(newline="") as stream:
        reader = csv.DictReader(stream)
        require(reader.fieldnames == HEADER, "unexpected observations header")
        for row in reader:
            try:
                require(None not in row and None not in row.values(), "wrong column count")
                pair, delay = int(row["pair"]), int(row["delay_ms"])
                side, size, profile = row["side"], int(row["requested_base"]), row["profile"]
                key = (side, size, profile, delay)
                require(key in groups and 1 <= pair <= count, "unexpected scenario or pair")
                require(pair not in groups[key], "duplicate observation")
                when = timestamp(row["decision_at_utc"])
                elapsed, updates = int(row["elapsed_ms"]), int(row["updated_feeds"])
                require(delay <= elapsed <= delay + 100 and 0 <= updates <= 4, "timing or updates")
                sample = (when, elapsed, updates)
                require(times.setdefault((pair, delay), sample) == sample, "inconsistent sample")
                item = observation(row)
                order = (pair, side, size)
                value = number(row["gross_savings_usd"])
                require(gross.setdefault(order, value) == value, "gross savings changed across profiles")
                decision = (item.legs, row["baseline_exchange"], item.quote)
                require(quotes.setdefault((*order, profile), decision) == decision, "quote changed between delays")
                groups[key][pair] = item
            except ValueError as error:
                raise ValueError(f"observations.csv line {reader.line_num}: {error}") from error
    require(all(len(group) == count for group in groups.values()), "missing observation")
    previous = start
    for pair in range(1, count + 1):
        short, long = (times[pair, delay] for delay in DELAYS)
        require(previous <= short[0] <= long[0] <= short[0] + timedelta(milliseconds=50), f"pair {pair} decision times")
        previous = long[0] + timedelta(milliseconds=long[1])
        require(previous <= end, "arrival after checkpoint")
    return groups


def outcomes(rows):
    def signs(items):
        counts = Counter((r.savings > 0) - (r.savings < 0) for r in items)
        return counts[1], counts[-1], counts[0]

    wins, losses, ties = signs(rows)
    sw, sl, st = signs(r for r in rows if r.legs > 1)
    return dict(wins=wins, losses=losses, ties=ties, splitWins=sw, splitLosses=sl, splitTies=st)


def quantile(values, p):
    if not values:
        return None
    x = (len(values) - 1) * p
    lo = int(x)
    return values[lo] + (values[math.ceil(x)] - values[lo]) * (x - lo)


def paired(rows):
    quotes = [r.quote for r in rows]
    savings = [r.savings for r in rows]
    positive = [r for r in rows if r.quote > 0]
    scores = outcomes(rows)
    return dict(
        n=len(rows),
        meanQuote=mean(quotes) if rows else None,
        medianQuote=median(quotes) if rows else None,
        meanSavings=mean(savings) if rows else None,
        medianSavings=median(savings) if rows else None,
        positivePct=100 * scores["wins"] / len(rows) if rows else None,
        positiveQuotes=len(positive),
        aggregateRetainedPct=100 * math.fsum(r.savings for r in positive) / math.fsum(r.quote for r in positive)
        if positive
        else None,
        **scores,
    )


def scenario(rows, other, summary):
    counts = Counter(r.status for r in rows.values())
    complete = {p: r for p, r in rows.items() if r.status == "complete"}
    scores = outcomes(complete.values())
    totals = dict(
        total=len(rows),
        complete=len(complete),
        partial=counts["partial"],
        noBaseline=counts["no-baseline"],
        unavailable=counts["unavailable"],
        split=sum(r.legs > 1 for r in rows.values()),
    )
    for key in (*totals, "wins", "losses", "ties"):
        require(summary[key] == (totals | scores)[key], f"summary {key}")
    savings = sorted(r.savings for r in complete.values())
    retained = [r.retained for r in complete.values() if r.retained is not None]
    check(summary["meanQuotedSavings"], mean(r.quote for r in complete.values()) if complete else None, "mean quote")
    check(summary["meanSavings"], mean(savings) if complete else None, "mean savings")
    check(summary["medianChange"], median(r.change for r in complete.values()) if complete else None, "median change")
    check(summary["medianRetainedPct"], median(retained) if retained else None, "median retention")
    for name, p in (("medianSavings", 0.5), ("p10Savings", 0.1), ("p90Savings", 0.9)):
        check(summary[name], quantile(savings, p), name)
    totals["missing"] = totals.pop("unavailable")
    common = [r for p, r in complete.items() if other[p].status == "complete"]
    return {**totals, **scores, "paired": paired(common)}


def analyze(directory: Path) -> dict:
    summary = json.loads((directory / "summary.json").read_text())
    count = summary["pairs"]
    require(type(count) is int and count > 0 and type(summary["final"]) is bool, "invalid checkpoint")
    require(summary["profiles"] == PROFILES, "fee profiles differ from the study")
    start, end = timestamp(summary["startedAt"]), timestamp(summary["recordedAt"])
    groups = read_groups(directory / "observations.csv", count, start, end)
    scenarios = []
    seen = set()
    for entry in summary["scenarios"]:
        config = {key: entry[key] for key in ("side", "quantity", "profile", "delay")}
        key = tuple(config.values())
        require(key in groups and key not in seen, "invalid summary scenario")
        seen.add(key)
        other = (*key[:3], sum(DELAYS) - key[3])
        scenarios.append({**config, **scenario(groups[key], groups[other], entry)})
    require(seen == groups.keys(), "missing summary scenario")
    return {
        **{k: summary[k] for k in ("pairs", "final", "startedAt", "recordedAt", "profiles")},
        "limits": "BTC simulations share books across scenarios and nearby decisions are dependent. "
        "Paired statistics require both delays complete. Retention uses only positive quotes. "
        "These observations do not establish executable savings or support extrapolation.",
        "scenarios": scenarios,
        "commonProfiles": common_profiles(groups, paired),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    try:
        for source in ("summary.json", "observations.csv"):
            if args.output.exists() and args.output.samefile(args.directory / source):
                parser.error("output would overwrite study input")
        report = analyze(args.directory)
        args.output.write_text(json.dumps(report, allow_nan=False, separators=(",", ":")) + "\n")
    except (OSError, KeyError, TypeError, ValueError) as error:
        parser.error(str(error))


if __name__ == "__main__":
    main()
