"""Verify public policy cells and switches from the uncompressed CSV.

Usage: python3 scripts/verify_policy_study.py web [--repeat]

The CSV supplies the quotes, risk estimates and observed fills. This audit checks
their consistency and the policy arithmetic without importing Flux or its packer.
It cannot reconstruct the underlying order books or authenticate the capture.
"""

import argparse
import csv
import gzip
import hashlib
import io
import json
from collections import Counter, defaultdict
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from itertools import product
from pathlib import Path

ASSETS = "BTC ETH SOL XRP DOGE ADA LINK AVAX LTC SUI XLM DOT".split()
VENUES = {"coinbase", "kraken", "bitstamp", "bitfinex"}
GRID = set(product((250, 1000), ("buy", "sell"), (10000, 50000), ("entry", "active")))
DEFAULT = (1000, "buy", 10000, "active")
HEADER = """asset asOf side usd quantity delay profile baseline legs quote riskUsd samples attempts
choice reason status currentFull singleFull awareFull currentSavings awareSavings""".split()
COUNTS = """n matched overrides matchedOverrides cold currentFull awareFull currentLosses
awareLosses avoided missed""".split()
TOTALS = ["currentTotal", "awareTotal"]


def require(ok, message):
    if not ok:
        raise ValueError(message)


def optional(text):
    if text == "":
        return None
    value = Decimal(text)
    require(value.is_finite(), "nonfinite value")
    return value


def scenario(row):
    return int(row["delay"]), row["side"], int(row["usd"]), row["profile"]


def check_observation(row, cell, switches, pairs, stamp, quantity):
    baseline = row["baseline"]
    legs = int(row["legs"])
    quote, risk = map(optional, (row["quote"], row["riskUsd"]))
    reason, status = row["reason"], row["status"]
    current, single, aware = [
        {"true": True, "false": False}[row[key]] for key in ("currentFull", "singleFull", "awareFull")
    ]
    old, new = map(optional, (row["currentSavings"], row["awareSavings"]))
    require(1 <= legs <= 4 and (not baseline or baseline in VENUES), "invalid plan")
    samples, attempts = int(row["samples"]), int(row["attempts"])
    require(0 <= samples <= attempts, "invalid sample counts")
    require((quote is not None) == bool(baseline), "baseline/quote mismatch")
    require(quote is None or quote >= 0, "negative quoted advantage")
    require(reason in {"single", "capacity", "partial", "cold", "edge", "risk"}, "unknown reason")
    require((risk is not None) == (reason in {"edge", "risk"}), "unexpected risk field")
    if not baseline:
        require(reason in {"capacity", "partial"} and not single, "missing benchmark")
        require(reason != "partial" or not current, "incomplete quote cannot fill more than planned")
    elif legs == 1:
        require(reason == "single" and quote == 0, "invalid one-leg quote")
    elif samples < 16 or 5 * samples < 3 * attempts:
        require(reason == "cold", "insufficient history for risk")
    else:
        require(risk is not None, "missing risk estimate")
    if reason in {"single", "partial", "capacity"}:
        require(attempts == 0, "unexpected history for fixed choice")
    if risk is not None:
        require(quote is not None and legs >= 2 and risk >= 0, "invalid risk comparison")
    override = risk is not None and quote <= risk
    require((reason == "risk") == override, "risk decision disagrees with quote")
    require(row["choice"] == ("single" if override else "keep"), "wrong choice")
    require(aware == (single if override else current), "wrong aware fill")
    require(status in {"complete", "partial", "no-baseline", "unavailable"}, "unknown status")
    matched = status == "complete"
    require(matched == (single and current), "incorrect match status")
    require((status == "no-baseline") == (not baseline and current), "incorrect capacity status")
    require(matched == (old is not None) == (new is not None), "missing or extra savings")
    if override:
        switches.append([stamp, quote, risk, baseline, old, quantity, samples, attempts, status])
    if matched:
        require(current and single and aware and baseline, "incomplete matched order")
        require(new == (0 if override else old), "incorrect aware savings")
        pairs.append((old, new))
        cell["currentTotal"] += old
        cell["awareTotal"] += new
        cell["currentLosses"] += old < 0
        cell["awareLosses"] += new < 0
        cell["avoided"] += new > old
        cell["missed"] += new < old
    cell["n"] += 1
    cell["matched"] += matched
    cell["overrides"] += override
    cell["matchedOverrides"] += matched and override
    cell["cold"] += reason == "cold"
    cell["currentFull"] += current
    cell["awareFull"] += aware
    return (baseline, legs, quote), (old, new, override) if matched else None


def utc(value):
    return datetime.fromtimestamp(value / 1000, timezone.utc).isoformat(timespec="milliseconds")


def millis(text):
    require(isinstance(text, str) and text.endswith("Z"), "expected a UTC timestamp")
    return round(datetime.fromisoformat(text).timestamp() * 1000)


def check_tails(tails, pairs):
    require(isinstance(tails, list) and len(tails) == 3, "expected three tail summaries")
    for record, delay in zip(tails, (250, 1000, None), strict=True):
        require(record["delay"] == delay, "unexpected tail delay")
        matched = pairs[delay] if delay is not None else pairs[250] + pairs[1000]
        n = (len(matched) + 19) // 20
        require(type(record["n"]) is int and record["n"] == n, f"{delay}: incorrect tail count")
        # Rank each strategy independently. Its worst observations can be different rows.
        for column, field in enumerate(("current", "aware")):
            expected = record[field]
            if not n:
                require(expected is None, f"{delay}: expected null {field} tail")
                continue
            worst = sorted(pair[column] for pair in matched)[:n]
            mean = sum(worst, Decimal(0)) / n
            require(
                type(expected) in (int, Decimal) and float(expected) == float(mean),
                f"{delay}: incorrect {field} tail, CSV={mean} report={expected}",
            )


def check_metrics(key, cell, record, fields):
    for field in fields:
        actual, expected = cell[field], record[field]
        # The browser report represents each exact decimal sum as a JS number.
        if field in TOTALS:
            matches = type(expected) in (int, Decimal) and float(actual) == float(expected)
        else:
            matches = type(expected) is int and actual == expected
        require(matches, f"{key} {field}: CSV={actual} report={expected}")


def check_common_delays(records, complete):
    """Join the two sets of complete timestamps independently for every order."""
    pending = {(asset, side, usd, profile) for asset in ASSETS for _, side, usd, profile in GRID}
    for record in records:
        key = tuple(record[k] for k in ("asset", "side", "usd", "profile"))
        require(type(record["usd"]) is int and key in pending, f"unexpected or duplicate delay cohort {key}")
        pending.remove(key)
        fast, slow = (complete[key, d] for d in (250, 1000))
        shared = fast.keys() & slow.keys()
        require(type(record["matched"]) is int and record["matched"] == len(shared), f"{key}: wrong shared count")
        for delay, results, values in zip((250, 1000), (fast, slow), record["delays"], strict=True):
            require(type(values["delay"]) is int and values["delay"] == delay, f"{key}: unexpected delay")
            totals = Counter()
            for stamp in shared:
                old, new, switched = results[stamp]
                totals["currentTotal"] += old
                totals["awareTotal"] += new
                totals["currentLosses"] += old < 0
                totals["awareLosses"] += new < 0
                totals["overrides"] += switched
            check_metrics((key, delay), totals, values, TOTALS + ["currentLosses", "awareLosses", "overrides"])
    require(not pending, f"missing delay cohorts {pending}")


def check_run(rows, report):
    cells = defaultdict(Counter)
    switches = defaultdict(list)
    pairs = {250: [], 1000: []}
    decisions = defaultdict(dict)
    complete = defaultdict(dict)
    dates = defaultdict(set)
    counts = Counter()
    require(rows.fieldnames and sorted(rows.fieldnames) == sorted(HEADER), "unexpected CSV columns")
    for row in rows:
        try:
            require(None not in row and None not in row.values(), "wrong field count")
            asset, stamp = row["asset"], int(row["asOf"])
            key = scenario(row)
            require(asset in ASSETS and key in GRID, "unknown asset or scenario")
            require(10**12 <= stamp < 10**13, "expected epoch milliseconds")
            dates[asset].add(stamp)
            group = decisions[asset, stamp]
            require(key not in group, "duplicate scenario in decision")
            qty = optional(row["quantity"])
            require(qty is not None and qty > 0, "invalid quantity")
            plan, outcome = check_observation(row, cells[asset, key], switches[asset, key], pairs[key[0]], stamp, qty)
            group[key] = (qty, plan)
            if outcome is not None:
                complete[(asset, *key[1:]), key[0]][stamp] = outcome
            counts[asset] += 1
        except (KeyError, ValueError, InvalidOperation) as e:
            raise ValueError(f"CSV line {rows.line_num}: {e}") from e
    for (asset, stamp), group in decisions.items():
        tag = f"{asset} {utc(stamp)}"
        require(group.keys() == GRID, f"{tag}: missing scenarios {GRID - group.keys()}")
        for side, usd, profile in product(("buy", "sell"), (10000, 50000), ("entry", "active")):
            a, b = (group[d, side, usd, profile] for d in (250, 1000))
            require(a == b, f"{tag} {side} {usd} {profile}: quote changed across delays")
            require(a[0] == group[250, "buy", usd, "entry"][0], f"{tag}: quantity changed with side or fees")
        small, large = (group[250, "buy", usd, "entry"][0] for usd in (10000, 50000))
        # Both quantities use the same midpoint and round separately to eight places.
        require(abs(large - 5 * small) <= Decimal("0.00000003"), f"{tag}: inconsistent USD buckets")

    require(len(decisions) == report["decisions"], "wrong total decisions")
    require(sum(counts.values()) == report["csvRows"] == 16 * len(decisions), "wrong CSV row count")
    summaries = {r["asset"]: r for r in report["assets"]}
    require(len(report["assets"]) == len(ASSETS) and set(summaries) == set(ASSETS), "asset list mismatch")
    for field, cutoff in (("startedAt", min), ("recordedAt", max)):
        bound = cutoff(millis(s[field]) for s in summaries.values())
        require(millis(report[field]) == bound, f"wrong global {field}")
    for asset in ASSETS:
        summary = summaries[asset]
        require(summary["decisions"] == len(dates[asset]), f"{asset}: wrong decision count")
        require(counts[asset] == 16 * summary["decisions"], f"{asset}: wrong row count")
        start, end = (millis(summary[field]) for field in ("startedAt", "recordedAt"))
        require(start <= end, f"{asset}: reversed recording window")
        require(all(start <= stamp <= end for stamp in dates[asset]), f"{asset}: outside recording window")
    pending = set(product(ASSETS, GRID))
    for record in report["scenarios"]:
        require(type(record["delay"]) is int and type(record["usd"]) is int, "invalid scenario identifiers")
        key = (record["asset"], scenario(record))
        require(key in pending, f"unexpected or duplicate cell {key}")
        pending.remove(key)
        cell = cells[key]
        check_metrics(key, cell, record, COUNTS + TOTALS)
        expected_switches = sorted(switches[key], key=lambda item: item[0])
        # JSON booleans compare equal to Python 0 and 1, but are never valid switch fields.
        require(
            record["switches"] == expected_switches
            and not any(isinstance(v, bool) for switch in record["switches"] for v in switch),
            f"{key}: incorrect switch history",
        )
    require(not pending, f"missing cells {pending}")
    check_tails(report["tails"], pairs)
    check_common_delays(report["commonDelays"], complete)
    return cells, dates


def totals(cells, keys=GRID):
    # Counter addition drops negative values. USD totals must keep their sign.
    total = Counter()
    for asset, key in product(ASSETS, keys):
        total.update(cells[asset, key])
    return total


def print_comparison(cells):
    total = totals(cells)
    matched = total["matched"]
    print(f"  {matched:,} complete pairs, {total['n'] - matched:,} excluded from savings")
    if not matched:
        return
    change = (total["awareTotal"] - total["currentTotal"]) / matched
    print(
        f"  Worse than the best single venue at quote time on {total['currentLosses']:,} orders (quote only) "
        f"and {total['awareLosses']:,} (latency aware)"
    )
    print(f"  {total['avoided']:,} losses avoided, {total['missed']:,} gains missed")
    print(f"  Change in mean savings per complete pair {change * 100:+.3f} US cents")


def display(cells, dates):
    print("asset decisions all_delta_usd active_buy_10000_1000ms_delta_usd first_utc last_utc")
    for asset in ASSETS:
        deltas = {k: cells[asset, k]["awareTotal"] - cells[asset, k]["currentTotal"] for k in GRID}
        stamps = dates[asset]
        print(
            asset,
            len(stamps),
            f"{sum(deltas.values()):+.8f}",
            f"{deltas[DEFAULT]:+.8f}",
            utc(min(stamps)) if stamps else "-",
            utc(max(stamps)) if stamps else "-",
        )
    for title, keys in [("All 16 scenarios", GRID), ("Active 1000ms buy $10000", [DEFAULT])]:
        total = totals(cells, keys)
        print(title, " ".join(f"{field}={total[field]}" for field in COUNTS))
        for field in TOTALS + ["delta"]:
            value = total[field] if field != "delta" else total["awareTotal"] - total["currentTotal"]
            mean = f"{value / total['matched']:.10f}" if total["matched"] else "n/a"
            print(f"  {field} USD={value:.8f} mean_per_matched={mean}")
    print("Rows from the same decision share books. Combined deltas are descriptive simulation sums.")


def unique(pairs):
    data = dict(pairs)
    require(len(data) == len(pairs), "duplicate JSON key")
    return data


def verify_bundle(module: Path, archive: Path):
    data = module.read_text(encoding="utf-8").strip()
    require(data.startswith("export default "), "expected a default JSON export")
    report = json.loads(
        data.removeprefix("export default ").removesuffix(";"), object_pairs_hook=unique, parse_float=Decimal
    )
    with gzip.open(archive, "rb") as stream:
        digest = hashlib.file_digest(stream, "sha256").hexdigest()
        require(digest == report["csvSha256"], "uncompressed CSV SHA-256 mismatch")
        stream.seek(0)
        with io.TextIOWrapper(stream, encoding="utf-8", newline="") as text:
            cells, dates = check_run(csv.DictReader(text, strict=True), report)
    return report, cells, dates


def verify(web: Path):
    return verify_bundle(web / "policy-data.mjs", web / "policy-study.csv.gz")


def verify_repeat(web: Path):
    original = verify(web)
    repeat = verify_bundle(web / "policy-repeat.mjs", web / "policy-repeat.csv.gz")
    for label, (_, cells, _) in (("original", original), ("repeat", repeat)):
        # The packer can emit empty cells for a market with no eligible decisions.
        require(all(cell["n"] > 0 for cell in cells.values()), f"{label}: missing scenario observations")
    require(
        millis(repeat[0]["startedAt"]) > millis(original[0]["recordedAt"]),
        "repeat window must start strictly after the original window ends",
    )
    return original, repeat


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("web", type=Path, nargs="?", default=Path("web"))
    parser.add_argument("--repeat", action="store_true", help="verify both recordings and their chronological order")
    args = parser.parse_args()
    try:
        if args.repeat:
            for label, (report, cells, _) in zip(("Original", "Repeat"), verify_repeat(args.web), strict=True):
                print(
                    f"{label}: verified {report['csvRows']} rows, {report['decisions']} decisions, "
                    f"{len(cells)} cells, {report['startedAt']} to {report['recordedAt']}"
                )
                print(f"Uncompressed CSV SHA-256 {report['csvSha256']}")
                print_comparison(cells)
            print("Scenarios within a decision share books. These are simulated fills.")
            return
        report, cells, dates = verify(args.web)
    except (OSError, EOFError, KeyError, TypeError, ValueError, ArithmeticError, csv.Error) as error:
        parser.error(str(error))
    print(f"Verified {report['csvRows']} rows, {report['decisions']} decisions, {len(cells)} cells")
    print(f"Uncompressed CSV SHA-256 {report['csvSha256']}")
    common = report["commonDelays"]
    print(f"Verified {len(common)} delay cohorts, {sum(c['matched'] for c in common)} orders complete at both delays")
    display(cells, dates)


if __name__ == "__main__":
    main()
