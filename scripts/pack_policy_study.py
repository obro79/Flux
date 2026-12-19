"""Validate a completed multi-asset policy study and package its public report."""

import argparse
import csv
import gzip
import hashlib
import json
import math
from datetime import datetime
from decimal import Decimal
from itertools import product
from pathlib import Path
from shutil import copyfileobj
from tempfile import TemporaryDirectory

ASSETS = "BTC ETH SOL XRP DOGE ADA LINK AVAX LTC SUI XLM DOT".split()
VENUES = ("coinbase", "kraken", "bitstamp", "bitfinex")
CONFIGS = tuple(product((250, 1000), ("buy", "sell"), (10000, 50000), ("entry", "active")))
FIELDS = (
    "asset asOf side usd quantity delay profile baseline legs quote riskUsd samples attempts choice reason "
    "status currentFull singleFull awareFull currentSavings awareSavings"
).split()
METRICS = (
    "n matched overrides matchedOverrides cold currentFull awareFull currentTotal awareTotal "
    "currentLosses awareLosses avoided missed"
).split()
SWITCH_FIELDS = "asOf quote riskUsd baseline currentSavings quantity samples attempts status".split()
MODULE = "policy-data.mjs"
ARCHIVE = "policy-study.csv.gz"


def require(condition, message):
    if not condition:
        raise ValueError(message)


def unique(fields):
    result = dict(fields)
    require(len(result) == len(fields), "duplicate JSON key")
    return result


def millis(text):
    require(isinstance(text, str) and text.endswith("Z"), "expected UTC timestamp")
    return round(datetime.fromisoformat(text).timestamp() * 1000)


def integer(value):
    return type(value) is int and value >= 0


def metadata(summary):
    require(summary["final"] is True and set(summary["assets"]) == set(ASSETS), "expected all 12 final assets")
    assets, windows = [], {}
    for asset in ASSETS:
        data = summary["assets"][asset]
        require(data and data["final"] is True, f"unfinished asset {asset}")
        for key in ("decisions", "observations", "skips", "interrupted"):
            require(integer(data[key]), f"{asset} invalid {key}")
        require(data["observations"] == len(CONFIGS) * data["decisions"], f"{asset} observation count")
        start, end = millis(data["startedAt"]), millis(data["recordedAt"])
        require(start <= end, f"{asset} reversed timestamps")
        windows[asset] = start, end
        assets.append(
            {"asset": asset, **{k: data[k] for k in ("decisions", "startedAt", "recordedAt", "skips", "interrupted")}}
        )
    return assets, windows


def validate(row):
    require(isinstance(row, dict) and row.keys() == set(FIELDS), "unexpected observation fields")
    require(
        row["asset"] in ASSETS
        and all(integer(row[k]) for k in ("asOf", "delay", "usd", "legs", "samples", "attempts")),
        "invalid asset or count",
    )
    config = row["delay"], row["side"], row["usd"], row["profile"]
    require(config in CONFIGS, "invalid scenario")
    for key in ("quantity", "quote", "riskUsd", "currentSavings", "awareSavings"):
        value = row[key]
        require(value is None or (type(value) in (int, Decimal) and math.isfinite(value)), f"invalid {key}")
        if isinstance(value, Decimal):
            require(-350 <= value.as_tuple().exponent <= 308, f"invalid scale for {key}")
    require(row["quantity"] is not None and row["quantity"] > 0, "invalid quantity")
    require(all(type(row[k]) is bool for k in ("currentFull", "singleFull", "awareFull")), "invalid fill flag")
    baseline, quote, legs = row["baseline"], row["quote"], row["legs"]
    require(baseline in (*VENUES, None) and 1 <= legs <= 4, "invalid venue or legs")
    require((baseline is None) == (quote is None) and (quote is None or quote >= 0), "invalid quote")
    reason, risk = row["reason"], row["riskUsd"]
    samples, attempts = row["samples"], row["attempts"]
    require(samples <= attempts and (risk is None or risk >= 0), "invalid risk estimate")
    if baseline is None:
        require(reason in ("capacity", "partial") and not row["singleFull"], "invalid absent benchmark")
        require(reason != "partial" or not row["currentFull"], "partial plan filled")
    elif legs == 1:
        require(reason == "single" and quote == 0, "invalid single plan")
    else:
        supported = samples >= 16 and samples * 5 >= attempts * 3
        require(supported == (risk is not None), "risk sample coverage")
        expected = "cold" if risk is None else "risk" if quote <= risk else "edge"
        require(reason == expected, "inconsistent risk decision")
    require(risk is None or reason in ("risk", "edge"), "unexpected risk")
    if reason in ("partial", "capacity", "single"):
        require(attempts == 0, "unexpected risk history")
    override = reason == "risk"
    require(row["choice"] == ("single" if override else "keep"), "invalid choice")
    require(row["awareFull"] == (row["singleFull"] if override else row["currentFull"]), "invalid aware fill")
    status = row["status"]
    require(status in ("complete", "partial", "no-baseline", "unavailable"), "invalid status")
    require((status == "complete") == (row["currentFull"] and row["singleFull"]), "inconsistent completion")
    require((status == "no-baseline") == (baseline is None and row["currentFull"]), "inconsistent baseline status")
    current, aware = row["currentSavings"], row["awareSavings"]
    if status == "complete":
        require(current is not None and aware == (0 if override else current), "incorrect savings")
    else:
        require(current is aware is None, "unexpected savings")
    return config


def accumulate(totals, row):
    override = row["choice"] == "single"
    totals["n"] += 1
    totals["overrides"] += override
    if override:
        # Restore the original JavaScript numbers for the browser, including
        # unmatched switches whose counterfactual savings remain null.
        values = (row[field] for field in SWITCH_FIELDS)
        totals["switches"].append([float(v) if isinstance(v, Decimal) else v for v in values])
    totals["cold"] += row["reason"] == "cold"
    totals["currentFull"] += row["currentFull"]
    totals["awareFull"] += row["awareFull"]
    if row["status"] == "complete":
        current, aware = row["currentSavings"], row["awareSavings"]
        totals["matched"] += 1
        totals["matchedOverrides"] += override
        totals["currentTotal"] += current
        totals["awareTotal"] += aware
        totals["currentLosses"] += current < 0
        totals["awareLosses"] += aware < 0
        totals["avoided"] += aware > current
        totals["missed"] += aware < current


def common_delays(decisions):
    """Compare delays on a fixed cohort after validating every decision's full grid."""
    for asset, batches in decisions.items():
        for side, usd, profile in product(("buy", "sell"), (10000, 50000), ("entry", "active")):
            delays = [
                dict(delay=d, currentTotal=0, awareTotal=0, currentLosses=0, awareLosses=0, overrides=0)
                for d in (250, 1000)
            ]
            matched = 0
            for batch in batches.values():
                outcomes = [batch[d, side, usd, profile][1] for d in (250, 1000)]
                if None in outcomes:
                    continue
                matched += 1
                for record, (current, aware, override) in zip(delays, outcomes, strict=True):
                    record["currentTotal"] += current
                    record["awareTotal"] += aware
                    record["currentLosses"] += current < 0
                    record["awareLosses"] += aware < 0
                    record["overrides"] += override
            for record in delays:
                for field in ("currentTotal", "awareTotal"):
                    record[field] = float(record[field])
            yield dict(asset=asset, side=side, usd=usd, profile=profile, matched=matched, delays=delays)


def tail(delay, matched):
    """Average each strategy's own lowest 5% on the same matched observations."""
    n = (len(matched) + 19) // 20

    def worst_mean(index):
        if not n:
            return None
        lowest = sorted(pair[index] for pair in matched)[:n]
        return float(sum(lowest, Decimal(0)) / n)

    return dict(delay=delay, n=n, current=worst_mean(0), aware=worst_mean(1))


def cell(value):
    if type(value) is bool:
        return str(value).lower()
    return format(value, "f") if isinstance(value, Decimal) else value


def build(directory, csv_path):
    summary = json.loads((directory / "summary.json").read_text(), object_pairs_hook=unique)
    assets, windows = metadata(summary)
    totals = {(asset, *config): {**dict.fromkeys(METRICS, 0), "switches": []} for asset in ASSETS for config in CONFIGS}
    decisions = {asset: {} for asset in ASSETS}
    matched = {250: [], 1000: []}
    with (directory / "observations.ndjson").open() as stream, csv_path.open("w", newline="") as output:
        writer = csv.writer(output)
        writer.writerow(FIELDS)
        for line_no, line in enumerate(stream, 1):
            try:
                row = json.loads(line, parse_float=Decimal, object_pairs_hook=unique)
                config = validate(row)
                asset, time = row["asset"], row["asOf"]
                start, end = windows[asset]
                require(start <= time <= end, "decision outside recording window")
                batch = decisions[asset].setdefault(time, {})
                require(config not in batch, "duplicate observation")
                delay, side, usd, profile = config
                quote = tuple(row[k] for k in ("quantity", "baseline", "legs", "quote"))
                other = (1250 - delay, side, usd, profile)
                require(other not in batch or batch[other][0] == quote, "quote changed across horizons")
                outcome = None
                accumulate(totals[asset, *config], row)
                if row["status"] == "complete":
                    outcome = row["currentSavings"], row["awareSavings"], row["choice"] == "single"
                    matched[delay].append(outcome[:2])
                batch[config] = quote, outcome
                writer.writerow(cell(row[key]) for key in FIELDS)
            except ValueError as error:
                raise ValueError(f"observations.ndjson line {line_no}: {error}") from error
    for info in assets:
        asset = info["asset"]
        batches = decisions[asset]
        require(
            len(batches) == info["decisions"] and all(len(b) == 16 for b in batches.values()),
            f"{asset} incomplete cohorts",
        )
        for batch in batches.values():
            for usd in (10000, 50000):
                quantities = {quote[0] for k, (quote, _) in batch.items() if k[2] == usd}
                require(len(quantities) == 1, "quantity differs across sides or profiles")
    scenarios = []
    for (asset, delay, side, usd, profile), metrics in totals.items():
        metrics["switches"].sort(key=lambda switch: switch[0])
        for key in ("currentTotal", "awareTotal"):
            metrics[key] = float(metrics[key])
        scenarios.append(dict(asset=asset, delay=delay, side=side, usd=usd, profile=profile, **metrics))
    count = sum(a["decisions"] for a in assets)
    with csv_path.open("rb") as stream:
        digest = hashlib.file_digest(stream, "sha256").hexdigest()
    return dict(
        startedAt=min(assets, key=lambda a: windows[a["asset"]][0])["startedAt"],
        recordedAt=max(assets, key=lambda a: windows[a["asset"]][1])["recordedAt"],
        decisions=count,
        csvRows=count * len(CONFIGS),
        csvSha256=digest,
        assets=assets,
        scenarios=scenarios,
        commonDelays=list(common_delays(decisions)),
        tails=[tail(250, matched[250]), tail(1000, matched[1000]), tail(None, matched[250] + matched[1000])],
    )


def pack(directory: Path, output: Path) -> dict:
    require(directory.resolve() != output.resolve() and not output.is_symlink(), "unsafe output directory")
    for name in (ARCHIVE, MODULE):
        target = output / name
        require(not target.is_symlink() and (not target.exists() or target.is_file()), f"unsafe output {name}")
    with TemporaryDirectory() as scratch:
        csv_path = Path(scratch) / "policy-study.csv"
        report = build(directory, csv_path)
        payload = json.dumps(report, allow_nan=False, separators=(",", ":")).replace("<", "\\u003c")
        output.mkdir(parents=True, exist_ok=True)
        with TemporaryDirectory(dir=output) as staging:
            stage = Path(staging)
            (stage / MODULE).write_text(f"export default {payload};\n", encoding="ascii")
            with (
                (stage / ARCHIVE).open("wb") as stream,
                gzip.GzipFile(filename="", fileobj=stream, mode="wb", mtime=0) as dest,
            ):
                with csv_path.open("rb") as source:
                    copyfileobj(source, dest)
            for name in (ARCHIVE, MODULE):
                (stage / name).replace(output / name)
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    try:
        pack(args.directory, args.output)
    except (OSError, KeyError, TypeError, ValueError, OverflowError) as error:
        parser.error(str(error))


if __name__ == "__main__":
    main()
