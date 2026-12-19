"""Measure the local candle engine against an independent sort-and-reduce oracle."""

import argparse
import hashlib
import json
import math
import os
import platform
import random
import statistics
import subprocess
import sys
from collections import Counter, defaultdict
from datetime import UTC, datetime, timedelta
from pathlib import Path
from time import perf_counter_ns

from services.market_data.candles import CandleAggregator
from services.market_data.models import Trade

START = datetime(2025, 1, 1, tzinfo=UTC)
BATCH = 10_000
GRACE = timedelta(seconds=5)
FIELDS = ("open", "high", "low", "close", "volume", "vwap")


def workload(events, seed):
    rng = random.Random(seed)
    for offset in range(0, events, BATCH):
        minute = START + timedelta(minutes=offset // BATCH)
        trades = []
        for i in range(min(BATCH, events - offset)):
            if i % 50 == 49:
                trades.append(trades[-1])
                continue
            product, base = rng.choice((("BTC-USD", 90_000), ("ETH-USD", 3000), ("SOL-USD", 120)))
            trades.append(
                Trade(
                    exchange=rng.choice(("coinbase", "kraken")),
                    product_id=product,
                    trade_id=str(offset + i),
                    price=base + rng.randrange(-1000, 1001) / 100,
                    size=rng.randrange(1, 10001) / 10000,
                    side=rng.choice(("BUY", "SELL")),
                    time=minute + timedelta(milliseconds=rng.randrange(60000)),
                )
            )
        # Deliver the last 1% after the minute has been sealed.
        cut = len(trades) - len(trades) // 100
        yield minute, trades[:cut], trades[cut:]


def oracle(minute, arrivals, delayed):
    groups = defaultdict(list)
    seen = set()
    latest = {}
    statuses = []
    reordered = 0
    for trade in arrivals:
        market = trade.exchange, trade.product_id
        identity = (*market, trade.trade_id)
        if identity in seen:
            statuses.append("duplicate")
            continue
        seen.add(identity)
        statuses.append("accepted")
        if trade.time < latest.get(market, minute):
            reordered += 1
        else:
            latest[market] = trade.time
        groups[market].append(trade)
    statuses.extend(["late"] * len(delayed))

    expected = {}
    for market, trades in groups.items():
        trades.sort(key=lambda t: (t.time, t.trade_id))
        volume = math.fsum(t.size for t in trades)
        expected[(*market, minute)] = {
            "open": trades[0].price,
            "high": max(t.price for t in trades),
            "low": min(t.price for t in trades),
            "close": trades[-1].price,
            "volume": volume,
            "trades": len(trades),
            "vwap": math.fsum(t.price * t.size for t in trades) / volume,
        }
    return statuses, expected, reordered


def verify(expected, rows):
    remaining = expected.copy()
    for row in rows:
        key = row["exchange"], row["product_id"], row["timestamp"]
        if key not in remaining:
            raise ValueError(f"unexpected or repeated candle {key}")
        reference = remaining.pop(key)
        if type(row["trades"]) is not int or row["trades"] != reference["trades"]:
            raise ValueError(f"{key} trades: {row['trades']} != {reference['trades']}")
        for field in FIELDS:
            if not math.isclose(row[field], reference[field], rel_tol=1e-11, abs_tol=1e-12):
                raise ValueError(f"{key} {field}: {row[field]} != {reference[field]}")
    if remaining:
        raise ValueError(f"missing candles {list(remaining)}")


def machine():
    cpu = platform.processor() or platform.machine()
    if sys.platform == "darwin":
        info = subprocess.run(["/usr/sbin/sysctl", "-n", "machdep.cpu.brand_string"], text=True, capture_output=True)
        if info.returncode == 0:
            cpu = info.stdout.strip()
    elif sys.platform == "linux" and Path("/proc/cpuinfo").exists():
        for line in Path("/proc/cpuinfo").read_text().splitlines():
            if line.startswith("model name"):
                cpu = line.partition(":")[2].strip()
                break
    return dict(os=platform.platform(), python=platform.python_version(), cpu=cpu, logical_cpus=os.cpu_count())


def benchmark(events, runs, seed):
    engines = [CandleAggregator(grace_period=GRACE) for _ in range(runs)]
    probe = CandleAggregator(grace_period=GRACE)
    elapsed = [0] * runs
    samples = []
    counts = Counter()
    digest = hashlib.sha256()
    reordered = candles = 0
    for minute, arrivals, delayed in workload(events, seed):
        now = minute + timedelta(minutes=1) + GRACE
        statuses, expected, inversions = oracle(minute, arrivals, delayed)
        counts.update(statuses)
        reordered += inversions
        candles += len(expected)
        for key, values in sorted(expected.items()):
            digest.update(json.dumps([*key[:2], minute.isoformat(), values], sort_keys=True).encode() + b"\n")

        for index, engine in enumerate(engines):
            start = perf_counter_ns()
            actual = [engine.add_trade(t) for t in arrivals]
            rows = engine.flush_ready(now)
            actual.extend(engine.add_trade(t) for t in delayed)
            elapsed[index] += perf_counter_ns() - start
            if actual != statuses:
                pos = next(i for i, (a, b) in enumerate(zip(actual, statuses, strict=True)) if a != b)
                raise ValueError(f"{minute} event {pos}: {actual[pos]} != {statuses[pos]}")
            verify(expected, rows)

        # Separate pass so per-call timer overhead does not inflate throughput times.
        for group in (arrivals, delayed):
            for i, trade in enumerate(group):
                if i % 101 == 0:
                    start = perf_counter_ns()
                    probe.add_trade(trade)
                    samples.append(perf_counter_ns() - start)
                else:
                    probe.add_trade(trade)
            if group is arrivals:
                probe.flush_ready(now)

    for index, engine in enumerate(engines):
        start = perf_counter_ns()
        tail = engine.flush_all()
        elapsed[index] += perf_counter_ns() - start
        verify({}, tail)
    rates = [events * 1e9 / ns for ns in elapsed]
    samples.sort()
    return {
        "machine": machine(),
        "events": events,
        "seed": seed,
        "runs": runs,
        "counts": dict(counts),
        "out_of_order_accepted": reordered,
        "candles_verified_per_run": candles,
        "oracle_sha256": digest.hexdigest(),
        "seconds": [ns / 1e9 for ns in elapsed],
        "events_per_second": rates,
        "median_events_per_second": statistics.median(rates),
        "latency_samples": len(samples),
        "add_trade_us": {f"p{p}": samples[math.ceil(p * len(samples) / 100) - 1] / 1000 for p in (50, 95, 99)},
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--events", type=int, default=100_000)
    parser.add_argument("--runs", type=int, default=3)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--json", action="store_true")
    args = parser.parse_args()
    if args.events < 1 or args.runs < 1:
        parser.error("--events and --runs must be positive")
    report = benchmark(args.events, args.runs, args.seed)
    if args.json:
        print(json.dumps(report, indent=2))
    else:
        for name, value in report.items():
            print(f"{name}: {value}")


if __name__ == "__main__":
    main()
