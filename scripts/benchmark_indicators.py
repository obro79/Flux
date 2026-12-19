"""Compare the previous rescan SMA and adaptive SMA on identical prices."""

import argparse
import json
import math
import platform
import random
import statistics
from collections import deque
from time import perf_counter_ns

from services.consumer.indicators import IndicatorSet, RunningSMA


class RescanSMA:
    def __init__(self, window_size):
        self.window = deque(maxlen=window_size)

    def add(self, price):
        self.window.append(price)
        return sum(self.window) / len(self.window)


def ns_per_update(indicator, prices):
    start = perf_counter_ns()
    for price in prices:
        indicator.add(price)
    return (perf_counter_ns() - start) / len(prices)


def benchmark(events, runs, seed):
    rng = random.Random(seed)
    prices = [rng.uniform(50000, 60000) for _ in range(events)]
    comparisons = []
    for window in (5, 50, 500, 2000):
        old = RescanSMA(window)
        new = RunningSMA(window)
        for index, price in enumerate(prices):
            if not math.isclose(old.add(price), new.add(price), rel_tol=1e-12):
                raise ValueError(f"SMA mismatch at {index} for window {window}")
        times = {RescanSMA: [], RunningSMA: []}
        for run in range(runs):
            for cls in reversed(times) if run % 2 else times:
                times[cls].append(ns_per_update(cls(window), prices))
        baseline, rolling = map(statistics.median, times.values())
        comparisons.append(
            {
                "window": window,
                "rescan_median_ns": baseline,
                "adaptive_median_ns": rolling,
                "rescan_over_adaptive": baseline / rolling,
            }
        )
    full = [ns_per_update(IndicatorSet(), prices) for _ in range(runs)]
    return {
        "platform": platform.platform(),
        "python": platform.python_version(),
        "events": events,
        "runs": runs,
        "seed": seed,
        "sma": comparisons,
        "indicator_set_median_ns": statistics.median(full),
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--events", type=int, default=100_000)
    parser.add_argument("--runs", type=int, default=5)
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()
    if args.events < 1 or args.runs < 1:
        parser.error("--events and --runs must be positive")
    print(json.dumps(benchmark(args.events, args.runs, args.seed), indent=2))
