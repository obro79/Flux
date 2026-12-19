"""Verify each output, then time the complete ten-indicator update with both backends."""

import argparse
import json
import math
import random
from statistics import median

from scripts.benchmark import machine
from scripts.benchmark_indicators import ns_per_update
from services.consumer.indicators import DefaultMoments, IndicatorSet, RollingMoments


def verify(prices: list[float]) -> None:
    reference = IndicatorSet(moments_factory=RollingMoments)
    native = IndicatorSet(moments_factory=DefaultMoments)
    for index, price in enumerate(prices):
        expected, actual = reference.add(price), native.add(price)
        for name, target in expected.items():
            value = actual[name]
            if value is None and target is None:
                continue
            if value is None or target is None or not math.isclose(value, target, rel_tol=1e-12, abs_tol=1e-14):
                raise ValueError(f"Trade {index}, {name}: {value} != {target}")


def benchmark(events: int, runs: int, seed: int) -> dict:
    if DefaultMoments is RollingMoments:
        raise RuntimeError("Run with uv run --with ./native python -m scripts.benchmark_native")
    rng = random.Random(seed)
    prices = [rng.uniform(50_000, 60_000) for _ in range(events)]
    verify(prices)

    timings = {"python": [], "rust": []}
    factories = {"python": RollingMoments, "rust": DefaultMoments}
    for run in range(runs):
        for name in reversed(factories) if run % 2 else factories:
            indicators = IndicatorSet(moments_factory=factories[name])
            timings[name].append(ns_per_update(indicators, prices))

    medians = {name: median(samples) for name, samples in timings.items()}
    return {
        "machine": machine(),
        "verified_trades": events,
        "seed": seed,
        "runs": runs,
        "ns_per_update": timings,
        "median_ns": medians,
        "speedup": medians["python"] / medians["rust"],
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--events", type=int, default=100_000)
    parser.add_argument("--runs", type=int, default=7)
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()
    if args.events < 1 or args.runs < 1:
        parser.error("--events and --runs must be positive")
    print(json.dumps(benchmark(args.events, args.runs, args.seed), indent=2))
