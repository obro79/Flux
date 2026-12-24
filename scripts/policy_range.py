"""How far could chance alone move the results of the two routing runs?

    python3 -m scripts.policy_range

Orders close together in time are related: 16 share each snapshot, and a switch is
often followed by another one a second later. So this does not draw single orders. It
draws whole blocks of 30 seconds, with replacement and within each market, and prints
the middle 95% of 4,000 draws. Each draw takes one block fewer than the market has.
With as many as it has, six blocks would show too little spread, by a factor of
sqrt(5/6). The range is about these markets and minutes, not others.
"""

import csv
import gzip
import random
from collections import defaultdict
from pathlib import Path

WEB = Path(__file__).resolve().parent.parent / "web"
SECONDS, DRAWS = 30, 4_000


def blocks(path):
    """For each market, a list of (orders, change in savings, change in losses), one for each block."""
    with gzip.open(path, "rt") as file:
        rows = [r for r in csv.DictReader(file) if r["currentSavings"] and r["awareSavings"]]
    start = {}
    for r in rows:
        start[r["asset"]] = min(int(r["asOf"]), start.get(r["asset"], int(r["asOf"])))
    markets = defaultdict(lambda: defaultdict(lambda: [0, 0.0, 0]))
    for r in rows:
        old, new = float(r["currentSavings"]), float(r["awareSavings"])
        at = (int(r["asOf"]) - start[r["asset"]]) // (SECONDS * 1000)
        block = markets[r["asset"]][at]
        block[0] += 1
        block[1] += new - old
        block[2] += (new < 0) - (old < 0)
    return [list(market.values()) for market in markets.values()]


def middle(values):
    values = sorted(values)
    return values[int(0.025 * len(values))], values[int(0.975 * len(values))]


def main():
    random.seed(1)
    for name in ("policy-study.csv.gz", "policy-repeat.csv.gz"):
        markets = blocks(WEB / name)
        cents, losses = [], []
        for _ in range(DRAWS):
            drawn = [b for market in markets for b in random.choices(market, k=len(market) - 1)]
            orders = sum(b[0] for b in drawn)
            cents.append(100 * sum(b[1] for b in drawn) / orders)
            losses.append(1000 * sum(b[2] for b in drawn) / orders)
        seen = [b for market in markets for b in market]
        orders = sum(b[0] for b in seen)
        print(f"{name}: {orders:,} orders in {len(seen)} blocks")
        for what, column, scale, draws in (
            ("cents per order", 1, 100, cents),
            ("losses per 1,000 orders", 2, 1000, losses),
        ):
            low, high = middle(draws)
            print(
                f"  {what}: {scale * sum(b[column] for b in seen) / orders:+.2f}, 95% range {low:+.2f} to {high:+.2f}"
            )


if __name__ == "__main__":
    main()
