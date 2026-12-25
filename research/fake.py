"""Made-up quotes with a known answer.

One hidden price moves as a random walk. Each venue sees it `delay_ms` late, at its own random moments, with its own
spread, tick and noise. What it shows then travels `path_ms` to us, and is stamped with the venue's own clock, which is
wrong by `clock_ms`. So the true answers are known: by receive time a venue is late by delay + path, by its own clock by
delay + clock error.

`python -m research.fake --seeds 200` runs the whole comparison on many such tables and counts how often it is right.
"""

import argparse
import multiprocessing
from concurrent.futures import ProcessPoolExecutor
from dataclasses import dataclass, replace
from functools import partial
from typing import NamedTuple

import numpy as np
import polars as pl

from research.leadlag import MS, Pair, compare

START_NS = 1_700_000_000 * 1_000_000_000
STEP_NS = 1_000_000  # the hidden price moves once a millisecond


@dataclass(frozen=True)
class Venue:
    name: str
    delay_ms: float = 0.0  # how late this exchange itself moves
    path_ms: float = 20.0  # how long its messages travel to us
    jitter_ms: float = 4.0  # spread of the travel time around path_ms
    clock_ms: float | None = 0.0  # error of its clock. None: it sends no time
    per_second: float = 5.0  # how often it looks at the hidden price
    spread_bps: float = 1.0
    tick: float = 0.01
    noise_bps: float = 0.2
    requote_bps: float = 0.0  # it keeps its old quote until its price is off by this much
    gap_at: float | None = None  # seconds after the start at which we lose it for 20 seconds


def true_delay_ms(x: Venue, y: Venue, clock: str = "t_ns") -> float:
    """How far y is behind x, in ms, by the time we received the quotes or by the exchanges' own time."""
    if clock == "t_ns":
        return (y.delay_ms + y.path_ms) - (x.delay_ms + x.path_ms)
    return (y.delay_ms + y.clock_ms) - (x.delay_ms + x.clock_ms)


@dataclass(frozen=True)
class Price:
    """The hidden price. Real volatility is not constant, so each second can get its own (tails) and jumps."""

    start: float = 60_000.0
    bps_per_root_second: float = 1.0  # about 56% a year
    tails: float | None = None  # degrees of freedom of a Student t for the move of each second
    jumps_per_minute: float = 0.0
    jump_bps: float = 15.0

    def path(self, seconds: int, rng: np.random.Generator) -> np.ndarray:
        """The log price at every millisecond."""
        steps_per_second = 1_000_000_000 // STEP_NS
        step = rng.standard_normal((seconds, steps_per_second)) * self.bps_per_root_second / steps_per_second**0.5
        if self.tails:  # a normal with a random chi-square variance is a Student t
            step *= np.sqrt(self.tails / rng.chisquare(self.tails, size=(seconds, 1)))
        step = step.ravel()
        jumps = rng.integers(0, len(step), rng.poisson(self.jumps_per_minute * seconds / 60))
        np.add.at(step, jumps, rng.normal(0, self.jump_bps, len(jumps)))
        return np.log(self.start) + np.cumsum(step) / 1e4


def venue_quotes(venue: Venue, log_price: np.ndarray, asset: str, rng: np.random.Generator) -> pl.DataFrame:
    """What we would have recorded from one venue: a row for each change of its best bid or ask."""
    if not 0 <= venue.delay_ms <= 1000:
        raise ValueError("delay_ms must be from 0 to 1000: the first second of the hidden price is kept for it")
    span = len(log_price) * STEP_NS
    looks = np.sort(rng.integers(1_000_000_000, span, rng.poisson(venue.per_second * span / 1e9)))
    seen = log_price[(looks - round(venue.delay_ms * 1e6)) // STEP_NS]
    seen = seen + rng.normal(0, venue.noise_bps / 1e4, len(looks))
    if venue.requote_bps:
        kept, shown = [], -np.inf
        for i, price in enumerate(seen.tolist()):
            if abs(price - shown) >= venue.requote_bps / 1e4:
                kept.append(i)
                shown = price
        looks, seen = looks[kept], seen[kept]
    middle = np.exp(seen)
    half = middle * venue.spread_bps / 2e4
    bid = np.floor((middle - half) / venue.tick) * venue.tick
    ask = np.ceil((middle + half) / venue.tick) * venue.tick

    travel = (venue.path_ms + venue.jitter_ms * (rng.random(len(looks)) - 0.5)) * 1e6
    received = np.maximum.accumulate(looks + travel.astype(np.int64))  # one connection never swaps messages
    sent = None if venue.clock_ms is None else START_NS + looks + round(venue.clock_ms * 1e6)
    rows = pl.DataFrame(
        {
            "t_ns": START_NS + received,
            "sent_ns": sent,
            "asset": asset,
            "venue": venue.name,
            "bid": bid,
            "ask": ask,
            "bid_qty": rng.lognormal(0, 1, len(looks)),
            "ask_qty": rng.lognormal(0, 1, len(looks)),
        },
        schema_overrides={"sent_ns": pl.Int64},
    )
    changed = pl.col("bid").ne_missing(pl.col("bid").shift()) | pl.col("ask").ne_missing(pl.col("ask").shift())
    rows = rows.filter(changed)
    if venue.gap_at is None:
        return rows
    lost = START_NS + round(venue.gap_at * 1e9)
    gap = pl.DataFrame({"t_ns": [lost], "asset": [asset], "venue": [venue.name]})
    before = rows.filter(pl.col("t_ns") < lost)
    after = rows.filter(pl.col("t_ns") > lost + 20_000_000_000)
    return pl.concat([before, gap, after], how="diagonal")


PLAIN = Price()


def quotes(venues: list[Venue], seconds: int, seed: int, asset: str = "FAKE-BTC", price: Price = PLAIN) -> pl.DataFrame:
    """The quotes table of one asset at several venues. The same seed always gives the same table."""
    rng = np.random.default_rng(seed)
    log_price = price.path(seconds, rng)
    return pl.concat([venue_quotes(venue, log_price, asset, rng) for venue in venues]).sort("t_ns", maintain_order=True)


EVEN = [Venue(name, clock_ms=None) for name in ("bitstamp", "coinbase", "kraken")]  # one clock is enough here
UNEVEN = [replace(venue, per_second=rate) for venue, rate in zip(EVEN, (1.0, 20.0, 5.0), strict=True)]
WILD = Price(tails=3, jumps_per_minute=1)
MARKETS = {
    "same message rates": (EVEN, PLAIN),
    "rates 1, 5 and 20 a second": (UNEVEN, PLAIN),
    "fat tails": (UNEVEN, Price(tails=3)),
    "a jump each minute": (UNEVEN, Price(jumps_per_minute=1)),
    "tails and jumps": (UNEVEN, WILD),
    "one tick of 3 bps": ([*UNEVEN[:2], replace(UNEVEN[2], tick=20.0)], PLAIN),
    "one requotes after 0.5 bps": ([*UNEVEN[:2], replace(UNEVEN[2], per_second=100.0, requote_bps=0.5)], PLAIN),
    "one requotes after 1 bps": ([*UNEVEN[:2], replace(UNEVEN[2], per_second=100.0, requote_bps=1.0)], PLAIN),
}


class Score(NamedTuple):
    """One comparison held against the truth."""

    judged: bool
    covered: bool = False  # the true delay lies in the range
    right: bool = False  # a lead was claimed, and that venue does lead
    wrong: bool = False  # a lead was claimed, but there is none or it is the other way round
    width_ms: float = 0.0


def score(pair: Pair, true_ms: float) -> Score:
    if pair.received is None:
        return Score(judged=False)
    low, high = pair.received.low / MS, pair.received.high / MS
    claimed = pair.seen_first
    return Score(True, low <= true_ms <= high, claimed and true_ms > 0, claimed and true_ms <= 0, high - low)


def try_seed(market: str, with_lead: bool, seconds: int, seed: int) -> list[Score]:
    """Make one table of three venues, compare its three pairs and score them."""
    venues, price = MARKETS[market]
    if with_lead:  # each venue gets its own delay, up to 150 ms and not on the grid that is searched
        delays = np.random.default_rng([seed, 1]).uniform(0, 150, len(venues))
        venues = [replace(venue, delay_ms=delay) for venue, delay in zip(venues, delays, strict=True)]
    by_name = {venue.name: venue for venue in venues}
    pairs = compare(quotes(venues, seconds, seed, price=price), seed)
    return [score(pair, true_delay_ms(by_name[pair.leader], by_name[pair.follower])) for pair in pairs]


def main() -> None:
    parser = argparse.ArgumentParser(description="How often is the method right when the answer is known?")
    parser.add_argument("--seeds", type=int, default=200)
    parser.add_argument("--first-seed", type=int, default=0)
    parser.add_argument("--minutes", type=int, default=30)
    args = parser.parse_args()
    seeds = range(args.first_seed, args.first_seed + args.seeds)
    print(f"{args.seeds} seeds of {args.minutes} minutes, 3 pairs each. The last three columns count claimed leads.")
    header = f"{'market':28}{'lead':6}{'judged':>8}{'truth in range':>16}{'width, ms':>11}"
    print(header + f"{'right':>8}{'wrong':>8}{'seeds with a wrong one':>24}")
    # "spawn", because polars has threads and a forked copy of them can hang
    with ProcessPoolExecutor(mp_context=multiprocessing.get_context("spawn")) as pool:
        for market in MARKETS:
            for with_lead in (True, False):
                work = partial(try_seed, market, with_lead, args.minutes * 60)
                table = np.array(list(pool.map(work, seeds, chunksize=5)), dtype=float)
                judged, covered, right, wrong, width = np.moveaxis(table, 2, 0)
                line = f"{market:28}{'yes' if with_lead else 'none':6}{judged.mean():8.1%}"
                if judged.any():
                    line += f"{covered.sum() / judged.sum():16.1%}{np.median(width[judged > 0]):11.0f}"
                    line += f"{right.sum() / judged.sum():8.1%}{wrong.sum() / judged.sum():8.1%}"
                    line += f"{wrong.any(axis=1).mean():24.1%}"
                print(line, flush=True)


if __name__ == "__main__":
    main()
