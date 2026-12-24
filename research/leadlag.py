"""Which of two price series moves first, and by how long?

The problem. Two exchanges quote the same coin, but their quotes change at different moments. Putting both on
a common clock (say, one price a second) throws most of the data away and makes the slower one look late. Hayashi and
Yoshida (2005) avoid the common clock. Take every move of X and every move of Y, each with the stretch of time it
happened in. Multiply the two moves if their stretches overlap, and add all the products up. That sum estimates the
covariance, because the price changes of two stretches that share no time have nothing in common.

A worked example. X is seen at 0, 1 and 4 seconds, Y at 0, 2 and 5 seconds:

    X:  +2 over (0, 1]     -1 over (1, 4]
    Y:  +2 over (0, 2]     -1 over (2, 5]

    As they are: (0,1] meets (0,2]: +4.   (1,4] meets (0,2]: -2.   (1,4] meets (2,5]: +1.   Sum 3.
    Y one second earlier, so (-1,1] and (1,4]: +4 and +1, and nothing else overlaps.         Sum 5.
    Y two seconds earlier, so (-2,0] and (0,3]: -2 and +1.                                   Sum -1.

The sum is largest when Y is moved one second earlier, so Y follows X by one second. Dividing by the square root of
(sum of squared X moves) * (sum of squared Y moves) = 5 turns it into a correlation: 0.6, 1.0 and -0.2.

That is the estimator of Hoffmann, Rosenbaum and Yoshida (2013): try many delays, keep the one with the largest sum.
A delay is always "how long Y is behind X". Positive means X leads, negative means Y leads.

What it assumes. The moments at which a price is seen must not depend on the price. Quotes break this, because a row is
written when the price changes. With a fine tick that is harmless. With a coarse one it makes the coarse market look
early, so `compare` refuses to judge such pairs. And a quote that stays silent counts as "not seen", not as "unchanged",
so a market that is late only because it updates seldom is not called late.
"""

from itertools import combinations
from typing import NamedTuple

import numpy as np
import polars as pl

MS = 1_000_000  # nanoseconds
SECOND = 1000 * MS

# Fixed before any real data was looked at. Changing them after seeing a result would make its p-values worthless.
DELAYS = np.arange(-500, 501, 10) * MS
BLOCK = 30 * SECOND  # the unit of the bootstrap: far longer than any delay, short enough to have many
DRAWS = 2000
FIRST_SHARE = 0.6  # of the time: choose the delay here, judge it on the rest
LEVEL = 0.05
FEWEST_BLOCKS = 20  # in the last part. With fewer, a bootstrap says little
COARSEST_TICK = 0.5  # of a typical one-second move of the price that both markets share


class Moves(NamedTuple):
    """Changes of the log mid price. Move i happened somewhere in (start[i], end[i]]. Sorted, never overlapping."""

    start: np.ndarray
    end: np.ndarray
    size: np.ndarray


def moves(quotes: pl.DataFrame, clock: str = "t_ns") -> Moves:
    """The moves of one market by one clock, `t_ns` (received) or `sent_ns` (the exchange's own). None spans a gap."""
    gap = pl.col("bid").is_null() | pl.col("ask").is_null()
    rows = (
        quotes.select(time=clock, mid=(pl.col("bid") + pl.col("ask")) / 2, run=gap.cum_sum())
        .drop_nulls()
        .sort("time", maintain_order=True)  # the exchange's own clock can step back
        .unique("time", keep="last", maintain_order=True)  # several changes at one instant: only the last one stands
    )
    time, price, run = rows["time"].to_numpy(), np.log(rows["mid"].to_numpy()), rows["run"].to_numpy()
    joined = run[1:] == run[:-1]  # false where a gap lies between two rows
    return Moves(time[:-1][joined], time[1:][joined], np.diff(price)[joined])


def products(x: Moves, y: Moves, delay: int) -> np.ndarray:
    """For each move of X: its size times the sum of all moves of Y that overlap it, with Y taken `delay` ns earlier.

    The moves of Y that overlap (a, b] are neighbours: they begin with the first one ending after a and stop before
    the first one starting at b or later. A running total of Y therefore gives their sum with one subtraction.
    """
    total = np.concatenate([[0.0], np.cumsum(y.size)])
    first = np.searchsorted(y.end, x.start + delay, side="right")
    stop = np.searchsorted(y.start, x.end + delay, side="left")
    return x.size * (total[stop] - total[first])


def covariance_by_block(x: Moves, y: Moves, delays: np.ndarray, edges: np.ndarray) -> np.ndarray:
    """The Hayashi-Yoshida sum, one row for each block of time and one column for each delay.

    A product belongs to the block in which the move of X began. Adding up the rows gives the ordinary sum.
    """
    block = np.searchsorted(edges, x.start, side="right") - 1
    columns = [np.bincount(block, products(x, y, delay), minlength=len(edges) - 1) for delay in delays]
    return np.stack(columns, axis=1)


def best_delay(covariance: np.ndarray, delays: np.ndarray) -> np.ndarray:
    """The delay with the largest sum, for each row. Of several equally good ones, the one nearest to zero."""
    top = covariance.max(axis=-1, keepdims=True)
    tied = covariance >= top - 1e-9 * np.abs(top)
    return delays[np.where(tied, np.abs(delays), np.inf).argmin(axis=-1)]


def resample_counts(blocks: int, draws: int, rng: np.random.Generator) -> np.ndarray:
    """How often each block is used in each bootstrap draw: `blocks` picks with replacement, one row per draw."""
    return rng.multinomial(blocks, np.full(blocks, 1 / blocks), size=draws)


def chance_not_positive(totals: np.ndarray) -> float:
    """One-sided bootstrap p-value: the share of draws in which the total is not above zero. Never exactly zero."""
    return (1 + np.count_nonzero(totals <= 0)) / (1 + len(totals))


def holm(p_values: list[float]) -> list[float]:
    """Holm's correction for testing many things: with it, the chance of even one false find stays below the level.

    The smallest of m p-values is multiplied by m, the next by m - 1 and so on, and no result may be smaller than the
    one before it.
    """
    corrected, worst = [0.0] * len(p_values), 0.0
    for rank, index in enumerate(sorted(range(len(p_values)), key=p_values.__getitem__)):
        worst = max(worst, min(1.0, (len(p_values) - rank) * p_values[index]))
        corrected[index] = worst
    return corrected


class Lead(NamedTuple):
    """What the last part of the data says about "Y is `chosen` ns behind X". Delays in ns."""

    chosen: int  # from the first part
    delay: int  # estimated afresh on the last part
    low: int  # 95% range of `delay`
    high: int
    p: float  # chance of so clear a lead if there is none
    curve: np.ndarray  # correlation at each of DELAYS


def sums_by_block(x: Moves, y: Moves) -> np.ndarray:
    """The covariance in equal blocks of time, one row each. The last block also takes the remainder."""
    start, end = min(x.start[0], y.start[0]), max(x.end[-1], y.end[-1])
    whole = max(1, (end - start) // BLOCK)
    return covariance_by_block(x, y, DELAYS, np.append(start + BLOCK * np.arange(whole), end))


def judge(x: Moves, y: Moves, chosen: int, seed: int) -> Lead:
    """Test on fresh data that Y is `chosen` behind X, and estimate the delay again with a range.

    If X really leads by d, then moving Y back by d fits better than moving it forward by d. Without a lead both fit
    equally well. The p-value is the share of bootstrap draws in which the mirrored delay fits at least as well. Whole
    blocks of time are drawn, because moves within seconds of each other are not independent.
    """
    covariance = sums_by_block(x, y)
    curve = covariance.sum(axis=0) / np.sqrt(np.sum(x.size**2) * np.sum(y.size**2))
    drawn = resample_counts(len(covariance), DRAWS, np.random.default_rng(seed)) @ covariance
    low, high = np.quantile(best_delay(drawn, DELAYS), [0.025, 0.975])
    half_step = (DELAYS[1] - DELAYS[0]) // 2  # the grid of delays cannot see anything finer
    here, mirrored = np.searchsorted(DELAYS, [chosen, -chosen])
    p = chance_not_positive(drawn[:, here] - drawn[:, mirrored]) if chosen > 0 else 1.0
    return Lead(chosen, int(best_delay(curve, DELAYS)), int(low) - half_step, int(high) + half_step, p, curve)


def tick_bps(quotes: pl.DataFrame) -> float:
    """The smallest change of the best bid that was seen, in hundredths of a percent of the price."""
    step = quotes["bid"].drop_nulls().diff().abs()
    price = quotes["bid"].median()
    return (step.filter(step > 1e-9 * price).min() or 0.0) / price * 1e4


class Pair(NamedTuple):
    """One comparison of two venues. The one that seemed to lead in the first part is called the leader."""

    asset: str
    leader: str
    follower: str
    received: Lead | None  # by the time the quotes reached us. None if it could not be judged
    sent: Lead | None  # by the exchanges' own clocks, where both send them
    why_not: str = ""  # why it could not be judged
    p_received: float = 1.0  # corrected for the number of pairs
    p_sent: float = 1.0

    @property
    def seen_first(self) -> bool:
        """The leader's moves reached us first: a corrected p-value below the level, and a range that is above zero."""
        return self.received is not None and self.p_received < LEVEL and self.received.low > 0

    @property
    def moved_first(self) -> bool:
        """It was also first by the exchanges' own clocks, so the length of the path to us cannot be the reason."""
        return self.seen_first and self.sent is not None and self.p_sent < LEVEL and self.sent.low > 0


def split_time(quotes: pl.DataFrame) -> int:
    start, end = quotes["t_ns"].min(), quotes["t_ns"].max()
    return start + int((end - start) * FIRST_SHARE)


def compare_pair(asset: str, a: pl.DataFrame, b: pl.DataFrame, split: int, seed: int) -> Pair:
    """Choose leader and delay on the quotes before `split`, then judge them on the quotes after it."""
    names = [a["venue"][0], b["venue"][0]]
    first, last = (pl.col("t_ns") < split), (pl.col("t_ns") >= split)
    x, y = moves(a.filter(first)), moves(b.filter(first))
    if min(len(x.size), len(y.size)) < 2:
        return Pair(asset, *names, None, None, "too few quotes")
    covariance = sums_by_block(x, y).sum(axis=0)
    chosen = int(best_delay(covariance, DELAYS))
    if chosen < 0:
        a, b, names, chosen = b, a, names[::-1], -chosen

    seconds = (split - min(x.start[0], y.start[0])) / SECOND
    shared_bps = np.sqrt(max(covariance.max(), 0) / seconds) * 1e4  # noise of either venue alone cancels out here
    x, y = moves(a.filter(last)), moves(b.filter(last))
    if min(len(x.size), len(y.size)) < 2 or min(x.end[-1], y.end[-1]) - split < FEWEST_BLOCKS * BLOCK:
        return Pair(asset, *names, None, None, "too few quotes")
    if max(tick_bps(a), tick_bps(b)) > COARSEST_TICK * shared_bps:
        return Pair(asset, *names, None, None, "price steps too coarse")
    if chosen == DELAYS[-1]:
        return Pair(asset, *names, None, None, "delay longer than any tried")
    received = judge(x, y, chosen, seed)

    clocks = [moves(quotes.filter(part), "sent_ns") for part in (first, last) for quotes in (a, b)]
    if min(len(clock.size) for clock in clocks) < 2:
        return Pair(asset, *names, received, None)
    chosen_sent = int(best_delay(sums_by_block(*clocks[:2]).sum(axis=0), DELAYS))
    return Pair(asset, *names, received, judge(*clocks[2:], chosen_sent, seed))


def compare(quotes: pl.DataFrame, seed: int = 0) -> list[Pair]:
    """Every pair of venues of every asset, with p-values corrected for the number of pairs."""
    pairs = []
    for (asset,), rows in quotes.group_by("asset", maintain_order=True):
        venues = [venue for _, venue in sorted(rows.partition_by("venue", as_dict=True).items())]
        split = split_time(rows)
        pairs += [compare_pair(asset, a, b, split, seed) for a, b in combinations(venues, 2)]
    p_received = holm([pair.received.p if pair.received else 1.0 for pair in pairs])
    p_sent = holm([pair.sent.p if pair.sent else 1.0 for pair in pairs])
    return [
        pair._replace(p_received=one, p_sent=other) for pair, one, other in zip(pairs, p_received, p_sent, strict=True)
    ]
