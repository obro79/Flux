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

What it assumes. The moments at which a price is seen must not depend on the price. Quotes bend this rule, because a row
is written when the price changes. A market that only requotes after a large enough move, by habit or because of a
coarse tick, then looks early, because its rows come exactly when the news does. Two rules keep this small: a market
whose usual step is coarse is not judged, and a lead below SHORTEST_LEAD is not claimed. `python -m research.fake`
measures what is left. Also, a silent quote counts as "not seen" and not as "unchanged", so a market that is late only
because it updates seldom is not called late.
"""

from itertools import combinations
from typing import NamedTuple

import numpy as np
import polars as pl

MS = 1_000_000  # nanoseconds
SECOND = 1000 * MS

# Fixed before any real data was looked at. Changing them after seeing a result would make its p-values worthless.
STEP = 10 * MS
DELAYS = np.arange(-500 * MS, 501 * MS, STEP)
BLOCK = 30 * SECOND  # the unit of the bootstrap: far longer than any delay, short enough to have many
DRAWS = 2000
FIRST_SHARE = 0.6  # of the time: choose the delay here, judge it on the rest
LEVEL = 0.05
FEWEST_BLOCKS = 20  # in the last part. With fewer, a bootstrap says little
SHORTEST_LEAD = 20 * MS  # quoting habits alone can look like a lead of about this size
COARSEST_STEP = 0.5  # of a typical one-second move of the price that both markets share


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
    """Holm's correction for testing many things. If each p-value is right by itself, then the chance of even one false
    find among all of them stays below the level.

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
    delay: int  # where the last part matches best
    low: int  # range of `delay`
    high: int
    p: float  # chance of so clear a lead if there is none and the moments of quotes do not depend on the price
    curve: np.ndarray  # correlation at each of DELAYS


def sums_by_block(x: Moves, y: Moves) -> np.ndarray:
    """The covariance in equal blocks of time, one row each. The last block also takes the remainder."""
    start, end = min(x.start[0], y.start[0]), max(x.end[-1], y.end[-1])
    whole = max(1, (end - start) // BLOCK)
    return covariance_by_block(x, y, DELAYS, np.append(start + BLOCK * np.arange(whole), end))


def choose(x: Moves, y: Moves) -> int:
    return int(best_delay(sums_by_block(x, y).sum(axis=0), DELAYS))


def judge(x: Moves, y: Moves, chosen: int, seed: int) -> Lead | None:
    """Test on fresh data that Y is `chosen` behind X, and estimate the delay again with a 95% range.

    If X really leads by d, then moving Y back by d fits better than moving it forward by d. Without a lead both fit
    equally well. The p-value is the share of bootstrap draws in which the mirrored delay fits at least as well. Whole
    blocks of time are drawn, because moves within seconds of each other are not independent.

    "Equally well" holds only if the moments of quotes do not depend on the price. If they do, small p-values come too
    often, and it is SHORTEST_LEAD that stops most of the false claims.

    No theorem promises that a bootstrap works for the place of a maximum. `python -m research.fake` measures it.

    None if fewer than FEWEST_BLOCKS blocks hold any data: drawing the same few again and again would look certain.
    """
    covariance = sums_by_block(x, y)
    if np.count_nonzero(covariance.any(axis=1)) < FEWEST_BLOCKS:
        return None
    curve = covariance.sum(axis=0) / np.sqrt(np.sum(x.size**2) * np.sum(y.size**2))
    drawn = resample_counts(len(covariance), DRAWS, np.random.default_rng(seed)) @ covariance
    low, high = np.quantile(best_delay(drawn, DELAYS), [0.025, 0.975])
    here, mirrored = np.searchsorted(DELAYS, [chosen, -chosen])
    p = chance_not_positive(drawn[:, here] - drawn[:, mirrored]) if chosen > 0 else 1.0
    # Half a step wider on both sides, because the grid of delays cannot see anything finer.
    return Lead(chosen, int(best_delay(curve, DELAYS)), int(low) - STEP // 2, int(high) + STEP // 2, p, curve)


def judge_last(first: list[Moves], last: list[Moves], seed: int) -> Lead | None:
    """Choose the delay on the first part and judge it on the last. None if there is too little data."""
    if min(len(moves.size) for moves in (*first, *last)) < 2:
        return None
    return judge(*last, choose(*first), seed)


def usual_step(quotes: pl.DataFrame) -> float:
    """The size of a small but usual change of the bid, as a share of the price: nine out of ten are larger."""
    step = quotes["bid"].drop_nulls().log().diff().abs()
    return step.filter(step > 1e-9).quantile(0.1) or 0.0


def one_second_move(x: Moves, y: Moves) -> float:
    """The typical move in one second of the price that both share. Noise that only one of them has cancels out."""
    seconds = (max(x.end[-1], y.end[-1]) - min(x.start[0], y.start[0])) / SECOND
    return float(np.sqrt(max(0.0, sums_by_block(x, y).sum(axis=0).max()) / seconds))


def clock_is_coarse(quotes: pl.DataFrame) -> bool:
    """Whether the exchange cuts its times to, say, 100 ms or whole seconds, which alone makes it look early.

    Then nearly all of its stamps are whole multiples of STEP. Of stamps in whole milliseconds one in ten is.
    """
    return (((quotes["sent_ns"] % STEP) == 0).mean() or 0) > 0.5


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
        """The leader's moves reached us first: small corrected p-value, and the whole range above SHORTEST_LEAD."""
        return self.received is not None and self.p_received < LEVEL and self.received.low > SHORTEST_LEAD

    @property
    def moved_first(self) -> bool:
        """It was also first by the exchanges' own clocks, so the length of the path to us cannot be the reason."""
        return self.seen_first and self.sent is not None and self.p_sent < LEVEL and self.sent.low > SHORTEST_LEAD


def split_time(quotes: pl.DataFrame) -> int:
    start, end = quotes["t_ns"].min(), quotes["t_ns"].max()
    return start + int((end - start) * FIRST_SHARE)


def compare_pair(asset: str, a: pl.DataFrame, b: pl.DataFrame, split: int, seed: int) -> Pair:
    """Choose leader and delay on the quotes before `split`, then judge them on the quotes after it."""
    first, last = pl.col("t_ns") < split, pl.col("t_ns") >= split

    def both(part: pl.Expr, clock: str) -> list[Moves]:
        return [moves(quotes.filter(part), clock) for quotes in (a, b)]

    x, y = both(first, "t_ns")
    chosen = choose(x, y) if len(x.size) and len(y.size) else 0
    if chosen < 0:
        a, b, x, y = b, a, y, x
    names = a["venue"][0], b["venue"][0]
    if abs(chosen) == DELAYS[-1]:
        return Pair(asset, *names, None, None, "delay longer than any tried")
    received = judge_last([x, y], both(last, "t_ns"), seed)
    if received is None:
        return Pair(asset, *names, None, None, "too few quotes")
    if max(usual_step(quotes.filter(first)) for quotes in (a, b)) > COARSEST_STEP * one_second_move(x, y):
        return Pair(asset, *names, None, None, "quotes change in steps too coarse for the moves they share")

    sent = None
    if not any(clock_is_coarse(quotes.filter(first)) for quotes in (a, b)):
        sent = judge_last(both(first, "sent_ns"), both(last, "sent_ns"), seed)
    if sent and abs(sent.chosen) == DELAYS[-1]:
        sent = None
    return Pair(asset, *names, received, sent)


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
