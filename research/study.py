"""Which exchange moves first, by how long, and does it pay? From a quotes file to a CSV and one offline HTML page.

python -m research.study quotes.parquet      a study of recorded quotes
python -m research.study                     the same on made-up quotes, with the truth beside each estimate
"""

import argparse
from dataclasses import replace
from datetime import UTC, datetime
from html import escape
from pathlib import Path
from typing import NamedTuple
from zoneinfo import ZoneInfo

import numpy as np
import polars as pl

from research.fake import Price, Venue, quotes, true_delay_ms
from research.leadlag import (
    BLOCK,
    DELAYS,
    DRAWS,
    FIRST_SHARE,
    LEVEL,
    MS,
    SECOND,
    SHORTEST_LEAD,
    Pair,
    chance_not_positive,
    compare,
    holm,
    resample_counts,
    split_time,
)

COLUMNS = ["t_ns", "sent_ns", "asset", "venue", "bid", "ask"]
MADE_UP = "FAKE-"  # every made-up asset starts with this, so a file of made-up quotes cannot pass for a real one

# The trading rule. Fixed in advance, like the settings in leadlag.py.
SIGNAL_BPS = 2.0  # the leader's move that sets off a trade
# From the leader's row to the follower's row that shows the prices we get. Our order needs time to reach the follower,
# and the quotes it meets there need time to come back to us, so this has to cover the whole round trip.
REACTION = 200 * MS
HOLD = 1 * SECOND
FEE_BPS = 10.0  # for each of the two trades. An assumption, not the price list of any exchange
FEWEST_TRADES = 20


class Trades(NamedTuple):
    """Following the leader on the last part of the data. Results are averages per round trip, in bps."""

    count: int
    unclosed: int  # the follower's quotes were missing when the trade should have been closed
    gross: float = float("nan")  # after the spread, before fees
    net: float = float("nan")
    low: float = float("nan")  # 95% range of net
    high: float = float("nan")
    p: float = 1.0  # chance of such a profit if there is none to be had, before the correction for many pairs


def in_force(times: np.ndarray, values: np.ndarray, when: np.ndarray) -> np.ndarray:
    """The latest value at each moment: NaN before the first row, and NaN in a gap, since its row holds NaN."""
    index = np.searchsorted(times, when, side="right") - 1
    return np.where(index >= 0, values[index], np.nan)


def follow(leader: pl.DataFrame, follower: pl.DataFrame, window: int, fee_bps: float, seed: int) -> Trades:
    """Buy or sell the follower each time the leader has moved by SIGNAL_BPS within `window` ns, one trade at a time.

    We buy at the ask and sell at the bid that were on show, REACTION after the signal, and close HOLD later.
    """
    lead_time = leader["t_ns"].to_numpy()
    lead_price = np.log(((leader["bid"] + leader["ask"]) / 2).fill_null(np.nan).to_numpy())
    gaps = np.cumsum(np.isnan(lead_price))
    before = np.maximum(np.searchsorted(lead_time, lead_time - window, side="right") - 1, 0)
    move = np.where(gaps == gaps[before], lead_price - lead_price[before], np.nan) * 1e4
    signals = np.flatnonzero(np.abs(move) >= SIGNAL_BPS)

    time = follower["t_ns"].to_numpy()
    bid, ask = (follower[side].fill_null(np.nan).to_numpy() for side in ("bid", "ask"))
    opened = lead_time[signals] + REACTION
    closed = opened + HOLD
    up = move[signals] > 0
    paid = in_force(time, np.where(np.isnan(bid), np.nan, ask), opened)
    bought = (in_force(time, bid, closed) / paid - 1) * 1e4
    sold = (1 - in_force(time, ask, closed) / in_force(time, bid, opened)) * 1e4
    result = np.where(up, bought, sold)

    chosen, free_from = [], 0
    for i in np.flatnonzero(~np.isnan(paid) & (closed <= time[-1])):
        if opened[i] >= free_from:
            chosen.append(i)
            free_from = closed[i]
    taken = result[chosen]
    done = ~np.isnan(taken)
    gross, count = taken[done], int(done.sum())
    if count == 0:
        return Trades(0, len(taken))

    net = gross - 2 * fee_bps
    block = (opened[chosen][done] - lead_time[0]) // BLOCK
    blocks = int((time[-1] - lead_time[0]) // BLOCK) + 1
    draws = resample_counts(blocks, DRAWS, np.random.default_rng(seed))
    totals = draws @ np.bincount(block, net, minlength=blocks)
    counts = draws @ np.bincount(block, minlength=blocks)
    low, high = np.quantile(totals[counts > 0] / counts[counts > 0], [0.025, 0.975])
    return Trades(count, len(taken) - count, gross.mean(), net.mean(), low, high, chance_not_positive(totals))


class Row(NamedTuple):
    """One line of the result."""

    pair: Pair
    trades: Trades | None
    p_trades: float

    @property
    def verdict(self) -> str:
        pair = self.pair
        if pair.received is None:
            return f"cannot say: {pair.why_not}"
        if not pair.seen_first:
            return "no lead shown"
        if pair.moved_first:
            return "first here and by the exchanges' clocks"
        return "first here, but not shown by the exchanges' clocks" if pair.sent else "first here, no clock to check it"

    @property
    def pays(self) -> bool:
        """The lead was confirmed, and following it made money after fees, corrected for the number of pairs."""
        enough = self.trades is not None and self.trades.count >= FEWEST_TRADES
        return self.pair.seen_first and enough and self.p_trades < LEVEL


def study(table: pl.DataFrame, fee_bps: float) -> list[Row]:
    """Compare all pairs, then trade each one that could be judged, whether or not its lead was confirmed."""
    results = []
    for pair in compare(table):
        trades = None
        if pair.received and pair.received.chosen > 0:
            asset = table.filter(pl.col("asset") == pair.asset)
            last = asset.filter(pl.col("t_ns") >= split_time(asset))
            sides = [last.filter(pl.col("venue") == venue) for venue in (pair.leader, pair.follower)]
            trades = follow(*sides, window=pair.received.chosen, fee_bps=fee_bps, seed=0)
        results.append((pair, trades))
    corrected = holm([trades.p if trades else 1.0 for _, trades in results])
    return [Row(pair, trades, p) for (pair, trades), p in zip(results, corrected, strict=True)]


def read_quotes(path: Path) -> pl.DataFrame:
    """Read and check a quotes file. A row without both prices, or with a bid above the ask, becomes a gap."""
    table = pl.read_parquet(path)
    if missing := set(COLUMNS) - set(table.columns):
        raise ValueError(f"{path} has no column {', '.join(sorted(missing))}")
    table = table.select(COLUMNS).with_columns(pl.col("bid", "ask").cast(pl.Float64).fill_nan(None))
    if table.is_empty() or table["t_ns", "asset", "venue"].null_count().sum_horizontal().item():
        raise ValueError(f"{path} has no rows, or rows without a receive time, asset or venue")
    if not table["t_ns"].dtype.is_integer() or table["sent_ns"].dtype not in (pl.Int64, pl.Null):
        raise ValueError(f"{path} must have times in whole nanoseconds")
    if table.select((pl.min_horizontal("bid", "ask") <= 0).any()).item():
        raise ValueError(f"{path} has a price that is not above zero")
    if crossed := table.filter(pl.col("bid") > pl.col("ask")).height:
        print(f"{crossed} rows with a bid above the ask are treated as gaps")  # a broken book, not free money
    usable = pl.col("bid") <= pl.col("ask")  # null if either price is
    prices = [pl.when(usable).then(side).alias(side) for side in ("bid", "ask")]
    return table.with_columns(pl.col("sent_ns").cast(pl.Int64), *prices).sort("t_ns", maintain_order=True)


# Two made-up coins. On the first one coinbase really moves first. On the second all move together and coinbase is only
# nearer to us, so by receive time it looks first and by the exchanges' clocks it does not.
VENUES = [
    Venue("bitfinex", delay_ms=150, path_ms=90, clock_ms=None, per_second=2, tick=1.0),
    Venue("bitstamp", delay_ms=110, path_ms=80, clock_ms=-4, per_second=3, tick=1.0),
    Venue("coinbase", delay_ms=0, path_ms=20, clock_ms=0, per_second=12, tick=0.01, gap_at=900),
    Venue("kraken", delay_ms=60, path_ms=35, clock_ms=3, per_second=6, tick=0.1, gap_at=2800),
]
MADE_UP_MARKETS = {
    "FAKE-LED": VENUES,
    "FAKE-NEAR": [replace(venue, delay_ms=0) for venue in VENUES],
}


def made_up_quotes() -> pl.DataFrame:
    price = Price(tails=4, jumps_per_minute=1)
    tables = [quotes(venues, 3600, seed, asset, price) for seed, (asset, venues) in enumerate(MADE_UP_MARKETS.items())]
    return pl.concat(tables).sort("t_ns", maintain_order=True)


def true_delay(pair: Pair, clock: str) -> float | None:
    """The true delay of a pair of `made_up_quotes`, in ms. None without a clock."""
    if clock == "sent_ns" and pair.sent is None:
        return None
    venues = {venue.name: venue for venue in MADE_UP_MARKETS[pair.asset]}
    return true_delay_ms(venues[pair.leader], venues[pair.follower], clock)


def result_table(rows: list[Row], show_truth: bool) -> pl.DataFrame:
    """The CSV: one line for each pair. Delays in ms, `true` columns only for made-up data."""
    lines = []
    for row in rows:
        pair = row.pair
        line = {"asset": pair.asset, "leader": pair.leader, "follower": pair.follower, "verdict": row.verdict}
        for clock, lead, p in (("received", pair.received, pair.p_received), ("sent", pair.sent, pair.p_sent)):
            if show_truth:
                line[f"{clock}_true_ms"] = true_delay(pair, "t_ns" if clock == "received" else "sent_ns")
            for name in ("chosen", "delay", "low", "high"):
                line[f"{clock}_{name}_ms"] = getattr(lead, name) / MS if lead else None
            line[f"{clock}_correlation"] = float(lead.curve.max()) if lead else None
            line[f"{clock}_p_corrected"] = p if lead else None
        trades = row.trades
        line["trades"] = trades.count if trades else None
        line["trades_unclosed"] = trades.unclosed if trades else None
        for name in ("gross", "net", "low", "high"):
            line[f"trade_{name}_bps"] = getattr(trades, name) if trades and trades.count else None
        line["trade_p_corrected"] = row.p_trades if trades else None
        lines.append(line)
    return pl.DataFrame(lines, infer_schema_length=None)


def clearest(rows: list[Row]) -> Pair:
    """The pair to show first: the highest peak, among the best verdicts. The longest delay may only be a lucky one."""
    return max(rows, key=lambda row: (row.pair.moved_first, row.pair.seen_first, row.pair.received.curve.max())).pair


def finding(rows: list[Row], fee_bps: float) -> str:
    """The result in one sentence, with how sure it is."""
    judged = [row for row in rows if row.pair.received]
    if not judged:
        return "Nothing found: no pair of exchanges had enough usable quotes to be judged."
    led = [row for row in judged if row.pair.seen_first]
    if not led:
        return (
            f"Nothing found: no lead above {SHORTEST_LEAD // MS} ms was shown (pairs judged: {len(judged)} of "
            f"{len(rows)}), which does not prove that the exchanges move together."
        )
    pair = clearest(led)
    lead = pair.received
    if pair.moved_first:
        where = f"and it was also first by the exchanges' own clocks if these agree to {pair.sent.low / MS:.0f} ms"
    else:
        where = "but that may only mean that it is nearer to us"
    if paid := [f"{row.pair.asset} from {row.pair.leader} to {row.pair.follower}" for row in rows if row.pays]:
        money = f"after a fee of {fee_bps:g} bps a trade, but no other cost, it paid to follow {', '.join(paid)}"
    else:
        money = f"no lead was shown to pay after a fee of {fee_bps:g} bps a trade"
    return (
        f"On {pair.asset}, {pair.leader}'s moves reached us about {lead.delay / MS:.0f} ms before {pair.follower}'s "
        f"(95% range {lead.low / MS:.0f} to {lead.high / MS:.0f} ms), {where}; {len(led)} of {len(judged)} comparisons "
        f"showed a lead at the {LEVEL:.0%} level, corrected for their number, and {money}."
    )


# ---- The page. Charts are plain SVG text. ----

WIDTH, LEFT, RIGHT = 760, 200, 24


def ticks(low: float, high: float) -> list[float]:
    """About five round numbers that cover the axis."""
    raw = (high - low) / 5
    power = 10 ** np.floor(np.log10(raw))
    step = next(power * nice for nice in (1, 2, 5, 10) if power * nice >= raw)
    return [float(x) for x in np.arange(np.ceil(low / step), np.floor(high / step) + 1) * step]


def text(x: float, y: float, words: str, anchor: str = "start") -> str:
    return f'<text x="{x:.1f}" y="{y:.1f}" text-anchor="{anchor}">{escape(words)}</text>'


def svg(height: float, label: str, parts: list[str]) -> str:
    head = f'<svg viewBox="0 0 {WIDTH} {height}" role="img" aria-label="{escape(label)}">'
    return f'<div class="wide">{head}{"".join(parts)}</svg></div>'


def legend(names: list[str], truth: bool = False) -> str:
    items = [f'<span><i class="s{i}"></i>{escape(name)}</span>' for i, name in enumerate(names)]
    if truth:
        items.append('<span><i class="truth"></i>the truth</span>')
    return f'<p class="legend">{"".join(items)}</p>'


def curve_chart(pairs: list[Pair]) -> str:
    """How well each follower matches the leader when its prices are taken some time earlier. At most three lines."""
    top, bottom, left = 12, 250, 48
    delays = DELAYS / MS
    values = np.concatenate([pair.received.curve for pair in pairs])
    low, high = min(0.0, float(values.min())), float(values.max()) * 1.08
    across = left + (delays - delays[0]) / (delays[-1] - delays[0]) * (WIDTH - left - RIGHT)
    parts = []
    for value in ticks(low, high):
        y = bottom - (value - low) / (high - low) * (bottom - top)
        parts.append(
            f'<path class="grid" d="M{left} {y:.1f}H{WIDTH - RIGHT}"/>' + text(left - 8, y + 4, f"{value:g}", "end")
        )
    for value in ticks(delays[0], delays[-1]):
        x = float(np.interp(value, delays, across))
        parts.append(text(x, bottom + 20, f"{value:g}", "middle"))
    zero = float(np.interp(0, delays, across))
    parts.append(f'<path class="zero" d="M{zero:.1f} {top}V{bottom}"/>')
    for i, pair in enumerate(pairs):
        down = bottom - (pair.received.curve - low) / (high - low) * (bottom - top)
        points = " ".join(f"{x:.1f},{y:.1f}" for x, y in zip(across, down, strict=True))
        best = int(np.argmax(pair.received.curve))
        note = escape(f"{pair.follower}: best match {delays[best]:g} ms behind, {pair.received.curve[best]:.2f}")
        parts.append(f'<g class="s{i}"><title>{note}</title><polyline points="{points}"/>')
        parts.append(f'<circle cx="{across[best]:.1f}" cy="{down[best]:.1f}" r="5"/></g>')
    parts.append(text((left + WIDTH - RIGHT) / 2, bottom + 42, "ms by which the other exchange is behind", "middle"))
    return legend([pair.follower for pair in pairs]) + svg(bottom + 52, "Correlation at each delay", parts)


class Bar(NamedTuple):
    value: float
    low: float
    high: float


def range_chart(lines: list[tuple[str, list[Bar | None], list[float | None]]], names: list[str], axis: str) -> str:
    """One line for each pair: a dot and its 95% range for each series, and the truth as a tick where it is known."""
    drawn = [bar for _, bars, _ in lines for bar in bars if bar]
    truths = [true for _, _, known in lines for true in known if true is not None]
    low = min([0.0, *(bar.low for bar in drawn), *truths])
    high = max([0.0, *(bar.high for bar in drawn), *truths])
    margin = (high - low) * 0.04 or 1.0
    low, high = low - margin, high + margin
    row, bottom = 34, 8 + 34 * len(lines)

    def across(value: float) -> float:
        return LEFT + (value - low) / (high - low) * (WIDTH - LEFT - RIGHT)

    parts = []
    for value in ticks(low, high):
        kind = "zero" if value == 0 else "grid"
        parts.append(f'<path class="{kind}" d="M{across(value):.1f} 4V{bottom}"/>')
        parts.append(text(across(value), bottom + 18, f"{value:g}", "middle"))
    for i, (label, bars, known) in enumerate(lines):
        middle = 8 + row * (i + 0.5)
        parts.append(text(LEFT - 12, middle + 4, label, "end"))
        for j, (bar, true) in enumerate(zip(bars, known, strict=True)):
            y = middle + (j - (len(bars) - 1) / 2) * 13
            if bar:
                note = escape(f"{label}, {names[j]}: {bar.value:.1f}, 95% range {bar.low:.1f} to {bar.high:.1f}")
                parts.append(f'<g class="s{j}"><title>{note}</title>')
                parts.append(f'<path d="M{across(bar.low):.1f} {y:.1f}H{across(bar.high):.1f}"/>')
                parts.append(f'<circle cx="{across(bar.value):.1f}" cy="{y:.1f}" r="4.5"/></g>')
            if true is not None:
                parts.append(f'<path class="truth" d="M{across(true):.1f} {y - 6:.1f}v12"/>')
    parts.append(text((LEFT + WIDTH - RIGHT) / 2, bottom + 40, axis, "middle"))
    return legend(names, truth=bool(truths)) + svg(bottom + 50, axis, parts)


STYLE = """
:root{color-scheme:light dark;--bg:#fff;--ink:#191919;--soft:#666;--line:#e4e4e4;--s0:#257de0;--s1:#f47230;--s2:#00b894}
@media(prefers-color-scheme:dark){:root{--bg:#191919;--ink:#efefef;--soft:#9c9c9c;--line:#333;--s0:#338ced;--s1:#e76624;
--s2:#00a888}}
body{background:var(--bg);color:var(--ink);font:16px/1.5 system-ui,sans-serif;max-width:800px}
body{margin:0 auto;padding:24px 20px 64px}
h1{font-size:28px;line-height:1.2;margin:24px 0 8px}h2{font-size:19px;margin:44px 0 4px}
.fake{border:3px solid var(--ink);padding:14px 18px;font-size:34px;line-height:1.15;font-weight:800}
.finding{font-size:19px}.soft,.legend{color:var(--soft);font-size:14px}.legend span{margin-right:18px}
.legend i{display:inline-block;width:10px;height:10px;border-radius:5px;margin-right:6px}
.legend .truth{width:2px;height:12px;border-radius:0;background:var(--ink);vertical-align:-2px}
.legend .s0{background:var(--s0)}.legend .s1{background:var(--s1)}.legend .s2{background:var(--s2)}
svg{width:100%;min-width:620px;height:auto;display:block}svg text{fill:var(--soft);font-size:12.5px}
svg .grid{stroke:var(--line)}svg .zero{stroke:var(--soft)}svg .truth{stroke:var(--ink);stroke-width:2}
svg g{fill:none;stroke-width:2;stroke-linejoin:round}svg circle{stroke:var(--bg);stroke-width:2}
svg .s0{stroke:var(--s0)}svg .s0 circle{fill:var(--s0)}svg .s1{stroke:var(--s1)}svg .s1 circle{fill:var(--s1)}
svg .s2{stroke:var(--s2)}svg .s2 circle{fill:var(--s2)}
.wide{overflow-x:auto}table{border-collapse:collapse;font-size:13.5px;width:100%;font-variant-numeric:tabular-nums}
th,td{text-align:left;padding:6px 12px 6px 0;border-bottom:1px solid var(--line);vertical-align:top}
"""


def bar_of(lead) -> Bar | None:
    return Bar(lead.delay / MS, lead.low / MS, lead.high / MS) if lead else None


def ms(lead) -> str:
    return f"{lead.delay / MS:.0f} ({lead.low / MS:.0f} to {lead.high / MS:.0f})" if lead else "none"


def html_table(header: list[str], lines: list[list[str]]) -> str:
    def cells(tag: str, line: list[str]) -> str:
        return "<tr>" + "".join(f"<{tag}>{escape(cell)}</{tag}>" for cell in line) + "</tr>"

    return f'<div class="wide"><table>{cells("th", header)}{"".join(cells("td", line) for line in lines)}</table></div>'


def page(table: pl.DataFrame, rows: list[Row], fee_bps: float, show_truth: bool = False) -> str:
    """The whole result as one HTML file that needs no network."""
    made_up = table["asset"].str.starts_with(MADE_UP).any()
    judged = [row for row in rows if row.pair.received]
    start, end = table["t_ns"].min(), table["t_ns"].max()
    began = datetime.fromtimestamp(start / 1e9, UTC).astimezone(ZoneInfo("America/Los_Angeles"))
    body = []
    if made_up:
        body.append('<p class="fake">THIS DATA IS MADE UP. It says nothing about any real exchange.</p>')
    body.append("<h1>Which exchange moves first?</h1>")
    body.append(f'<p class="finding">{escape(finding(rows, fee_bps))}</p>')
    span = f"{table.height:,} quotes over {(end - start) / SECOND / 3600:.1f} hours"
    when = "" if made_up else f", from {began:%Y-%m-%d %H:%M} Pacific time"
    body.append(
        f'<p class="soft">{span}{when}. The first {FIRST_SHARE:.0%} chose the leader and the delay of each pair. '
        f"Everything below comes from the last {1 - FIRST_SHARE:.0%}, which played no part in that choice.</p>"
    )
    if judged:
        best = clearest(judged)
        same = [row.pair for row in judged if (row.pair.asset, row.pair.leader) == (best.asset, best.leader)]
        body.append(f"<h2>How well the others match {escape(best.leader)} on {escape(best.asset)}</h2>")
        body.append(
            '<p class="soft">Correlation of the price moves if the other exchange is taken some time earlier. A peak '
            f"to the right of zero means that {escape(best.leader)} is ahead.</p>"
        )
        body.append(curve_chart(same[:3]))

        body.append("<h2>How far behind the second exchange is</h2>")
        body.append(
            '<p class="soft">By receive time, a near exchange looks early. By the exchanges\' own clocks the path to '
            "us does not matter, but an error of a clock does.</p>"
        )
        lines = []
        for row in judged:
            pair = row.pair
            truth = [true_delay(pair, clock) if show_truth else None for clock in ("t_ns", "sent_ns")]
            label = f"{pair.asset.removeprefix(MADE_UP)}  {pair.leader} → {pair.follower}"
            lines.append((label, [bar_of(pair.received), bar_of(pair.sent)], truth))
        body.append(range_chart(lines, ["by receive time", "by the exchanges' clocks"], "ms behind, with 95% range"))

        traded = [row for row in judged if row.trades and row.trades.count >= FEWEST_TRADES]
        body.append("<h2>What following the leader would have earned</h2>")
        body.append(
            f'<p class="soft">Each time the leader moved by {SIGNAL_BPS:g} bps within the delay, trade the other '
            f"exchange at the bid or ask we see {REACTION // MS} ms later, and close after {HOLD / SECOND:g} s. If the "
            "round trip to that exchange takes longer, the result is too good. The fee of "
            f"{fee_bps:g} bps for each of the two trades is an assumption. One bps is 0.01%.</p>"
        )
        if traded:
            lines = []
            for row in traded:
                trades, cost = row.trades, 2 * fee_bps
                before = Bar(trades.gross, trades.low + cost, trades.high + cost)
                label = f"{row.pair.asset.removeprefix(MADE_UP)}  {row.pair.leader} → {row.pair.follower}"
                lines.append((label, [before, Bar(trades.net, trades.low, trades.high)], [None, None]))
            body.append(range_chart(lines, ["before fees", "after fees"], "bps for each round trip, with 95% range"))
        else:
            body.append(f"<p>No pair gave {FEWEST_TRADES} trades, so nothing can be said.</p>")

    body.append("<h2>Every comparison</h2>")
    lines = []
    for row in rows:
        pair, trades = row.pair, row.trades
        earned = f"{trades.net:.1f} ({trades.count} trades)" if trades and trades.count else "none"
        if trades and trades.unclosed:
            earned += f", {trades.unclosed} more ended in a gap"
        lines.append(
            [pair.asset, f"{pair.leader} → {pair.follower}", ms(pair.received), ms(pair.sent), earned, row.verdict]
        )
    header = ["Coin", "Leader → other", "Behind, ms, received", "Behind, ms, own clocks", "Net bps", "Verdict"]
    body.append(html_table(header, lines))
    body.append(
        "<h2>What this cannot show</h2><ul>"
        "<li>Being first at our machine is not being first to move. The path from each exchange is part of the delay."
        "</li>"
        "<li>The exchanges' own clocks remove the path but not their own errors. A lead shorter than the error of two "
        "clocks proves nothing, and we do not know that error. Nor do we know that each stamps the same event.</li>"
        f"<li>Leads below {SHORTEST_LEAD // MS} ms are not claimed. An exchange that requotes only after a large move "
        "can look that early without being first, and now and then more.</li>"
        "<li>A market that is late only because it updates seldom is not counted as late.</li>"
        "<li>The delay is where the moves match best. If the other exchange catches up bit by bit, its average delay "
        "can lie outside the range.</li>"
        "<li>This is one recording from one place. Another day, a calmer market or another machine can differ.</li>"
        "<li>Each range is a 95% range for one pair. Only the verdicts are corrected for the number of pairs.</li>"
        "<li>A lead is not a cause. All of them may follow something that is not in this data.</li>"
        "<li>The trades assume that the quote on show was still there and large enough for us.</li></ul>"
    )
    title = "MADE-UP DATA: " if made_up else ""
    return (
        '<!doctype html><html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width">'
        f"<title>{title}Which exchange moves first?</title><style>{STYLE}</style><body>{''.join(body)}</body></html>\n"
    )


def print_truth(rows: list[Row]) -> None:
    header = f"{'coin':11}{'leader → other':22}{'received: true':>15}{'estimate':>18}"
    print(header + f"{'clocks: true':>14}{'estimate':>18}  verdict")
    for row in rows:
        pair = row.pair
        known = [true_delay(pair, clock) for clock in ("t_ns", "sent_ns")]
        true, true_sent = ("none" if value is None else f"{value:.0f} ms" for value in known)
        print(
            f"{pair.asset:11}{pair.leader + ' → ' + pair.follower:22}{true:>15}{ms(pair.received):>18}"
            f"{true_sent:>14}{ms(pair.sent):>18}  {row.verdict}"
        )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("quotes", type=Path, nargs="?", help="a Parquet file of quotes. Leave out for made-up ones")
    parser.add_argument("--out", type=Path, default=Path("research/out"), help="directory for the CSV and the page")
    parser.add_argument("--fee-bps", type=float, default=FEE_BPS, help="fee for one trade, in hundredths of a percent")
    args = parser.parse_args()
    if args.quotes:
        try:
            table = read_quotes(args.quotes)
        except (OSError, ValueError, pl.exceptions.PolarsError) as error:
            parser.error(str(error))
    else:
        table = made_up_quotes()
    rows = study(table, args.fee_bps)
    args.out.mkdir(parents=True, exist_ok=True)
    result_table(rows, show_truth=not args.quotes).write_csv(args.out / "leadlag.csv")
    (args.out / "leadlag.html").write_text(
        page(table, rows, args.fee_bps, show_truth=not args.quotes), encoding="utf-8"
    )
    if not args.quotes:
        print("MADE-UP DATA. Truth beside estimate, in ms (95% range):\n")
        print_truth(rows)
        print()
    print(finding(rows, args.fee_bps))
    print(f"\nWritten: {args.out / 'leadlag.csv'} and {args.out / 'leadlag.html'}")


if __name__ == "__main__":
    main()
