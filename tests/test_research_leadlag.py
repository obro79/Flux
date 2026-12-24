"""The lead-lag study in research/, on made-up quotes and on tables small enough to check by hand."""

import subprocess
import sys

import pytest

np = pytest.importorskip("numpy", reason="needs the research group: uv sync --group research")
pl = pytest.importorskip("polars", reason="needs the research group: uv sync --group research")

from research import study  # noqa: E402
from research.fake import START_NS, Price, Venue, quotes, true_delay_ms  # noqa: E402
from research.leadlag import (  # noqa: E402
    BLOCK,
    DELAYS,
    MS,
    SECOND,
    Moves,
    best_delay,
    chance_not_positive,
    compare,
    covariance_by_block,
    holm,
    moves,
    products,
    split_time,
    tick_bps,
)


def table(rows, venue="coinbase", asset="FAKE-X"):
    """Quotes from (second, bid, ask). A bid of None is a gap."""
    times, bids, asks = zip(*rows, strict=True)
    return pl.DataFrame(
        {"t_ns": [round(t * SECOND) for t in times], "sent_ns": None, "bid": bids, "ask": asks},
        schema_overrides={"sent_ns": pl.Int64, "bid": pl.Float64, "ask": pl.Float64},
    ).with_columns(asset=pl.lit(asset), venue=pl.lit(venue))


def at(starts, ends, sizes):
    return Moves(np.array(starts) * SECOND, np.array(ends) * SECOND, np.array(sizes, dtype=float))


def naive_covariance(x, y, delay):
    """The definition, word for word: every pair of moves, multiplied if the two stretches of time overlap."""
    total = 0.0
    for a, b, move_x in zip(*x, strict=True):
        for c, d, move_y in zip(*y, strict=True):
            if max(a, c - delay) < min(b, d - delay):
                total += move_x * move_y
    return total


def test_the_worked_example_at_the_top_of_the_file():
    x, y = at([0, 1], [1, 4], [2, -1]), at([0, 2], [2, 5], [2, -1])
    assert [products(x, y, second * SECOND).sum() for second in (0, 1, 2)] == [3, 5, -1]


@pytest.mark.parametrize("seed", range(5))
def test_the_fast_sum_equals_the_double_loop(seed):
    rng = np.random.default_rng(seed)

    def random_moves(count):  # whole numbers, so that many ends touch, and some moves missing, as after a gap
        time = np.unique(rng.integers(0, 300, count))
        kept = rng.random(len(time) - 1) < 0.8
        return Moves(time[:-1][kept], time[1:][kept], rng.normal(size=kept.sum()))

    x, y = random_moves(80), random_moves(30)
    delays = np.arange(-40, 41)
    blocks = covariance_by_block(x, y, delays, np.array([0, 100, 200, 300]))
    assert blocks.shape == (3, len(delays))
    np.testing.assert_allclose(blocks.sum(axis=0), [naive_covariance(x, y, delay) for delay in delays], atol=1e-9)


def test_no_move_spans_a_gap():
    found = moves(table([(0, 99, 101), (1, 100, 102), (2, None, None), (3, 199, 201), (4, 198, 200)]))
    assert found.start.tolist() == [0, 3 * SECOND]
    assert found.end.tolist() == [1 * SECOND, 4 * SECOND]
    np.testing.assert_allclose(found.size, np.log([101 / 100, 199 / 200]))


def test_moves_by_the_exchange_clock_handle_ties_missing_stamps_and_gaps():
    rows = table([(0, 100, 100), (1, 101, 101), (2, 102, 102), (3, 103, 103), (4, None, None), (5, 110, 110)])
    rows = rows.with_columns(sent_ns=pl.Series([10, 20, 20, None, None, 30]))
    found = moves(rows, "sent_ns")
    assert (found.start.tolist(), found.end.tolist()) == ([10], [20])
    np.testing.assert_allclose(found.size, np.log(102 / 100))


def test_equally_good_delays_give_the_one_nearest_to_zero():
    delays = np.array([-20, -10, 0, 10, 20])
    assert best_delay(np.array([[3, 3, 1, 1, 1], [0, 1, 1, 1, 0], [0, 0, 0, 0, 5]]), delays).tolist() == [-10, 0, 20]


def test_holm_by_hand():
    assert holm([0.01, 0.04, 0.03]) == pytest.approx([0.03, 0.06, 0.06])
    assert holm([0.5, 0.9]) == [1.0, 1.0]
    assert holm([]) == []


def test_a_bootstrap_p_value_is_never_zero():
    assert chance_not_positive(np.array([1.0, 2.0, 3.0])) == 0.25
    assert chance_not_positive(np.array([-1.0, 0.0, 3.0])) == 0.75


def pair_of(x, y, seed=1, seconds=1800, price=Price()):  # noqa: B008
    (pair,) = compare(quotes([x, y], seconds, seed, price=price))
    return pair


def test_a_known_delay_is_found_with_its_direction():
    x, y = Venue("a", delay_ms=120, per_second=4), Venue("b", per_second=10)
    pair = pair_of(x, y)
    assert (pair.leader, pair.follower) == ("b", "a")
    assert pair.received.low <= true_delay_ms(y, x) * MS <= pair.received.high
    assert pair.seen_first and pair.moved_first


@pytest.mark.parametrize("price", [Price(), Price(tails=3), Price(jumps_per_minute=1)], ids=["plain", "tails", "jumps"])
def test_no_leader_when_there_is_none(price):
    for seed in range(5):
        pair = pair_of(Venue("a", per_second=20), Venue("b", per_second=1), seed, price=price)
        assert pair.received is not None and not pair.seen_first


def test_a_nearer_exchange_is_first_here_but_not_by_its_clock():
    pair = pair_of(Venue("near", path_ms=10, per_second=10), Venue("far", path_ms=150, per_second=10))
    assert pair.leader == "near" and pair.seen_first and not pair.moved_first
    assert pair.sent.low <= 0 <= pair.sent.high


def test_without_the_exchange_clock_only_the_receive_time_is_judged():
    pair = pair_of(Venue("a", per_second=10), Venue("b", delay_ms=120, clock_ms=None))
    assert pair.seen_first and pair.sent is None and not pair.moved_first


def test_a_pair_that_cannot_be_judged_is_refused_with_a_reason():
    fine, coarse = Venue("a", per_second=10), Venue("b", per_second=10, tick=20.0)
    assert pair_of(fine, coarse).why_not == "price steps too coarse"
    assert pair_of(fine, Venue("b"), seconds=300).why_not == "too few quotes"
    assert pair_of(fine, Venue("b", delay_ms=800)).why_not == "delay longer than any tried"


def test_the_last_part_has_no_say_in_the_choice_and_the_first_none_in_the_judgement():
    rows = quotes([Venue("a", per_second=10), Venue("b", delay_ms=100, per_second=10)], 1800, seed=3)
    other = quotes([Venue("a", per_second=10), Venue("b", delay_ms=100, per_second=10)], 1800, seed=4)
    # Both tables get the same first and last instant, so that they are split at the same moment.
    start, end = max(t["t_ns"].min() for t in (rows, other)), min(t["t_ns"].max() for t in (rows, other))
    rows, other = (t.filter(pl.col("t_ns").is_between(start + SECOND, end - SECOND)) for t in (rows, other))
    ends = pl.DataFrame({"t_ns": [start, end], "asset": "FAKE-BTC", "venue": ["a", "b"]})
    split = split_time(ends)
    first, last = pl.col("t_ns") < split, pl.col("t_ns") >= split

    def result(one, two):
        (pair,) = compare(pl.concat([one.filter(first), two.filter(last), ends], how="diagonal").sort("t_ns"))
        return pair.received

    whole, new_end, new_start = result(rows, rows), result(rows, other), result(other, rows)
    assert whole.chosen == new_end.chosen
    assert (whole.delay, whole.low, whole.high) == (new_start.delay, new_start.low, new_start.high)
    assert not np.array_equal(whole.curve, new_end.curve)


def test_the_tick_is_the_smallest_step_of_the_bid():
    assert tick_bps(table([(0, 100, 101), (1, 100.5, 101), (2, 102, 103), (3, None, None)])) == pytest.approx(
        0.5 / 100.5 * 1e4
    )


LEADER = table([(0, 100, 100), (10, 101, 101), (20, 101, 101)])
WINDOW = 9 * SECOND


def test_a_trade_buys_at_the_ask_and_sells_at_the_bid_after_the_reaction():
    # The signal is at 10 s, we are filled at 10.05 s and close at 11.05 s. The quotes at 10.04 and 11.04 s count.
    follower = [(0, 50, 51), (10.04, 100, 101), (10.06, 1, 2), (11.04, 103, 104), (11.06, 1, 2), (30, 1, 2)]
    trades = study.follow(LEADER, table(follower), window=WINDOW, fee_bps=10, seed=0)
    assert (trades.count, trades.unclosed) == (1, 0)
    assert trades.gross == pytest.approx((103 / 101 - 1) * 1e4)
    assert trades.net == pytest.approx(trades.gross - 20)


def test_a_fall_of_the_leader_sells_the_follower():
    leader = table([(0, 100, 100), (10, 99, 99), (20, 99, 99)])
    trades = study.follow(leader, table([(0, 100, 101), (11, 96, 97), (30, 1, 2)]), WINDOW, 0, 0)
    assert trades.gross == pytest.approx((1 - 97 / 100) * 1e4)


def test_no_trade_is_opened_in_a_gap_and_one_that_cannot_be_closed_is_counted():
    opened_in_gap = table([(0, 100, 101), (9, None, None), (10.5, 100, 101), (30, 100, 101)])
    closed_in_gap = table([(0, 100, 101), (10.5, None, None), (12, 100, 101), (30, 100, 101)])
    assert study.follow(LEADER, opened_in_gap, WINDOW, 0, 0)[:2] == (0, 0)
    assert study.follow(LEADER, closed_in_gap, WINDOW, 0, 0)[:2] == (0, 1)
    broken_leader = table([(0, 100, 100), (5, None, None), (10, 101, 101), (20, 101, 101)])
    assert study.follow(broken_leader, table([(0, 100, 101), (30, 100, 101)]), WINDOW, 0, 0).count == 0


def test_only_one_trade_is_open_at_a_time():
    leader = table([(t, 100 + t, 100 + t) for t in np.arange(0, 3, 0.25)])
    trades = study.follow(leader, table([(0, 100, 101), (30, 100, 101)]), SECOND // 4, 0, 0)
    assert trades.count == 3  # signals at 0.25, 1.25 and 2.25 s. The ones between come while a trade is open


def test_made_up_quotes_keep_the_agreed_shape_and_repeat_with_the_seed():
    venues = [Venue("a", gap_at=60), Venue("b", clock_ms=None)]
    rows = quotes(venues, 120, seed=5)
    assert rows.columns == ["t_ns", "sent_ns", "asset", "venue", "bid", "ask", "bid_qty", "ask_qty"]
    assert rows.dtypes == [pl.Int64, pl.Int64, pl.String, pl.String] + [pl.Float64] * 4
    assert rows["t_ns"].is_sorted() and rows["t_ns"].min() >= START_NS
    assert rows.filter(pl.col("bid").is_null()).height == 1
    assert rows.filter(pl.col("venue") == "b")["sent_ns"].null_count() == rows.filter(pl.col("venue") == "b").height
    assert rows.equals(quotes(venues, 120, seed=5)) and not rows.equals(quotes(venues, 120, seed=6))


@pytest.fixture(scope="module")
def nothing():
    rows = quotes([Venue("a"), Venue("b<script>")], 1800, seed=1, asset="REAL")
    return rows, study.study(rows, fee_bps=10)


def test_the_page_says_when_nothing_was_found(nothing):
    rows, result = nothing
    html = study.page(rows, result, fee_bps=10)
    assert "Nothing found: in 1 comparisons" in html
    assert "MADE UP" not in html
    assert "<script" not in html
    assert not study.finding([], 10).startswith("On")


def test_from_a_file_of_quotes_to_a_csv_and_an_offline_page(tmp_path):
    rows = quotes([Venue("a", per_second=10), Venue("b", delay_ms=150)], 1800, seed=1)
    rows.write_parquet(tmp_path / "quotes.parquet")
    command = [sys.executable, "-m", "research.study", str(tmp_path / "quotes.parquet"), "--out", str(tmp_path)]
    done = subprocess.run(command, capture_output=True, text=True, check=True)
    assert "a's moves reached us about" in done.stdout
    assert pl.read_csv(tmp_path / "leadlag.csv")["verdict"].to_list() == ["first here and by the exchanges' clocks"]
    html = (tmp_path / "leadlag.html").read_text(encoding="utf-8")
    assert "THIS DATA IS MADE UP" in html
    assert 1 <= html.count("<svg") <= 3
    assert "http" not in html and "src=" not in html


def test_a_bad_file_is_refused(tmp_path):
    path = tmp_path / "quotes.parquet"
    good = table([(0, 100, 101), (1, 100, 102)])
    good.drop("ask").write_parquet(path)
    with pytest.raises(ValueError, match="no column ask"):
        study.read_quotes(path)
    good.with_columns(bid=pl.lit(0.0)).write_parquet(path)
    with pytest.raises(ValueError, match="not above zero"):
        study.read_quotes(path)
    good.with_columns(bid=pl.lit(float("nan"))).write_parquet(path)
    assert study.read_quotes(path)["bid"].null_count() == 2


def test_the_blocks_are_much_longer_than_the_delays():
    assert BLOCK >= 50 * DELAYS[-1]
