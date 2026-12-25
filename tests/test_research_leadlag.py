"""The lead-lag study in research/, on made-up quotes and on tables small enough to check by hand."""

import subprocess
import sys
from dataclasses import replace

import pytest

np = pytest.importorskip("numpy", reason="needs the research group: uv sync --group research")
pl = pytest.importorskip("polars", reason="needs the research group: uv sync --group research")

from research import study  # noqa: E402
from research.fake import START_NS, Price, Score, Venue, quotes, score, true_delay_ms, try_seed  # noqa: E402
from research.leadlag import (  # noqa: E402
    BLOCK,
    DELAYS,
    MS,
    SECOND,
    STEP,
    Lead,
    Moves,
    Pair,
    best_delay,
    chance_not_positive,
    compare,
    covariance_by_block,
    holm,
    judge,
    judge_last,
    moves,
    products,
    resample_counts,
    split_time,
    sums_by_block,
    usual_step,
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


def test_an_exchange_that_requotes_only_after_large_moves_is_not_judged():
    fine = Venue("a", per_second=10)
    for coarse in (Venue("b", per_second=50, tick=20.0), Venue("b", per_second=50, requote_bps=1.0)):
        assert "steps too coarse" in pair_of(fine, coarse).why_not
        assert "steps too coarse" in pair_of(replace(coarse, name="a"), replace(fine, name="b")).why_not
    late_and_coarse = pair_of(fine, Venue("b", per_second=50, tick=20.0, delay_ms=300))
    assert late_and_coarse.follower == "b" and "steps too coarse" in late_and_coarse.why_not
    assert pair_of(fine, Venue("b", per_second=50, tick=1.0)).received
    assert pair_of(fine, Venue("b", per_second=0.5)).received  # large steps because it is slow, which is harmless


def test_what_the_last_part_looks_like_does_not_decide_who_is_judged():
    venues = [Venue("a", per_second=10), Venue("b", per_second=10)]
    fine, coarse = quotes(venues, 1800, 1), quotes([venues[0], Venue("b", per_second=10, tick=20.0)], 1800, 1)
    last = pl.col("t_ns") >= split_time(fine) + SECOND
    (fine_first,) = compare(pl.concat([fine.filter(~last), coarse.filter(last)]))
    (coarse_first,) = compare(pl.concat([coarse.filter(~last), fine.filter(last)]))
    assert fine_first.received is not None and coarse_first.received is None


def test_one_odd_row_does_not_make_a_coarse_exchange_look_fine():
    coarse = table([(t, 100 + t % 7, 101 + t % 7) for t in range(100)])
    odd = coarse.with_columns(bid=pl.when(pl.col("t_ns") == 50 * SECOND).then(100.0001).otherwise("bid"))
    assert usual_step(coarse) > 0.009 and usual_step(odd) > 0.009


def test_a_nearer_exchange_is_first_here_but_not_by_its_clock():
    pair = pair_of(Venue("near", path_ms=10, per_second=10), Venue("far", path_ms=150, per_second=10))
    assert pair.leader == "near" and pair.seen_first and not pair.moved_first
    assert pair.sent.low <= 0 <= pair.sent.high


def test_without_the_exchange_clock_only_the_receive_time_is_judged():
    pair = pair_of(Venue("a", per_second=10), Venue("b", delay_ms=120, clock_ms=None))
    assert pair.seen_first and pair.sent is None and not pair.moved_first


def test_a_pair_that_cannot_be_judged_is_refused_with_a_reason():
    fine = Venue("a", per_second=10)
    assert pair_of(fine, Venue("b"), seconds=300).why_not == "too few quotes"
    assert pair_of(fine, Venue("b", delay_ms=800)).why_not == "delay longer than any tried"
    assert pair_of(Venue("a", delay_ms=800), Venue("b")).why_not == "delay longer than any tried"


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


LEADER = table([(0, 100, 100), (10, 101, 101), (20, 101, 101)])
WINDOW = 9 * SECOND


def test_a_trade_buys_at_the_ask_and_sells_at_the_bid_after_the_reaction():
    # The signal is at 10 s, we are filled at 10.2 s and close at 11.2 s. The quotes at 10.19 and 11.19 s count.
    follower = [(0, 50, 51), (10.19, 100, 101), (10.21, 1, 2), (11.19, 103, 104), (11.21, 1, 2), (30, 1, 2)]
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
    assert "Nothing found: no lead above 20 ms was shown (pairs judged: 1 of 1)" in html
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


# ---- How the parts are joined, on results made by hand. ----


def a_lead(low=50, high=70, delay=60, chosen=60, p=0.0001, peak=0.9):
    return Lead(chosen * MS, delay * MS, low * MS, high * MS, p, np.full(len(DELAYS), peak))


def a_row(received=None, sent=None, trades=None, p_received=0.01, p_sent=0.01, p_trades=1.0, names=("a", "b")):
    return study.Row(Pair("REAL", *names, received, sent, "", p_received, p_sent), trades, p_trades)


def test_a_lead_needs_both_a_small_p_value_and_a_range_above_zero():
    assert a_row(a_lead()).pair.seen_first
    assert not a_row(a_lead(low=20)).pair.seen_first  # not above the shortest lead that is claimed
    assert not a_row(a_lead(), p_received=0.06).pair.seen_first
    assert not a_row(None).pair.seen_first


def test_moving_first_also_needs_the_exchange_clocks():
    assert a_row(a_lead(), a_lead()).pair.moved_first
    assert not a_row(a_lead(), None).pair.moved_first
    assert not a_row(a_lead(), a_lead(low=-5)).pair.moved_first
    assert not a_row(a_lead(), a_lead(), p_sent=0.06).pair.moved_first
    assert not a_row(a_lead(low=-5), a_lead()).pair.moved_first


def test_paying_needs_a_confirmed_lead_enough_trades_and_a_small_p_value():
    good = study.Trades(20, 0, gross=25, net=5, low=1, high=9, p=0.001)
    assert a_row(a_lead(), trades=good, p_trades=0.04).pays
    assert not a_row(a_lead(), trades=good, p_trades=0.06).pays
    assert not a_row(a_lead(), trades=good._replace(count=19), p_trades=0.04).pays
    assert not a_row(a_lead(low=-5), trades=good, p_trades=0.04).pays


def test_the_finding_says_no_more_than_the_verdicts():
    nearer, first = a_row(a_lead(peak=0.99), None), a_row(a_lead(), a_lead(), names=("c", "d"))
    words = study.finding([nearer], 10)
    assert "about 60 ms before b's (95% range 50 to 70 ms)" in words
    assert "only mean that it is nearer to us" in words and "no lead was shown to pay" in words
    assert "own clocks if these agree to 50 ms" in study.finding([nearer, first], 10) and "c's moves" in study.finding(
        [nearer, first], 10
    )
    paying = first._replace(trades=study.Trades(20, 0, 25, 5, 1, 9, 0.001), p_trades=0.01)
    assert "it paid to follow REAL from c to d" in study.finding([nearer, paying], 10)
    assert study.finding([a_row(None)], 10).startswith("Nothing found")


@pytest.fixture(scope="module")
def three_venues():
    delays = {"a": 0, "b": 0, "c": 100}
    rows = quotes([Venue(name, delay_ms=d, per_second=8) for name, d in delays.items()], 1800, 2, price=Price(tails=3))
    return rows, study.study(rows, fee_bps=1)


def test_every_p_value_is_corrected_for_the_number_of_pairs(three_venues):
    pairs, trades = [row.pair for row in three_venues[1]], [row.trades for row in three_venues[1]]
    assert len(pairs) == 3
    assert [pair.p_received for pair in pairs] == holm([pair.received.p for pair in pairs])
    assert [pair.p_sent for pair in pairs] == holm([pair.sent.p for pair in pairs])
    assert [row.p_trades for row in three_venues[1]] == holm([one.p if one else 1.0 for one in trades])
    given_money = study.study(three_venues[0], fee_bps=-10)  # so that the p-values are small and the correction shows
    assert [row.p_trades for row in given_money] == holm([row.trades.p if row.trades else 1.0 for row in given_money])
    assert any(row.p_trades > row.trades.p for row in given_money if row.trades)


def test_trades_follow_the_leader_on_the_last_part_only(three_venues):
    rows, result = three_venues
    last = rows.filter(pl.col("t_ns") >= split_time(rows))
    to_c = [row for row in result if row.pair.follower == "c"]
    assert any(row.pair.received.chosen != row.pair.received.delay for row in to_c)  # so that it matters which is used
    for row in to_c:
        sides = [last.filter(pl.col("venue") == venue) for venue in (row.pair.leader, "c")]
        assert row.trades.count > 0
        assert row.trades == study.follow(*sides, window=row.pair.received.chosen, fee_bps=1, seed=0)


def test_the_range_and_p_value_of_the_trades_are_after_fees():
    # The leader rises by 1% every 30 seconds and the follower gives the same 100 bps each time, so every block of 30
    # seconds holds one identical trade, every draw has the same mean, and the range is a single number.
    leader = table([(0, 100, 100), *((30 * k + 15, 100 * 1.01**k, 100 * 1.01**k) for k in range(1, 11))])
    pattern = [(30 * k + s, price, price) for k in range(1, 11) for s, price in ((0, 100), (15.5, 101))]
    trades = study.follow(leader, table(pattern), 10 * SECOND, fee_bps=10, seed=0)
    assert trades.count == 9  # the last trade would close after the data ends
    assert trades.low == pytest.approx(trades.net) and trades.net == pytest.approx(100 - 20)
    assert trades.p < 0.01


def test_too_little_exchange_time_is_not_judged():
    rows = quotes([Venue("near", path_ms=0, per_second=10), Venue("far", path_ms=150, per_second=10)], 1800, seed=1)
    until = split_time(rows) + 25 * SECOND  # less than one block of the last part
    few = pl.when(pl.col("t_ns") < until).then("sent_ns").alias("sent_ns")
    (pair,) = compare(rows.with_columns(few))
    assert pair.seen_first and pair.sent is None


def test_a_last_part_that_is_mostly_missing_is_not_judged():
    rows = quotes([Venue("a", per_second=10), Venue("b", per_second=10)], 1800, seed=1)
    kept = pl.col("t_ns") - START_NS
    (pair,) = compare(rows.filter((kept < 1000 * SECOND) | (kept > 1775 * SECOND)))
    assert pair.received is None


def test_exchange_time_cut_to_a_tenth_of_a_second_is_not_used():
    rows = quotes([Venue("a", per_second=10), Venue("b", per_second=10)], 1800, seed=1)
    whole = rows.with_columns(pl.col("sent_ns") // (100 * MS) * (100 * MS))
    odd = whole.with_columns(sent_ns=pl.col("sent_ns") + (pl.int_range(pl.len()) % 1000 == 7))  # a few stamps 1 ns off
    for cut in (whole, odd):
        for venue in ("a", "b"):  # one of the two clocks is enough
            (pair,) = compare(pl.concat([cut.filter(venue=venue), rows.filter(pl.col("venue") != venue)]).sort("t_ns"))
            assert pair.received is not None and pair.sent is None
    (pair,) = compare(rows.with_columns(pl.col("sent_ns") // MS * MS))
    assert pair.sent is not None  # whole milliseconds are fine


def test_an_exchange_delay_longer_than_any_tried_is_not_a_result():
    (pair,) = compare(quotes([Venue("a", path_ms=700), Venue("b", delay_ms=700, path_ms=0)], 1800, seed=1))
    assert pair.received is not None and pair.sent is None


def test_the_score_behind_the_published_numbers():
    assert score(a_row(a_lead()).pair, 60) == Score(True, covered=True, right=True, wrong=False, width_ms=20)
    assert score(a_row(a_lead()).pair, 0) == Score(True, covered=False, right=False, wrong=True, width_ms=20)
    assert score(a_row(a_lead()).pair, -60)[1:4] == (False, False, True)
    assert score(a_row(a_lead(low=-5)).pair, 0)[1:4] == (True, False, False)
    assert score(a_row(None).pair, 60) == Score(judged=False)


def test_the_true_delay_by_both_clocks():
    x, y = Venue("x", delay_ms=10, path_ms=20, clock_ms=3), Venue("y", delay_ms=50, path_ms=5, clock_ms=-4)
    assert (true_delay_ms(x, y), true_delay_ms(x, y, "sent_ns")) == (25, 33)


def test_a_broken_book_is_a_gap_and_not_free_money(tmp_path):
    path = tmp_path / "quotes.parquet"
    table([(0, 100, 101), (1, 102, 101), (2, 100, None), (3, 100, 100)]).write_parquet(path)
    assert study.read_quotes(path)["bid", "ask"].rows() == [(100, 101), (None, None), (None, None), (100, 100)]


@pytest.mark.parametrize("column", ["t_ns", "asset", "venue"])
def test_a_file_with_missing_names_or_times_is_refused(tmp_path, column):
    path = tmp_path / "quotes.parquet"
    table([(0, 100, 101)]).with_columns(pl.lit(None).alias(column)).write_parquet(path)
    with pytest.raises(ValueError, match="without a receive time, asset or venue"):
        study.read_quotes(path)


def test_the_exchange_clock_delay_is_also_chosen_on_the_first_part():
    venues = [Venue("a", per_second=10), Venue("b", delay_ms=100, per_second=3)]
    rows = quotes(venues, 1800, seed=1)
    split = split_time(rows)
    first, last = (
        [moves(rows.filter((pl.col("venue") == venue) & part), "sent_ns") for venue in ("a", "b")]
        for part in (pl.col("t_ns") < split, pl.col("t_ns") >= split)
    )
    (pair,) = compare(rows)
    expected = judge_last(first, last, seed=0)
    assert pair.leader == "a" and pair.sent[:-1] == expected[:-1]
    assert expected.chosen != expected.delay  # the two parts differ, so a choice on the wrong one would show


def test_the_range_is_the_middle_95_percent_of_the_draws_and_half_a_step():
    rows = quotes([Venue("a", per_second=10), Venue("b", per_second=2)], 1800, seed=1)
    x, y = (moves(rows.filter(pl.col("venue") == venue)) for venue in ("a", "b"))
    sums = sums_by_block(x, y)
    drawn = best_delay(resample_counts(len(sums), 2000, np.random.default_rng(7)) @ sums, DELAYS)
    found = judge(x, y, 0, seed=7)
    assert found.low == np.quantile(drawn, 0.025) - STEP / 2
    assert found.high == np.quantile(drawn, 0.975) + STEP / 2


def test_the_seed_check_knows_who_leads():
    scores = [one for seed in range(3) for one in try_seed("same message rates", True, 1800, seed)]
    assert any(one.right for one in scores) and not any(one.wrong for one in scores)


def test_the_csv_is_in_milliseconds_with_the_truth_beside_it():
    received, sent = a_lead(low=150, high=190, delay=170, chosen=180), a_lead(delay=110)
    row = study.Row(Pair("FAKE-LED", "coinbase", "bitstamp", received, sent, "", 0.01, 0.01), None, 1.0)
    line = study.result_table([row], show_truth=True).row(0, named=True)
    assert [line[f"received_{name}_ms"] for name in ("true", "chosen", "delay", "low", "high")] == [
        170,
        180,
        170,
        150,
        190,
    ]
    assert (line["sent_true_ms"], line["sent_delay_ms"]) == (106, 110)
    assert line["verdict"] == "first here and by the exchanges' clocks"
    assert "received_true_ms" not in study.result_table([row], show_truth=False).columns


def test_verdicts():
    assert a_row(a_lead(), a_lead(low=-5)).verdict == "first here, but not shown by the exchanges' clocks"
    assert a_row(a_lead(), None).verdict == "first here, no clock to check it"
    assert a_row(a_lead(low=-5), a_lead()).verdict == "no lead shown"
    assert a_row(None).verdict.startswith("cannot say")


def test_one_made_up_coin_is_enough_for_the_warning():
    rows = pl.concat([table([(0, 100, 101)], asset="REAL"), table([(1, 100, 101)], asset="FAKE-X")])
    assert "THIS DATA IS MADE UP" in study.page(rows, [], fee_bps=10)


def test_the_hidden_price_has_no_past_to_read_for_a_longer_delay():
    with pytest.raises(ValueError, match="delay_ms"):
        quotes([Venue("a", delay_ms=1001)], 10, seed=1)
