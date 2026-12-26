import json
import os
import shutil
import subprocess
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace

import pytest

from scripts import load_test as load
from services.market_data.candles import CandleAggregator
from services.market_data.models import MarketTradeMessage, Trade

START = 1_700_000_000_000
NAME = "flux_load_0123456789abcdef"


def trade(names, market, row):
    tid, ms, cents, units, side = row
    return Trade(
        exchange=names[market][0],
        product_id=names[market][1],
        trade_id=tid,
        price=cents / 100,
        size=units / load.SIZE_SCALE,
        side=side,
        time=datetime(1970, 1, 1, tzinfo=UTC) + timedelta(milliseconds=ms),
    )


def test_messages_match_the_wire_model_byte_for_byte():
    names = load.markets(NAME)
    encode = load.encoder(names)
    for market, rows, _ in load.messages(7, 3000, 2, 3000, START):
        trades = [trade(names, market, row) for row in rows]
        expected = MarketTradeMessage.from_trades(exchange=names[market][0], trades=trades).model_dump_json().encode()
        assert encode(market, rows) == expected


def test_workload_is_seeded_repeats_and_never_stamps_a_trade_after_it_is_due():
    first = list(load.messages(7, 1000, 1, 100, START))
    assert first == list(load.messages(7, 1000, 1, 100, START))
    assert first != list(load.messages(8, 1000, 1, 100, START))
    assert sum(repeated for *_, repeated in first) == 20
    for index, (_, rows, repeated) in enumerate(first):
        if repeated:
            assert rows == first[index - 1][1]
        else:
            assert 0 <= START + index * 10 - rows[0][1] < 200


def engine_rows(names, workload):
    engine = CandleAggregator()
    for market, rows, _ in workload:
        for row in rows:
            engine.add_trade(trade(names, market, row))
    return [
        (row["exchange"], row["product_id"], row["timestamp"], *(row[field] for field in list(row)[3:]))
        for row in engine.flush_all()
    ]


def test_oracle_agrees_with_the_engine_and_reports_each_kind_of_damage():
    names = load.markets(NAME)
    workload = list(load.messages(7, 20_000, 1, 200, START))
    oracle = load.Oracle()
    for market, rows, _ in workload:
        oracle.add(market, rows)
    expected = oracle.candles(names)
    rows = engine_rows(names, workload)
    good = load.compare(expected, rows)
    assert good["expected"] == good["stored"] == good["correct"] > load.MARKETS

    assert load.compare(expected, rows[1:])["missing"] == 1
    assert load.compare(expected, [*rows, rows[0]])["twice"] == 1
    stray = ("other", *rows[0][1:])
    assert load.compare(expected, [*rows, stray])["unexpected"] == 1
    for column in range(3, 10):
        broken = list(rows[0])
        broken[column] += 1
        assert load.compare(expected, [tuple(broken), *rows[1:]])["wrong"] == 1


def test_redis_delay_counts_from_the_planned_send_time():
    # Ten messages a second on one market. The worker stalls and then shows only the last value.
    schedule = load.Schedule(0, 4, 10)
    workload = [(3, [("", 0, 0, load.SIZE_SCALE + position, "BUY")], False) for position in (1, 2, 3)]
    workload.insert(2, (*workload[1][:2], True))
    observations = [5_000_000, 900_000_000], [3, 3], [1, 3]
    assert list(load.redis_delays(workload, observations, schedule)) == [(0, 5.0), (1, 800.0), (3, 600.0)]
    # Without the last value, nothing after the first message was ever readable.
    observations = [5_000_000], [3], [1]
    assert [delay for _, delay in load.redis_delays(workload, observations, schedule)] == [5.0, None, None]


def test_a_late_generator_shows_in_the_delay():
    schedule = load.Schedule(0, 4, 10)
    began, acknowledged = load.send_delays(
        [(0, 1, 1_000_000, 2_000_000), (1, 4, 700_000_000, 710_000_000)], schedule, 0
    )
    assert began == {"samples": 4, "p50": 400.0, "p99": 600.0, "max": 600.0}
    assert acknowledged["max"] == 610.0


def test_seconds_behind_uses_the_first_unprocessed_message():
    schedule = load.Schedule(0, 100, 10)
    assert schedule.behind(5_000_000_000, 50) == 0
    assert schedule.behind(5_000_000_000, 20) == 3
    assert schedule.behind(99_000_000_000, 100) == 0


def test_a_burst_jumps_from_quiet_to_the_full_rate_and_back():
    # 30 seconds: ten at 50 a second, ten at 1,000, ten at 50.
    schedule = load.Schedule(10**9, 11_000, 1000, "burst")
    due = [schedule.due(index) for index in range(11_001)]
    assert due == sorted(due)
    assert [(due[index] - 10**9) / 1e9 for index in (0, 500, 10_500, 11_000)] == [0, 10, 20, 30]
    sent = [round(at / 1e9) for at in due[:-1]]
    assert 45 <= sent.count(5) <= 55 and 990 <= sent.count(15) <= 1010 and 45 <= sent.count(25) <= 55
    for index in (0, 499, 500, 501, 10_499, 10_500, 10_999):
        assert schedule.passed(due[index]) == index + 1
        assert schedule.passed(due[index] - 1) == index
    assert schedule.passed(due[-1] + 10**12) == 11_000
    steady = load.Schedule(10**9, 10, 7)
    assert [steady.passed(steady.due(index) + 1) for index in range(10)] == [1, 2, 3, 4, 5, 6, 7, 8, 9, 10]


def test_a_slow_worker_is_not_hidden_by_a_fast_one():
    run = object.__new__(load.Run)
    run.args = load.parse(["--native", "--partitions", "2", "--workers", "2"])
    run.schedule, run.count, run.kills = load.Schedule(0, 1000, 100), 1000, []
    run.ports = dict.fromkeys(load.worker_names(["quotes"], [2]))
    run.partitions = {"quotes": [0], "quotes-2": [1]}
    run.placed = [index % 2 for index in range(1000)]
    blank = {"late": 0, "dead_letters": 0, "memory": None, "cpu": None}
    # Both read 50 messages a second when they can. The second stands still from second 2 to 8.
    fast = [blank | sample(at, 50 * at) for at in range(1, 11)]
    slow = [blank | sample(at, 100 if 2 <= at < 8 else 50 * at) for at in range(1, 11)]
    run.scraper = SimpleNamespace(samples={"quotes": fast, "quotes-2": slow})
    result = run.describe("quotes", 0)
    assert not result["kept_up"]
    assert 4.9 < result["most_seconds_behind"] <= 5  # From all messages together it would look like 2.5.
    assert result["seconds_to_finish_after_load"] == 0
    run.scraper.samples["quotes-2"] = fast
    assert run.describe("quotes", 0)["kept_up"]


def test_partitions_are_waited_for_until_every_copy_has_its_share():
    alive = SimpleNamespace(poll=lambda: None)
    workers = {"candles": alive, "candles-2": alive, "candles-3": alive}
    # The first copy gets everything until the second has joined. The third stays without work.
    answers = {"candles": [[0, 1], [0, 1], [1]], "candles-2": [[], [0], [0]], "candles-3": [[], [], []]}
    scraper = SimpleNamespace(read=lambda name: {"partitions": answers[name].pop(0)})
    assert load.wait_for_partitions(workers, scraper, 2) == {"candles": [1], "candles-2": [0], "candles-3": []}
    with pytest.raises(RuntimeError, match="exited"):
        load.wait_for_partitions({"candles": SimpleNamespace(poll=lambda: 1)}, scraper, 1)


def test_every_connection_carries_one_exchange():
    names = load.markets(NAME)
    connections = [load.connection_of(market, 12) for market in range(load.MARKETS)]
    assert all(names[market][0] == load.venues(NAME)[place % 4] for market, place in enumerate(connections))
    assert [connections.count(place) for place in range(12)] == [4] * 12
    assert [load.connection_of(market, 4) for market in (0, 11, 12, 47)] == [0, 0, 1, 3]


def test_each_group_can_have_its_own_number_of_workers():
    args = load.parse(["--native", "--workers", "2", "1", "3"])
    names = ["candles", "candles-2", "quotes", "indicators", "indicators-2", "indicators-3"]
    assert load.worker_names(args.roles, args.workers) == names
    assert load.parse(["--native"]).workers == [1, 1, 1]


@pytest.mark.parametrize(
    "arguments",
    [
        [],
        ["--native", "--database-url", "postgresql://127.0.0.1/db"],
        ["--native", "--kill", "candles", "--workers", "2"],
        ["--native", "--workers", "2", "3"],
        ["--native", "--shape", "burst", "--rate", "1010"],
        ["--native", "--connections", "6"],
    ],
)
def test_rejects_what_it_cannot_measure(arguments):
    with pytest.raises(SystemExit):
        load.parse(arguments)


@pytest.mark.parametrize(
    "arguments",
    [
        ["--bootstrap-server", "broker:9092"],
        ["--redis-url", "redis://cache:6379"],
        ["--rate", "5", "--trades-per-message", "2"],
        ["--roles", "quotes", "--kill", "candles"],
    ],
)
def test_rejects_other_machines_and_uneven_rates(arguments):
    with pytest.raises((ValueError, SystemExit)):
        load.parse(["--database-url", "postgresql://127.0.0.1/db", *arguments])


def sample(at, consumed, asked=None):
    return {"at": int(at * 1e9), "asked": int((at if asked is None else asked) * 1e9), "consumed": consumed}


def test_recovery_ignores_a_restarted_worker_that_has_not_read_yet():
    run = object.__new__(load.Run)
    run.args = load.parse(["--database-url", "postgresql://127.0.0.1/db"])
    run.schedule, run.shift_ms = load.Schedule(0, 10_000, 100), 0
    run.kills = [{"role": "quotes", "at": 10 * 10**9, "dead": 10 * 10**9 + 5_000_000, "base": 990}]
    samples = [
        sample(9.8, 980),
        sample(10.01, 1000, asked=9.99),  # The dead worker's last answer must not count for the new one.
        sample(10.3, 0),  # Up, and by its committed offset almost level, but reading nothing.
        sample(20, 100),
        sample(22, 1200),
    ]
    run.scraper = SimpleNamespace(samples={"quotes": samples})
    assert list(run.positions("quotes")) == [
        (9_800_000_000, 980),
        (10_300_000_000, 990),
        (20_000_000_000, 1090),
        (22_000_000_000, 2190),
    ]
    found = run.recovery(run.kills[0])
    assert (found["reading_after_s"], found["caught_up_after_s"]) == (10.0, 12.0)


def test_profile_shares_use_the_innermost_known_stage(tmp_path):
    path = tmp_path / "stacks"
    path.write_text("run (a.py:1);_process_batch (b.py:2);model_validate (c.py:3) 3\n_run_once (d.py:4) 1\n")
    assert load.stages(path) == {"Pydantic validation": 75.0, "Kafka fetch and event loop": 25.0}


def kafka():
    """Use the given broker. In CI, start the repository's own Compose service, which a later step reuses."""
    if server := os.getenv("FLUX_TEST_KAFKA"):
        return server
    if os.getenv("CI") and shutil.which("docker"):
        root = Path(__file__).resolve().parents[1]
        subprocess.run(["docker", "compose", "up", "-d", "--wait", "kafka"], cwd=root, check=True, timeout=240)
        return "127.0.0.1:9092"
    pytest.skip("Set FLUX_TEST_KAFKA to a disposable 127.0.0.1 broker")


def test_real_workers_survive_a_kill_at_a_low_rate(capsys, tmp_path):
    database = os.getenv("FLUX_TEST_DATABASE_URL")
    if not database:
        pytest.skip("Set FLUX_TEST_DATABASE_URL to a disposable 127.0.0.1 database")
    output = tmp_path / "load.json"
    # Trades are stamped ahead so that a minute ends three seconds into the load.
    arguments = ["--rate", "200", "--seconds", "20", "--warmup", "1", "--boundary-after", "3"]
    arguments += ["--kill", "candles", "--kill-window", "0.1", "--output", str(output)]
    status = load.main(["--bootstrap-server", kafka(), "--database-url", database, *arguments])
    result = json.loads(capsys.readouterr().out)
    assert status == 0, result["problems"]
    assert result["candles"]["correct"] == result["candles"]["expected"] == load.MARKETS
    # Nothing is known to be missing. The load ends before the minute is settled.
    assert result["candles"]["unfinished"] == load.MARKETS
    assert result["kills"][0]["role"] == "candles"
    assert result["kills"][0]["trades_read_again_at_least"] > 0
    assert json.loads(output.read_text())["runs"] == [result]


@pytest.mark.skipif(not os.getenv("FLUX_TEST_NATIVE"), reason="FLUX_TEST_NATIVE=1 needs Kafka, PostgreSQL and Redis")
def test_native_services_carry_a_burst_and_leave_nothing(capsys, tmp_path):
    arguments = ["--native", "--native-folder", str(tmp_path), "--shape", "burst", "--rate", "1000", "--seconds", "24"]
    arguments += ["--partitions", "3", "--workers", "2", "--publisher", "real", "--connections", "8"]
    status = load.main([*arguments, "--boundary-after", "10"])
    result = json.loads(capsys.readouterr().out)
    assert status == 0, result["problems"]
    assert result["candles"]["correct"] == result["candles"]["expected"] == load.MARKETS
    # Nothing is known to be missing. The load ends before the minute is settled.
    assert result["candles"]["unfinished"] == load.MARKETS
    assert result["cpu_cores"].keys() >= {"kafka", "postgres", "redis", "candles", "candles-2"}
    assert list(tmp_path.iterdir()) == []
    listing = subprocess.run(["ps", "-ax", "-o", "command="], capture_output=True, text=True, check=True).stdout
    assert str(tmp_path) not in listing
