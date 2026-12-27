import os
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import MagicMock
from uuid import uuid4

import psycopg2
import pytest
from psycopg2 import sql

from scripts.random_candles import FakeTable, RealTable, try_seed, try_seeds
from services.database.database import Database

START = datetime(2026, 4, 13, 22, tzinfo=UTC)
RUNS = int(os.getenv("FLUX_RANDOM_RUNS", "100"))


@pytest.fixture
def database(monkeypatch):
    """Opt in with FLUX_TEST_DATABASE_URL. Never use the default app database."""
    url = os.getenv("FLUX_TEST_DATABASE_URL")
    if not url:
        pytest.skip("Set FLUX_TEST_DATABASE_URL for the PostgreSQL integration test")
    connection = psycopg2.connect(url)
    connection.autocommit = True
    schema = sql.Identifier("flux_test_" + uuid4().hex)
    with connection.cursor() as cursor:
        cursor.execute(sql.SQL("CREATE SCHEMA {}").format(schema))
        try:
            cursor.execute(sql.SQL("SET search_path TO {}").format(schema))
            cursor.execute("""
                CREATE TABLE candles_1m (
                    product_id text, timestamp timestamptz,
                    open float, high float, low float, close float, volume float,
                    PRIMARY KEY (product_id, timestamp)
                )
            """)
            cursor.execute("INSERT INTO candles_1m VALUES ('BTC-USD', %s, 1, 1, 1, 1, 2)", (START,))
            monkeypatch.setattr(Database, "connect", lambda _: connection)
            db = Database()
            db.ensure_schema()
            yield db
        finally:
            cursor.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(schema))
    connection.close()


def test_migrate_and_roll_up(database):
    def insert(minute, price, volume, exchange="coinbase", product="BTC-USD"):
        database.insert_candle(
            {
                "exchange": exchange,
                "product_id": product,
                "timestamp": START + timedelta(minutes=minute),
                "open": price - 1,
                "high": price + 2,
                "low": price - 2,
                "close": price + 1,
                "volume": volume,
                "trades": 2,
                "vwap": price,
            }
        )

    insert(14, 10, 3)
    insert(10, 20, 1)
    insert(10, 90, 10)  # replay
    insert(11, 100, 10, exchange="kraken")
    insert(12, 100, 10, product="ETH-USD")
    insert(15, 30, 0)
    insert(2, 5, 1)
    get = database.get_candles
    rows = get("BTC-USD")
    assert [row["timestamp"].minute for row in rows] == [15, 14, 10, 2, 0]
    assert rows[-1]["trades"] is rows[-1]["vwap"] is None
    assert get("BTC-USD", before=rows[1]["timestamp"]) == rows[2:]
    latest = get("BTC-USD", resolution="5m", limit=1)[0]
    assert latest["vwap"] is None
    page = get("BTC-USD", resolution="5m", before=latest["timestamp"], limit=1)
    assert page == [
        {
            "exchange": "coinbase",
            "product_id": "BTC-USD",
            "timestamp": START + timedelta(minutes=10),
            "open": 19,
            "high": 22,
            "low": 8,
            "close": 11,
            "volume": 4,
            "trades": 4,
            "vwap": 12.5,
            "complete": False,
            "late_trades": 0,
            "reasons": ["unchecked"],  # Stored without saying which Kafka records it was made from.
        }
    ]
    assert get("BTC-USD", resolution="5m", before=rows[1]["timestamp"])[0]["timestamp"] == START
    assert len(get("BTC-USD", resolution="15m")) == 2
    (hour,) = get("BTC-USD", resolution="1h")
    assert hour["open"] == 1 and hour["close"] == 31
    assert hour["trades"] is hour["vwap"] is None


def test_read_only_pool_against_migrated_schema(database, monkeypatch):
    from concurrent.futures import ThreadPoolExecutor

    url = os.environ["FLUX_TEST_DATABASE_URL"]
    with database.connection.cursor() as cursor:
        cursor.execute("SELECT current_schema()")
        schema = cursor.fetchone()[0]
    monkeypatch.setenv("DATABASE_URL", psycopg2.extensions.make_dsn(url, options=f"-c search_path={schema}"))
    reader = Database(read_only=True)
    try:
        assert reader.ping()
        with ThreadPoolExecutor(max_workers=4) as executor:
            pages = list(executor.map(reader.get_candles, ["BTC-USD"] * 8))
        assert all(page[0]["timestamp"] == START for page in pages)
        with reader._cursor() as cursor:
            cursor.execute("SELECT current_setting('transaction_read_only'), current_setting('statement_timeout')")
            assert cursor.fetchone() == ("on", "5s")
        with database.connection.cursor() as cursor:
            cursor.execute("ALTER TABLE candles_1m RENAME COLUMN vwap TO missing_column")
        assert not reader.ping()
    finally:
        reader.disconnect()


def test_insert_after_a_dropped_session_reconnects_and_commits(database, monkeypatch):
    with database.connection.cursor() as cursor:
        cursor.execute("SELECT current_schema()")
        options = f"-c search_path={cursor.fetchone()[0]}"
    dsn = psycopg2.extensions.make_dsn(os.environ["FLUX_TEST_DATABASE_URL"], options=options)
    monkeypatch.undo()  # The fixture replaces connect(). This test needs the real one.
    monkeypatch.setenv("DATABASE_URL", dsn)
    writer = Database()
    candle = {"exchange": "demo", "product_id": "ETH-USD", "timestamp": START}
    candle |= dict.fromkeys(("open", "high", "low", "close", "volume"), 1)
    with database.connection.cursor() as cursor:
        cursor.execute("SELECT pg_terminate_backend(%s, 5000)", (writer.connection.get_backend_pid(),))
    with pytest.raises(psycopg2.OperationalError):
        writer.insert_candle(candle)
    writer.insert_candle(candle)
    writer.disconnect()
    assert len(database.get_candles("ETH-USD", exchange="demo")) == 1


def tracked(first, following, trades=2, minute=1, **changes):
    """A candle made from the Kafka records first to following - 1."""
    values = dict.fromkeys(("open", "high", "low", "close", "volume", "vwap"), float(trades))
    return {
        "exchange": "kraken",
        "product_id": "BTC-USD",
        "timestamp": START + timedelta(minutes=minute),
        **values,
        "trades": trades,
        "by_clock": False,
        "kafka_partition": 0,
        "first_offset": first,
        "next_offset": following,
        **changes,
    }


def settle(database, *partitions):
    """No trade can change any of the candles, so their other reasons show by themselves."""
    for partition in partitions or (0, 1):
        database.save_feed_state("kraken", partition, *[START + timedelta(days=1)] * 2)


def stored(database, resolution="1m"):
    return [
        (row["trades"], row["late_trades"], row["reasons"])
        for row in database.get_candles("BTC-USD", exchange="kraken", resolution=resolution)
    ]


def test_rows_from_before_the_columns_say_that_nobody_checked_them(database):
    [row] = database.get_candles("BTC-USD")
    assert (row["complete"], row["reasons"], row["late_trades"]) == (False, ["unchecked"], 0)
    old = tracked(5, 9, exchange="coinbase", minute=0)
    database.insert_candle(old)  # Nobody knows what the old row was made from, so nothing may replace it.
    database.insert_gap("coinbase", START - timedelta(days=1), START + timedelta(days=1))
    database.add_late_trades(old, [7])
    assert database.get_candles("BTC-USD") == [row]


def test_init_sql_and_the_migration_make_the_same_tables(database):
    def shape(cursor):
        cursor.execute(
            """SELECT table_name, column_name, data_type, is_nullable, column_default
            FROM information_schema.columns WHERE table_schema = current_schema() ORDER BY 1, 2"""
        )
        columns = cursor.fetchall()
        cursor.execute(
            """SELECT tablename, regexp_replace(indexdef, 'ON .*\\.', 'ON ') FROM pg_indexes
            WHERE schemaname = current_schema() ORDER BY 1, 2"""
        )
        return columns, cursor.fetchall()

    with database.connection.cursor() as cursor:
        cursor.execute("DROP TABLE candles_1m, feed_gaps, feed_state")
        database.ensure_schema()
        migrated = shape(cursor)
        cursor.execute("DROP TABLE candles_1m, feed_gaps, feed_state")
        cursor.execute(Path("docker/postgres/init.sql").read_text())
        assert shape(cursor) == migrated


@pytest.mark.parametrize(
    ("first", "following", "expected"),
    [
        (10, 20, (3, 0, [])),  # The same records.
        (10, 25, (3, 0, [])),  # More of them.
        (8, 20, (3, 0, [])),
        (10, 19, (2, 0, [])),  # Fewer. This is the worker that starts again.
        (12, 20, (2, 0, [])),
        (12, 15, (2, 0, [])),
        (12, 25, (2, 0, ["gap"])),  # Neither holds the other: both can have a trade that the other lacks.
        (8, 15, (2, 0, ["gap"])),
        (30, 40, (2, 0, ["gap"])),
    ],
)
def test_only_a_candle_from_all_the_same_records_replaces_the_stored_one(database, first, following, expected):
    settle(database)
    database.insert_candle(tracked(10, 20))
    database.insert_candle(tracked(first, following, trades=3))
    assert stored(database) == [expected]


def test_records_of_two_partitions_cannot_be_compared(database):
    settle(database)
    database.insert_candle(tracked(10, 20))
    database.insert_candle(tracked(1, 99, trades=3, kafka_partition=1))
    assert stored(database) == [(2, 0, ["gap"])]
    database.add_late_trades(tracked(5, 6, trades=1, kafka_partition=1), [5])
    assert stored(database) == [(2, 1, ["gap", "late"])]


def test_a_late_trade_from_another_partition_stays_marked_when_the_candle_is_stored_again(database):
    settle(database)
    database.insert_candle(tracked(10, 20))
    database.add_late_trades(tracked(5, 6, trades=1, kafka_partition=1), [5])
    database.insert_candle(tracked(10, 20))  # The first partition's worker started again.
    assert stored(database) == [(2, 0, ["gap"])]


def test_a_late_trade_is_counted_once_per_record(database):
    settle(database)
    database.insert_candle(tracked(10, 20))
    late = tracked(15, 30, trades=3)
    for _ in range(2):
        database.add_late_trades(late, [15, 22, 22])  # The first is in the candle already.
        assert stored(database) == [(2, 2, ["late"])]
    database.insert_candle(tracked(10, 30, trades=4))  # Made with the late trades.
    assert stored(database) == [(4, 0, [])]


def test_a_gap_marks_candles_stored_before_and_after_it(database):
    settle(database)
    for minute in (1, 2, 3):
        database.insert_candle(tracked(10, 20, minute=minute, by_clock=minute == 2))
    database.insert_gap("kraken", START + timedelta(minutes=2, seconds=30), START + timedelta(minutes=2, seconds=40))
    database.insert_gap("kraken", START + timedelta(minutes=2, seconds=30), START + timedelta(minutes=2, seconds=35))
    database.insert_gap("coinbase", START, START + timedelta(hours=1))
    assert [reasons for *_, reasons in stored(database)] == [[], ["gap", "clock"], []]
    database.insert_candle(tracked(10, 20, minute=2))
    assert [reasons for *_, reasons in stored(database)] == [[], ["gap"], []]
    # A worker that reads it again can end it by the clock before it comes to the watermark.
    database.insert_candle(tracked(10, 20, minute=2, by_clock=True))
    assert [reasons for *_, reasons in stored(database)] == [[], ["gap"], []]


def test_a_candle_is_unfinished_until_its_minute_is_settled(database):
    """Until then a late trade can still correct it, so it must not claim to be complete."""
    end = START + timedelta(minutes=2)
    database.insert_candle(tracked(10, 20))
    assert stored(database) == [(2, 0, ["unfinished"])]
    database.save_feed_state("kraken", 1, end, end)  # Another partition says nothing about it.
    database.save_feed_state("kraken", 0, end, end - timedelta(minutes=1))
    assert stored(database) == [(2, 0, ["unfinished"])]
    database.save_feed_state("kraken", 0, end, end)  # The clock gave up before the feed's word came far enough.
    assert stored(database) == [(2, 0, ["clock"])]
    database.save_feed_state("kraken", 0, end + timedelta(minutes=1), end)
    assert stored(database) == [(2, 0, [])]
    assert database.get_candles("BTC-USD", exchange="kraken")[0]["complete"] is True


def test_feed_state_never_goes_back(database):
    late, early = START + timedelta(minutes=9), START
    database.save_feed_state("kraken", 0, late, early)
    database.save_feed_state("kraken", 0, early, late)  # A worker that reads the same records again.
    assert database.load_feed_state() == {("kraken", 0): (late, late)}


def test_readers_are_not_locked_out_while_the_index_is_built():
    """Adding columns locks the table until the end of the transaction, and the index can take many seconds."""
    writer = Database.__new__(Database)
    writer._pool, writer.connection = None, MagicMock()
    writer.ensure_schema()
    execute = writer.connection.cursor.return_value.__enter__.return_value.execute
    [builds] = [call.args[0] for call in execute.call_args_list if "CREATE INDEX" in call.args[0]]
    assert "ALTER TABLE" not in builds and "pg_advisory_xact_lock" in builds


def test_a_longer_bar_waits_for_its_end_and_knows_of_gaps_between_its_rows(database):
    for minute in (5, 9):
        database.insert_candle(tracked(10, 20, minute=minute))
    assert stored(database, "5m") == [(4, 0, ["unfinished"])]
    end = START + timedelta(minutes=10)
    database.save_feed_state("kraken", 0, end - timedelta(minutes=1), end - timedelta(minutes=2))
    assert stored(database, "5m") == [(4, 0, ["unfinished"])]
    database.save_feed_state("kraken", 0, START, end)  # The clock gave up on the last minute, the feed said nothing.
    assert stored(database, "5m") == [(4, 0, ["clock"])]
    database.save_feed_state("kraken", 0, end, START)
    assert stored(database, "5m") == [(4, 0, ["clock"])]
    database.save_feed_state("kraken", 0, end + timedelta(minutes=1), START)
    assert stored(database, "5m") == [(4, 0, [])]
    database.insert_gap("kraken", START + timedelta(minutes=7), START + timedelta(minutes=7, seconds=9))
    assert stored(database) == [(2, 0, []), (2, 0, [])]
    assert stored(database, "5m") == [(4, 0, ["gap"])]


def test_random_runs_store_no_unmarked_wrong_candle():
    url = os.getenv("FLUX_TEST_DATABASE_URL")
    if not url:
        pytest.skip("Set FLUX_TEST_DATABASE_URL for the PostgreSQL integration test")
    total = try_seeds(range(RUNS), url)
    assert total["complete"] > total["wrong and marked"] > 0
    assert total["complete longer bars"] > 0


def test_the_fake_table_does_what_the_sql_does(database):
    """The tests without PostgreSQL use it, so it must not be kinder or stricter."""
    database.dump = lambda: RealTable.dump(database)
    for seed in range(40):
        with database.connection.cursor() as cursor:
            cursor.execute("TRUNCATE candles_1m, feed_gaps, feed_state")
        fake = FakeTable()
        try_seed(seed, fake)
        try_seed(seed, database)
        assert database.dump() == fake.dump()
        with database.connection.cursor() as cursor:
            cursor.execute("SELECT * FROM feed_gaps")
            assert {(exchange, start): end for exchange, start, end in cursor.fetchall()} == fake.gaps


def test_several_writers_can_create_the_schema_at_once(monkeypatch):
    from concurrent.futures import ThreadPoolExecutor

    url = os.getenv("FLUX_TEST_DATABASE_URL")
    if not url:
        pytest.skip("Set FLUX_TEST_DATABASE_URL for the PostgreSQL integration test")
    connection = psycopg2.connect(url)
    connection.autocommit = True
    with connection.cursor() as cursor, ThreadPoolExecutor(6) as pool:
        for _ in range(10):
            name = "flux_test_" + uuid4().hex
            cursor.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(name)))
            try:
                dsn = psycopg2.extensions.make_dsn(url, options=f"-c search_path={name}")
                monkeypatch.setenv("DATABASE_URL", dsn)
                for database in pool.map(lambda _: Database(), range(6)):
                    database.disconnect()
            finally:
                cursor.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(name)))
    connection.close()
