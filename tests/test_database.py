import os
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import psycopg2
import pytest
from psycopg2 import sql

from services.database.database import Database

START = datetime(2026, 4, 13, 22, tzinfo=UTC)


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
