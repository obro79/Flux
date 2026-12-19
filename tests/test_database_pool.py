from concurrent.futures import ThreadPoolExecutor
from threading import Barrier, Event
from unittest.mock import MagicMock, Mock

import psycopg2
import pytest

from services.database import database
from services.database.database import Database


def session():
    connection = MagicMock(closed=False)
    cursor = connection.cursor.return_value
    cursor.__enter__.return_value = cursor
    cursor.description = [("price",)]
    cursor.fetchall.return_value = [(100,)]
    return connection


@pytest.fixture
def connect(monkeypatch):
    factory = Mock()
    monkeypatch.setenv("DATABASE_URL", "dbname=test options='-c search_path=isolated'")
    monkeypatch.setattr(psycopg2, "connect", factory)
    monkeypatch.setattr(database, "_POOL_SIZE", 2)
    monkeypatch.setattr(database, "_POOL_WAIT_SECONDS", 0.02)
    return factory


def test_lazy_read_only_pool_reuses_sessions_and_bounds_queries(connect):
    connection = connect.return_value = session()
    db = Database(read_only=True)
    with pytest.raises(psycopg2.InterfaceError):
        db.insert_candle({})
    connect.assert_not_called()
    assert db.ping()
    cursor = connection.cursor.return_value
    sql, params = cursor.execute.call_args.args
    assert "candles_1m" in sql and "vwap" in sql and params["limit"] == 0
    assert db.get_candles("BTC-USD") == [{"price": 100}]
    assert cursor.__exit__.call_count == 2
    connect.assert_called_once()
    kwargs = connect.call_args.kwargs
    assert kwargs["connect_timeout"] == 3
    assert "statement_timeout=5000" in kwargs["options"]
    assert "search_path=isolated" in kwargs["options"]
    assert "default_transaction_read_only=on" in kwargs["options"]
    assert connection.autocommit
    db.disconnect()
    db.disconnect()
    connection.close.assert_called_once()
    assert not db.ping()


def test_failed_connect_query_and_dead_idle_session_are_replaced(connect):
    failed, idle, replacement = session(), session(), session()
    failed.cursor.return_value.execute.side_effect = psycopg2.errors.QueryCanceled("timeout")
    connect.side_effect = [psycopg2.OperationalError("offline"), failed, idle, replacement]
    db = Database(read_only=True)
    assert not db.ping()
    with pytest.raises(psycopg2.errors.QueryCanceled):
        db.get_candles("BTC-USD")
    failed.cursor.return_value.__exit__.assert_called_once()
    failed.close.assert_called_once()
    assert db.ping()
    idle.closed = True
    assert db.ping()
    db.disconnect()
    replacement.close.assert_called_once()
    assert connect.call_count == 4


def test_parallel_reads_exhaustion_and_shutdown(connect):
    busy = Barrier(3, timeout=3)
    finish = Event()

    def block(*args):
        busy.wait()
        assert finish.wait(3)

    connections = [session(), session()]
    for connection in connections:
        connection.cursor.return_value.execute.side_effect = block
    connect.side_effect = connections
    db = Database(read_only=True)
    with ThreadPoolExecutor(max_workers=2) as executor:
        reads = [executor.submit(db.ping) for _ in connections]
        try:
            busy.wait()
            with pytest.raises(psycopg2.OperationalError, match="exhausted"):
                db.get_candles("BTC-USD")
            db.disconnect()
            for connection in connections:
                connection.close.assert_not_called()
        finally:
            finish.set()
        assert all(read.result() for read in reads)
    for connection in connections:
        connection.close.assert_called_once()
    with pytest.raises(psycopg2.OperationalError, match="closed"):
        db.get_candles("BTC-USD")
    assert connect.call_count == 2


def test_writer_closes_cursor_and_connection_on_failed_migration(connect):
    connection = connect.return_value = session()
    connection.cursor.return_value.execute.side_effect = psycopg2.ProgrammingError("migration failed")
    with pytest.raises(psycopg2.ProgrammingError):
        Database()
    connection.cursor.return_value.__exit__.assert_called_once()
    connection.close.assert_called_once()
