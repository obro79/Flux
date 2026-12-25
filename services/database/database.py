from contextlib import contextmanager
from datetime import datetime, timedelta
from threading import Condition

import psycopg2

from services.config import database_url
from services.utils import retry_policy

RESOLUTIONS = {"1m": 1, "5m": 5, "15m": 15, "1h": 60}
MAX_CANDLES = 1000

_MINUTES = """
    SELECT exchange, product_id, timestamp, open, high, low, close, volume, trades, vwap
    FROM candles_1m
    WHERE exchange = %(exchange)s AND product_id = %(product)s
      AND timestamp < COALESCE(%(before)s, 'infinity'::timestamptz)
    ORDER BY timestamp DESC
    LIMIT %(limit)s
"""

# The primary key supports a backwards scan. Each bucket can contain at most
# 'minutes' rows, so even a sparse series needs no more than limit * minutes
# inputs to cover the requested buckets in full.
_ROLLUP = """
    WITH recent AS (
        SELECT *, date_bin(%(stride)s, timestamp, 'epoch'::timestamptz) AS bucket
        FROM candles_1m
        WHERE exchange = %(exchange)s AND product_id = %(product)s
          AND timestamp < COALESCE(
              date_bin(%(stride)s, %(before)s::timestamptz, 'epoch'::timestamptz),
              'infinity'::timestamptz
          )
        ORDER BY timestamp DESC
        LIMIT %(source_limit)s
    )
    SELECT exchange, product_id, bucket AS timestamp,
           (array_agg(open ORDER BY timestamp))[1] AS open,
           max(high) AS high, min(low) AS low,
           (array_agg(close ORDER BY timestamp DESC))[1] AS close,
           sum(volume) AS volume,
           CASE WHEN count(trades) = count(*) THEN sum(trades)::bigint END AS trades,
           CASE WHEN count(vwap) = count(*) THEN
               sum(vwap * volume) / NULLIF(sum(volume), 0)
           END AS vwap
    FROM recent
    GROUP BY exchange, product_id, bucket
    ORDER BY bucket DESC
    LIMIT %(limit)s
"""


_POOL_SIZE = 4
_POOL_WAIT_SECONDS = 1.0


class _ReadPool:
    """A slot holds an idle connection or None until first use or after failure."""

    def __init__(self, dsn: str):
        self._dsn = dsn
        self._available = Condition()
        self._slots: list[psycopg2.extensions.connection | None] = [None] * _POOL_SIZE
        self._closed = False

    def _take(self) -> psycopg2.extensions.connection | None:
        with self._available:
            if not self._available.wait_for(lambda: self._closed or bool(self._slots), timeout=_POOL_WAIT_SECONDS):
                raise psycopg2.OperationalError("Database read pool exhausted")
            if self._closed:
                raise psycopg2.OperationalError("Database read pool closed")
            return self._slots.pop()

    def _put_back(self, connection: psycopg2.extensions.connection | None) -> None:
        with self._available:
            if not self._closed:
                self._slots.append(connection)
                self._available.notify()
                return
        if connection is not None:
            connection.close()

    def _connect(self) -> psycopg2.extensions.connection:
        options = psycopg2.extensions.parse_dsn(self._dsn).get("options", "")
        connection = psycopg2.connect(
            self._dsn,
            connect_timeout=3,
            options=f"{options} -c timezone=UTC -c statement_timeout=5000 -c default_transaction_read_only=on",
            keepalives_idle=10,
            keepalives_interval=3,
            keepalives_count=3,
        )
        connection.autocommit = True
        return connection

    @contextmanager
    def cursor(self):
        connection = self._take()
        # Never hold the pool lock across network operations.
        reusable = False
        try:
            if connection is None or connection.closed:
                connection = self._connect()
            with connection.cursor() as cursor:
                yield cursor
            reusable = not connection.closed
        finally:
            try:
                if not reusable and connection is not None:
                    connection.close()
            finally:
                self._put_back(connection if reusable else None)

    def close(self):
        with self._available:
            self._closed = True
            idle, self._slots = self._slots, []
            self._available.notify_all()
        for connection in idle:
            if connection is not None:
                connection.close()


class Database:
    """The writer migrates schema on startup. API readers never execute DDL."""

    def __init__(self, *, read_only: bool = False) -> None:
        self.connection_string = database_url()
        self._pool = _ReadPool(self.connection_string) if read_only else None
        if self._pool is None:
            self.connection = retry_policy(self.connect)()
            try:
                self.ensure_schema()
            except BaseException:
                self.disconnect()
                raise

    def connect(self) -> psycopg2.extensions.connection:
        connection = psycopg2.connect(self.connection_string, connect_timeout=3)
        connection.autocommit = True
        return connection

    def disconnect(self):
        if self._pool is not None:
            self._pool.close()
        else:
            self.connection.close()

    def _cursor(self):
        return self._pool.cursor() if self._pool is not None else self.connection.cursor()

    def ping(self) -> bool:
        """Check connectivity and schema permissions without requiring any rows."""
        try:
            with self._cursor() as cursor:
                cursor.execute(_MINUTES, {"exchange": "", "product": "", "before": None, "limit": 0})
            return True
        except psycopg2.Error:
            return False

    def ensure_schema(self) -> None:
        if self._pool is not None:
            raise psycopg2.InterfaceError("Database is read-only")
        with self.connection.cursor() as cursor:
            cursor.execute(
                """
                SET TIME ZONE 'UTC';

                -- Workers can start together, and two at once cannot create the same table.
                SELECT pg_advisory_xact_lock(hashtext('candles_1m schema'));

                CREATE TABLE IF NOT EXISTS candles_1m (
                    exchange TEXT NOT NULL DEFAULT 'coinbase',
                    product_id TEXT NOT NULL,
                    timestamp TIMESTAMPTZ NOT NULL,
                    open DOUBLE PRECISION NOT NULL,
                    high DOUBLE PRECISION NOT NULL,
                    low DOUBLE PRECISION NOT NULL,
                    close DOUBLE PRECISION NOT NULL,
                    volume DOUBLE PRECISION NOT NULL,
                    PRIMARY KEY (exchange, product_id, timestamp)
                );

                ALTER TABLE candles_1m
                ADD COLUMN IF NOT EXISTS exchange TEXT,
                ADD COLUMN IF NOT EXISTS trades BIGINT,
                ADD COLUMN IF NOT EXISTS vwap DOUBLE PRECISION;

                UPDATE candles_1m
                SET exchange = 'coinbase'
                WHERE exchange IS NULL;

                ALTER TABLE candles_1m
                ALTER COLUMN exchange SET DEFAULT 'coinbase';

                ALTER TABLE candles_1m
                ALTER COLUMN exchange SET NOT NULL;

                DO $$
                BEGIN
                    IF NOT EXISTS (
                        SELECT 1
                        FROM pg_constraint c
                        JOIN pg_attribute a_exchange
                            ON a_exchange.attrelid = c.conrelid
                            AND a_exchange.attname = 'exchange'
                            AND a_exchange.attnum = ANY(c.conkey)
                        WHERE c.conrelid = 'candles_1m'::regclass
                            AND c.contype = 'p'
                    ) THEN
                        ALTER TABLE candles_1m DROP CONSTRAINT IF EXISTS candles_1m_pkey;
                        ALTER TABLE candles_1m ADD PRIMARY KEY (exchange, product_id, timestamp);
                    END IF;
                END $$;
                """
            )

    def insert_candle(self, candle):
        if self._pool is not None:
            raise psycopg2.InterfaceError("Database is read-only")
        if self.connection.closed:
            self.connection = self.connect()  # One try. The caller owns the retries.
        with self.connection.cursor() as cursor:
            cursor.execute(
                """
                INSERT INTO candles_1m (exchange, product_id, timestamp, open, high, low, close, volume, trades, vwap)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (exchange, product_id, timestamp) DO NOTHING
                """,
                (
                    candle["exchange"],
                    candle["product_id"],
                    candle["timestamp"],
                    candle["open"],
                    candle["high"],
                    candle["low"],
                    candle["close"],
                    candle["volume"],
                    candle.get("trades"),
                    candle.get("vwap"),
                ),
            )

    def get_candles(
        self,
        product_id: str,
        limit: int = 100,
        exchange: str = "coinbase",
        *,
        resolution: str = "1m",
        before: datetime | None = None,
    ) -> list[dict]:
        if not 1 <= limit <= MAX_CANDLES:
            raise ValueError("Invalid candle limit")
        if before is not None and before.utcoffset() is None:
            raise ValueError("before must include a timezone")
        minutes = RESOLUTIONS[resolution]
        with self._cursor() as cursor:
            cursor.execute(
                _MINUTES if resolution == "1m" else _ROLLUP,
                {
                    "exchange": exchange,
                    "product": product_id,
                    "before": before,
                    "limit": limit,
                    "stride": timedelta(minutes=minutes),
                    "source_limit": limit * minutes,
                },
            )
            columns = [desc[0] for desc in cursor.description]
            return [dict(zip(columns, row, strict=True)) for row in cursor.fetchall()]
