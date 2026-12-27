from contextlib import contextmanager
from datetime import datetime, timedelta
from threading import Condition

import psycopg2

from services.config import database_url
from services.utils import retry_policy

RESOLUTIONS = {"1m": 1, "5m": 5, "15m": 15, "1h": 60}
MAX_CANDLES = 1000

# Why a candle may be wrong. Empty exactly when it is complete.
_REASONS = """
    array_remove(ARRAY[
        CASE WHEN gap THEN 'gap' END,
        CASE WHEN late_trades > 0 THEN 'late' END,
        CASE WHEN by_clock THEN 'clock' END,
        CASE WHEN unchecked THEN 'unchecked' END,
        CASE WHEN unfinished THEN 'unfinished' END
    ], NULL) AS reasons
"""

_VALUES = "exchange, product_id, timestamp, open, high, low, close, volume, trades, vwap"


def _judged(rows: str) -> str:
    """Say of each of these rows of candles_1m whether it is complete.

    It is unfinished until its minute is settled, because until then a trade can still correct it. The worker
    notes that once for all markets of an exchange, in feed_state, and does not write every candle a second time.
    If the clock settled the minute before the feed's own word came that far, the candle has to wait for that word.
    A row that does not say which records it came from is from before anyone kept track.
    """
    return f"""
        SELECT {_VALUES}, cardinality(reasons) = 0 AS complete, late_trades, reasons
        FROM (
            SELECT *, {_REASONS}
            FROM (
                SELECT {_VALUES}, gap, late_trades, kafka_partition IS NULL AS unchecked,
                       by_clock OR closed_to < timestamp + interval '2 minutes' AND settled_to > timestamp AS by_clock,
                       COALESCE(settled_to <= timestamp, kafka_partition IS NOT NULL) AS unfinished
                FROM {rows} AS candles LEFT JOIN feed_state USING (exchange, kafka_partition)
            ) AS known
        ) AS explained
    """


# Every candle, for a check of the whole table.
ALL_MINUTES = _judged("candles_1m")

_NEWEST = """(
    SELECT * FROM candles_1m
    WHERE exchange = %(exchange)s AND product_id = %(product)s
      AND timestamp < COALESCE(%(before)s, 'infinity'::timestamptz)
    ORDER BY timestamp DESC
    LIMIT %(limit)s
)"""
_MINUTES = f"{_judged(_NEWEST)} ORDER BY timestamp DESC"

# The primary key supports a backwards scan. Each bucket can contain at most
# 'minutes' rows, so even a sparse series needs no more than limit * minutes
# inputs to cover the requested buckets in full.
#
# A minute without a row says nothing about itself, so a longer bar also asks
# feed_gaps and feed_state about the whole of its time.
_ROLLUP = f"""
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
    ), bars AS (
        SELECT exchange, product_id, bucket AS timestamp,
               (array_agg(open ORDER BY timestamp))[1] AS open,
               max(high) AS high, min(low) AS low,
               (array_agg(close ORDER BY timestamp DESC))[1] AS close,
               sum(volume) AS volume,
               CASE WHEN count(trades) = count(*) THEN sum(trades)::bigint END AS trades,
               CASE WHEN count(vwap) = count(*) THEN
                   sum(vwap * volume) / NULLIF(sum(volume), 0)
               END AS vwap,
               bool_or(gap) AS gap, bool_or(by_clock) AS by_clock, bool_or(kafka_partition IS NULL) AS unchecked,
               sum(late_trades)::bigint AS late_trades,
               (array_agg(kafka_partition ORDER BY timestamp DESC))[1] AS kafka_partition
        FROM recent
        GROUP BY exchange, product_id, bucket
        ORDER BY bucket DESC
        LIMIT %(limit)s
    ), judged AS (
        SELECT bars.exchange, product_id, timestamp, open, high, low, close, volume, trades, vwap,
               late_trades, unchecked,
               gap OR EXISTS (
                   SELECT FROM feed_gaps
                   WHERE feed_gaps.exchange = bars.exchange
                     AND lost_from < timestamp + %(stride)s AND lost_to >= timestamp
               ) AS gap,
               by_clock OR closed_to < timestamp + %(stride)s + interval '1 minute'
                   AND settled_to >= timestamp + %(stride)s AS by_clock,
               COALESCE(settled_to < timestamp + %(stride)s, kafka_partition IS NOT NULL) AS unfinished
        FROM bars
        LEFT JOIN feed_state USING (exchange, kafka_partition)
    )
    SELECT {_VALUES},
           cardinality(reasons) = 0 AS complete, late_trades, reasons
    FROM (SELECT *, {_REASONS} FROM judged) AS explained
    ORDER BY timestamp DESC
"""

# A candle is made of every trade of its minute in the Kafka records first_offset to next_offset - 1.
# So a candle from a range that holds the stored range has all of its trades, and only then may it
# replace it. A restarted worker that read only the end of a minute can never do that.
_INSERT = """
    INSERT INTO candles_1m AS stored (
        exchange, product_id, timestamp, open, high, low, close, volume, trades, vwap,
        kafka_partition, first_offset, next_offset, gap, by_clock
    )
    SELECT %(exchange)s, %(product_id)s, %(timestamp)s, %(open)s, %(high)s, %(low)s, %(close)s, %(volume)s,
           %(trades)s, %(vwap)s, %(kafka_partition)s, %(first_offset)s, %(next_offset)s,
           lost.gap, %(by_clock)s
    FROM (
        SELECT EXISTS (
            SELECT FROM feed_gaps
            WHERE exchange = %(exchange)s
              AND lost_from < %(timestamp)s::timestamptz + interval '1 minute' AND lost_to >= %(timestamp)s
        ) AS gap
    ) AS lost
    ON CONFLICT (exchange, product_id, timestamp)
"""
_KEY = "exchange = %(exchange)s AND product_id = %(product_id)s AND timestamp = %(timestamp)s"
_REPLACE = f"""
    {_INSERT} DO UPDATE SET
        open = EXCLUDED.open, high = EXCLUDED.high, low = EXCLUDED.low, close = EXCLUDED.close,
        volume = EXCLUDED.volume, trades = EXCLUDED.trades, vwap = EXCLUDED.vwap,
        first_offset = EXCLUDED.first_offset, next_offset = EXCLUDED.next_offset,
        late_trades = 0,
        gap = stored.gap OR EXCLUDED.gap,
        by_clock = stored.by_clock AND EXCLUDED.by_clock
    WHERE stored.kafka_partition = EXCLUDED.kafka_partition
      AND stored.first_offset >= EXCLUDED.first_offset AND stored.next_offset <= EXCLUDED.next_offset
"""
# Neither range holds the other, so each side can have trades that the other lacks.
_MARK_UNJOINABLE = f"""
    UPDATE candles_1m SET gap = true
    WHERE {_KEY}
      AND (kafka_partition <> %(kafka_partition)s
           OR first_offset < %(first_offset)s AND next_offset < %(next_offset)s
           OR first_offset > %(first_offset)s AND next_offset > %(next_offset)s)
"""
# Records before next_offset are in the candle or were counted before, so a replay counts nothing twice.
# Between two partitions offsets say nothing. A replay can then count twice, and the next _REPLACE forgets
# the count, so such a trade also leaves the mark that stays.
_COUNT_LATE = f"""
    UPDATE candles_1m SET
        late_trades = late_trades + (
            SELECT count(*) FROM unnest(%(offsets)s::bigint[]) AS late(at)
            WHERE at >= next_offset OR kafka_partition <> %(kafka_partition)s
        ),
        next_offset = CASE WHEN kafka_partition = %(kafka_partition)s THEN %(next_offset)s ELSE next_offset END,
        gap = gap OR kafka_partition <> %(kafka_partition)s
    WHERE {_KEY} AND (next_offset <= %(last)s OR kafka_partition <> %(kafka_partition)s)
"""

_UNTRACKED = {
    "trades": None,
    "vwap": None,
    "kafka_partition": None,
    "first_offset": None,
    "next_offset": None,
    "by_clock": False,
}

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

                -- A row that is already here gets no Kafka partition, and so counts as unchecked.
                ALTER TABLE candles_1m
                ADD COLUMN IF NOT EXISTS gap BOOLEAN NOT NULL DEFAULT false,
                ADD COLUMN IF NOT EXISTS by_clock BOOLEAN NOT NULL DEFAULT false,
                ADD COLUMN IF NOT EXISTS late_trades BIGINT NOT NULL DEFAULT 0,
                ADD COLUMN IF NOT EXISTS kafka_partition INTEGER,
                ADD COLUMN IF NOT EXISTS first_offset BIGINT,
                ADD COLUMN IF NOT EXISTS next_offset BIGINT;

                CREATE TABLE IF NOT EXISTS feed_gaps (
                    exchange TEXT NOT NULL,
                    lost_from TIMESTAMPTZ NOT NULL,
                    lost_to TIMESTAMPTZ NOT NULL,
                    PRIMARY KEY (exchange, lost_from)
                );

                CREATE TABLE IF NOT EXISTS feed_state (
                    exchange TEXT NOT NULL,
                    kafka_partition INTEGER NOT NULL,
                    closed_to TIMESTAMPTZ NOT NULL,
                    settled_to TIMESTAMPTZ NOT NULL,
                    PRIMARY KEY (exchange, kafka_partition)
                );
                """
            )
            # For marking the candles of all products when a connection was lost. In a transaction of its own:
            # the one above locks out readers, and a large table needs many seconds for the index.
            cursor.execute(
                """
                SELECT pg_advisory_xact_lock(hashtext('candles_1m schema'));
                CREATE INDEX IF NOT EXISTS candles_1m_time ON candles_1m (timestamp);
                """
            )

    def _write_cursor(self):
        if self._pool is not None:
            raise psycopg2.InterfaceError("Database is read-only")
        if self.connection.closed:
            self.connection = self.connect()  # One try. The caller owns the retries.
        return self.connection.cursor()

    def insert_candle(self, candle: dict) -> None:
        """Store a candle, or replace the stored one if this one was made from at least the same records.

        Without offsets it is stored as unchecked and replaces nothing.
        """
        row = {**_UNTRACKED, **candle}
        with self._write_cursor() as cursor:
            cursor.execute(_REPLACE, row)
            if cursor.rowcount == 0:
                cursor.execute(_MARK_UNJOINABLE, row)

    def add_late_trades(self, candle: dict, offsets: list[int]) -> None:
        """Count refused trades on their stored candle. If there is none, they are all there is: store them."""
        row = {**_UNTRACKED, **candle, "offsets": offsets, "last": max(offsets)}
        with self._write_cursor() as cursor:
            cursor.execute(f"{_INSERT} DO NOTHING", row)
            if cursor.rowcount == 0:
                cursor.execute(_COUNT_LATE, row)

    def insert_gap(self, exchange: str, lost_from: datetime, lost_to: datetime) -> None:
        """Trades of this time may be missing. Marks the stored candles, and insert_candle() marks later ones."""
        with self._write_cursor() as cursor:
            row = {"exchange": exchange, "from": lost_from, "to": lost_to}
            cursor.execute(
                """
                INSERT INTO feed_gaps AS known VALUES (%(exchange)s, %(from)s, %(to)s)
                ON CONFLICT (exchange, lost_from) DO UPDATE SET lost_to = GREATEST(known.lost_to, EXCLUDED.lost_to)
                """,
                row,
            )
            cursor.execute(
                """
                UPDATE candles_1m SET gap = true
                WHERE exchange = %(exchange)s AND NOT gap AND kafka_partition IS NOT NULL
                  AND timestamp > %(from)s::timestamptz - interval '1 minute' AND timestamp <= %(to)s
                """,
                row,
            )

    def save_feed_state(self, exchange: str, partition: int, closed_to: datetime, settled_to: datetime) -> None:
        with self._write_cursor() as cursor:
            cursor.execute(
                """
                INSERT INTO feed_state AS known VALUES (%s, %s, %s, %s)
                ON CONFLICT (exchange, kafka_partition) DO UPDATE SET
                    closed_to = GREATEST(known.closed_to, EXCLUDED.closed_to),
                    settled_to = GREATEST(known.settled_to, EXCLUDED.settled_to)
                """,
                (exchange, partition, closed_to, settled_to),
            )

    def load_feed_state(self) -> dict[tuple[str, int], tuple[datetime, datetime]]:
        """closed_to and settled_to of each exchange in each partition."""
        with self._write_cursor() as cursor:
            cursor.execute("SELECT exchange, kafka_partition, closed_to, settled_to FROM feed_state")
            return {(exchange, number): tuple(bounds) for exchange, number, *bounds in cursor.fetchall()}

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
