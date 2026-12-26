CREATE TABLE IF NOT EXISTS candles_1m (
    exchange TEXT NOT NULL DEFAULT 'coinbase',
    product_id TEXT NOT NULL,
    timestamp TIMESTAMPTZ NOT NULL,
    open DOUBLE PRECISION NOT NULL,
    high DOUBLE PRECISION NOT NULL,
    low DOUBLE PRECISION NOT NULL,
    close DOUBLE PRECISION NOT NULL,
    volume DOUBLE PRECISION NOT NULL,
    trades BIGINT,
    vwap DOUBLE PRECISION,
    -- Why the candle may be wrong. It is complete if none of these holds and its minute is
    -- settled in feed_state. The API works that out, see services/database/database.py.
    gap BOOLEAN NOT NULL DEFAULT false,
    by_clock BOOLEAN NOT NULL DEFAULT false,
    late_trades BIGINT NOT NULL DEFAULT 0,
    -- The Kafka records it was made from: first_offset up to but not including next_offset.
    kafka_partition INTEGER,
    first_offset BIGINT,
    next_offset BIGINT,
    PRIMARY KEY (exchange, product_id, timestamp)
);

CREATE INDEX IF NOT EXISTS candles_1m_time ON candles_1m (timestamp);

-- Trades between these times may never have reached Flux.
CREATE TABLE IF NOT EXISTS feed_gaps (
    exchange TEXT NOT NULL,
    lost_from TIMESTAMPTZ NOT NULL,
    lost_to TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (exchange, lost_from)
);

-- How far each exchange has come: minutes before closed_to were closed by its own feed,
-- minutes before settled_to are not corrected any more.
CREATE TABLE IF NOT EXISTS feed_state (
    exchange TEXT NOT NULL,
    kafka_partition INTEGER NOT NULL,
    closed_to TIMESTAMPTZ NOT NULL,
    settled_to TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (exchange, kafka_partition)
);
