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
    PRIMARY KEY (exchange, product_id, timestamp)
);
