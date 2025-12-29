CREATE EXTENSION IF NOT EXISTS timescaledb;

CREATE TABLE IF NOT EXISTS quotes_used (
    id TEXT NOT NULL,
    time TIMESTAMPTZ NOT NULL,
    symbol TEXT NOT NULL,
    bid_price DECIMAL(20, 8) NOT NULL,
    ask_price DECIMAL(20, 8) NOT NULL,
    bid_size DECIMAL(20, 8) NOT NULL,
    ask_size DECIMAL(20, 8) NOT NULL
    -- PRIMARY KEY (time, id)
);

SELECT create_hypertable('quotes_used', 'time', chunk_time_interval => INTERVAL '1 day', if_not_exists => TRUE);
CREATE UNIQUE INDEX quotes_used_unique_idx ON quotes_used (time, symbol, id);
SELECT add_dimension('quotes_used', by_hash('symbol', 8));


CREATE TABLE IF NOT EXISTS trades_normalized (
    id TEXT NOT NULL,
    time TIMESTAMPTZ NOT NULL,
    symbol TEXT NOT NULL,
    price DECIMAL(20, 8) NOT NULL,
    size DECIMAL(20, 8) NOT NULL,
    mid_price DECIMAL(20, 8) NOT NULL,
    spread_bps DECIMAL(20, 8) NOT NULL,
    imbalance DECIMAL(20, 8) NOT NULL,
    microprice DECIMAL(20, 8) NOT NULL,
    trade_over_microprice DECIMAL(20, 8) NOT NULL,
    is_stale BOOLEAN NOT NULL
);

SELECT create_hypertable('trades_normalized', 'time', chunk_time_interval => INTERVAL '1 day', if_not_exists => TRUE);
CREATE UNIQUE INDEX trades_normalized_unique_idx ON trades_normalized (time, symbol, id);
SELECT add_dimension('trades_normalized', by_hash('symbol', 8));
