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


-- ── Benchmark latency metrics ───────────────────────────────────────────
CREATE TABLE IF NOT EXISTS benchmark_latencies (
    time          TIMESTAMPTZ     NOT NULL,
    stage         TEXT            NOT NULL,   -- e.g. redis_read, kafka_consumer_poll, end_to_end
    sample_count  INTEGER         NOT NULL,
    min_ms        DOUBLE PRECISION NOT NULL,
    max_ms        DOUBLE PRECISION NOT NULL,
    avg_ms        DOUBLE PRECISION NOT NULL,
    p50_ms        DOUBLE PRECISION NOT NULL,
    p99_ms        DOUBLE PRECISION NOT NULL,
    throughput    DOUBLE PRECISION NOT NULL,  -- samples / sec over the window
    window_s      DOUBLE PRECISION NOT NULL   -- reporting window length
);

SELECT create_hypertable('benchmark_latencies', 'time', chunk_time_interval => INTERVAL '1 day', if_not_exists => TRUE);
CREATE INDEX IF NOT EXISTS benchmark_latencies_stage_idx ON benchmark_latencies (stage, time DESC);
