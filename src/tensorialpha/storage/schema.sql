CREATE EXTENSION IF NOT EXISTS timescaledb;

CREATE TABLE IF NOT EXISTS tick_silver (
    broker TEXT NOT NULL,
    symbol TEXT NOT NULL,
    time_msc BIGINT NOT NULL,
    time_utc TIMESTAMPTZ NOT NULL,
    bid NUMERIC(18, 8) NOT NULL,
    ask NUMERIC(18, 8) NOT NULL,
    spread NUMERIC(18, 8) NOT NULL,
    mid NUMERIC(18, 8) NOT NULL,
    last NUMERIC(18, 8) NOT NULL,
    volume NUMERIC(18, 8) NOT NULL,
    flags INTEGER NOT NULL,
    ingested_at_utc TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (broker, symbol, time_msc, time_utc)
);

SELECT create_hypertable('tick_silver', 'time_utc', if_not_exists => TRUE);

CREATE INDEX IF NOT EXISTS tick_silver_symbol_time_utc_idx
    ON tick_silver (symbol, time_utc DESC);

CREATE TABLE IF NOT EXISTS candle_gold (
    broker TEXT NOT NULL,
    symbol TEXT NOT NULL,
    timeframe TEXT NOT NULL,
    open_time_ms BIGINT NOT NULL,
    open_time_utc TIMESTAMPTZ NOT NULL,
    close_time_ms BIGINT NOT NULL,
    close_time_utc TIMESTAMPTZ NOT NULL,
    open_price NUMERIC(18, 8) NOT NULL,
    high_price NUMERIC(18, 8) NOT NULL,
    low_price NUMERIC(18, 8) NOT NULL,
    close_price NUMERIC(18, 8) NOT NULL,
    tick_volume BIGINT NOT NULL,
    real_volume NUMERIC(24, 8) NOT NULL,
    spread NUMERIC(18, 8) NOT NULL,
    is_closed BOOLEAN NOT NULL,
    ingested_at_utc TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (broker, symbol, timeframe, open_time_utc)
);

SELECT create_hypertable('candle_gold', 'open_time_utc', if_not_exists => TRUE);

CREATE INDEX IF NOT EXISTS candle_gold_symbol_timeframe_time_idx
    ON candle_gold (symbol, timeframe, open_time_utc DESC);
