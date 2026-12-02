CREATE EXTENSION IF NOT EXISTS timescaledb;

CREATE TABLE IF NOT EXISTS trade_silver (
    trade_id BIGINT NOT NULL,
    symbol TEXT NOT NULL,
    price NUMERIC(18, 8) NOT NULL,
    quantity NUMERIC(18, 8) NOT NULL,
    quote_quantity NUMERIC(24, 8) NOT NULL,
    is_buyer_maker BOOLEAN NOT NULL,
    trade_time_ms BIGINT NOT NULL,
    trade_time_utc TIMESTAMPTZ NOT NULL,
    ingested_at_utc TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (symbol, trade_id, trade_time_utc)
);

SELECT create_hypertable('trade_silver', 'trade_time_utc', if_not_exists => TRUE);

CREATE TABLE IF NOT EXISTS ohlcv_candle_gold (
    symbol TEXT NOT NULL,
    interval TEXT NOT NULL,
    open_time_ms BIGINT NOT NULL,
    open_time_utc TIMESTAMPTZ NOT NULL,
    close_time_ms BIGINT NOT NULL,
    open_price NUMERIC(18, 8) NOT NULL,
    high_price NUMERIC(18, 8) NOT NULL,
    low_price NUMERIC(18, 8) NOT NULL,
    close_price NUMERIC(18, 8) NOT NULL,
    base_volume NUMERIC(18, 8) NOT NULL,
    quote_volume NUMERIC(24, 8) NOT NULL,
    trade_count INTEGER NOT NULL,
    is_closed BOOLEAN NOT NULL,
    PRIMARY KEY (symbol, interval, open_time_utc)
);

SELECT create_hypertable('ohlcv_candle_gold', 'open_time_utc', if_not_exists => TRUE);

CREATE TABLE IF NOT EXISTS order_book_snapshot_gold (
    snapshot_id TEXT NOT NULL,
    symbol TEXT NOT NULL,
    last_update_id BIGINT NOT NULL,
    snapshot_time_utc TIMESTAMPTZ NOT NULL,
    best_bid_price NUMERIC(18, 8) NOT NULL,
    best_bid_qty NUMERIC(18, 8) NOT NULL,
    best_ask_price NUMERIC(18, 8) NOT NULL,
    best_ask_qty NUMERIC(18, 8) NOT NULL,
    spread NUMERIC(18, 8) NOT NULL,
    mid_price NUMERIC(18, 8) NOT NULL,
    top_10_bids JSONB NOT NULL,
    top_10_asks JSONB NOT NULL,
    sync_status TEXT NOT NULL,
    PRIMARY KEY (symbol, snapshot_id, snapshot_time_utc)
);

SELECT create_hypertable('order_book_snapshot_gold', 'snapshot_time_utc', if_not_exists => TRUE);
