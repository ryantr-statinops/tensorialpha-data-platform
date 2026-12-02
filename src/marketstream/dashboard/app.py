"""Streamlit realtime market and L2 order book visualizer for MarketStream."""

import os
from pathlib import Path

import pandas as pd
import psycopg
import streamlit as st

from marketstream.config import load_settings


def _get_dsn() -> str:
    env_dsn = os.getenv("MARKETSTREAM_STORAGE__TIMESCALEDB_DSN")
    if env_dsn:
        return env_dsn
    cfg_path = Path("configs/settings.example.yaml")
    return load_settings(cfg_path if cfg_path.exists() else None).storage.timescaledb_dsn


def load_recent_trades(dsn: str, limit: int = 50) -> pd.DataFrame:
    query = """
        SELECT trade_id, symbol, price, quantity, quote_quantity, is_buyer_maker, trade_time_utc
        FROM trade_silver
        ORDER BY trade_time_utc DESC
        LIMIT %s;
    """
    with psycopg.connect(dsn) as conn:
        return pd.read_sql(query, conn, params=(limit,))


def load_recent_candles(dsn: str, limit: int = 60) -> pd.DataFrame:
    query = """
        SELECT open_time_utc, open_price, high_price, low_price, close_price, base_volume, is_closed
        FROM ohlcv_candle_gold
        WHERE symbol = 'BTCUSDT' AND interval = '1m'
        ORDER BY open_time_utc DESC
        LIMIT %s;
    """
    with psycopg.connect(dsn) as conn:
        return pd.read_sql(query, conn, params=(limit,))


def load_latest_orderbook(dsn: str) -> pd.DataFrame:
    query = """
        SELECT snapshot_time_utc, last_update_id, best_bid_price, best_ask_price,
               spread, mid_price, top_10_bids, top_10_asks, sync_status
        FROM order_book_snapshot_gold
        WHERE symbol = 'BTCUSDT'
        ORDER BY snapshot_time_utc DESC
        LIMIT 1;
    """
    with psycopg.connect(dsn) as conn:
        return pd.read_sql(query, conn)


def main() -> None:
    st.set_page_config(page_title="MarketStream · BTCUSDT Live", layout="wide")
    st.title("MarketStream · BTCUSDT Realtime Market Data")

    dsn = _get_dsn()
    try:
        ob = load_latest_orderbook(dsn)
        trades = load_recent_trades(dsn)
        candles = load_recent_candles(dsn)
    except Exception as exc:
        st.warning(f"Waiting for TimescaleDB connection or initial tables: {exc}")
        return

    if not ob.empty:
        row = ob.iloc[0]
        c1, c2, c3, c4 = st.columns(4)
        c1.metric("Best Bid", str(row["best_bid_price"]))
        c2.metric("Best Ask", str(row["best_ask_price"]))
        c3.metric("Spread", str(row["spread"]))
        c4.metric("Sync Status", str(row["sync_status"]))

        col_bid, col_ask = st.columns(2)
        with col_bid:
            st.subheader("Top 10 Bids")
            st.dataframe(pd.DataFrame(row["top_10_bids"], columns=["Price", "Qty"]))
        with col_ask:
            st.subheader("Top 10 Asks")
            st.dataframe(pd.DataFrame(row["top_10_asks"], columns=["Price", "Qty"]))

    st.subheader("1m OHLCV Candles")
    if not candles.empty:
        st.dataframe(candles, use_container_width=True)

    st.subheader("Recent Trades (Silver)")
    if not trades.empty:
        st.dataframe(trades, use_container_width=True)


if __name__ == "__main__":
    main()
