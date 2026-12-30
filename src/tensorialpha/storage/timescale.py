"""TimescaleDB Silver & Gold idempotent MT5 writer."""

from pathlib import Path
from typing import Any

import psycopg

from tensorialpha.processing.mt5_normalizer import NormalizedMt5Bar, NormalizedMt5Tick

UPSERT_MT5_TICK_SQL = """
INSERT INTO tick_silver (
    broker, symbol, time_msc, time_utc, bid, ask, spread,
    mid, last, volume, flags, ingested_at_utc
)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (broker, symbol, time_msc, time_utc) DO NOTHING;
"""

UPSERT_MT5_BAR_SQL = """
INSERT INTO candle_gold (
    broker, symbol, timeframe, open_time_ms, open_time_utc,
    close_time_ms, close_time_utc, open_price, high_price, low_price,
    close_price, tick_volume, real_volume, spread, is_closed, ingested_at_utc
)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (broker, symbol, timeframe, open_time_utc) DO UPDATE SET
    open_time_ms = EXCLUDED.open_time_ms,
    close_time_ms = EXCLUDED.close_time_ms,
    close_time_utc = EXCLUDED.close_time_utc,
    open_price = EXCLUDED.open_price,
    high_price = EXCLUDED.high_price,
    low_price = EXCLUDED.low_price,
    close_price = EXCLUDED.close_price,
    tick_volume = EXCLUDED.tick_volume,
    real_volume = EXCLUDED.real_volume,
    spread = EXCLUDED.spread,
    is_closed = EXCLUDED.is_closed;
"""


class TimescaleWriter:
    """Async PostgreSQL / TimescaleDB writer with idempotent Silver & Gold upserts."""

    def __init__(self, dsn: str, conn: Any = None) -> None:
        self.dsn = dsn
        self._conn = conn

    async def connect(self) -> None:
        if self._conn is None:
            self._conn = await psycopg.AsyncConnection.connect(self.dsn, autocommit=True)

    async def close(self) -> None:
        if self._conn is not None:
            await self._conn.close()

    async def ensure_schema(self) -> None:
        if self._conn is None:
            raise RuntimeError("TimescaleWriter is not connected")
        ddl = (Path(__file__).with_name("schema.sql")).read_text(encoding="utf-8")
        await self._conn.execute(ddl)

    async def upsert_mt5_tick(self, tick: NormalizedMt5Tick) -> None:
        if self._conn is None:
            raise RuntimeError("TimescaleWriter is not connected")
        await self._conn.execute(
            UPSERT_MT5_TICK_SQL,
            (
                tick.broker,
                tick.symbol,
                tick.time_msc,
                tick.time_utc,
                tick.bid,
                tick.ask,
                tick.spread,
                tick.mid,
                tick.last,
                tick.volume,
                tick.flags,
                tick.ingested_at_utc,
            ),
        )

    async def upsert_mt5_bar(self, bar: NormalizedMt5Bar) -> None:
        if self._conn is None:
            raise RuntimeError("TimescaleWriter is not connected")
        await self._conn.execute(
            UPSERT_MT5_BAR_SQL,
            (
                bar.broker,
                bar.symbol,
                str(bar.timeframe),
                bar.open_time_ms,
                bar.open_time_utc,
                bar.close_time_ms,
                bar.close_time_utc,
                bar.open_price,
                bar.high_price,
                bar.low_price,
                bar.close_price,
                bar.tick_volume,
                bar.real_volume,
                bar.spread,
                bar.is_closed,
                bar.ingested_at_utc,
            ),
        )
