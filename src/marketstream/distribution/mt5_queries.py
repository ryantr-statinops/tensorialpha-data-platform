"""Read queries for MT5 Silver/Gold history served by the BFF."""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import datetime
from decimal import Decimal
from typing import Any, Protocol

import psycopg

from marketstream.contracts.mt5 import Timeframe
from marketstream.processing.mt5_normalizer import NormalizedMt5Bar

_BAR_COLUMNS = """
    broker, symbol, timeframe, open_time_ms, open_time_utc,
    close_time_ms, close_time_utc, open_price, high_price, low_price,
    close_price, tick_volume, real_volume, spread, is_closed, ingested_at_utc
"""


class Mt5QueryRepository(Protocol):
    async def fetch_bars(
        self,
        *,
        broker: str,
        symbol: str,
        timeframe: Timeframe,
        limit: int,
        start_utc: datetime | None = None,
        end_utc: datetime | None = None,
    ) -> list[NormalizedMt5Bar]: ...


def build_bar_history_query(
    *,
    broker: str,
    symbol: str,
    timeframe: Timeframe,
    limit: int,
    start_utc: datetime | None = None,
    end_utc: datetime | None = None,
) -> tuple[str, list[Any]]:
    """Build a parameterized, index-friendly candle history query."""
    clauses = ["broker = %s", "symbol = %s", "timeframe = %s"]
    params: list[Any] = [broker, symbol, str(timeframe)]
    if start_utc is not None:
        clauses.append("open_time_utc >= %s")
        params.append(start_utc)
    if end_utc is not None:
        clauses.append("open_time_utc < %s")
        params.append(end_utc)
    params.append(limit)
    sql = (
        f"SELECT {_BAR_COLUMNS} FROM candle_gold "
        f"WHERE {' AND '.join(clauses)} "
        "ORDER BY open_time_utc DESC LIMIT %s"
    )
    return sql, params


def _decimal(value: Any) -> Decimal:
    if isinstance(value, Decimal):
        return value
    return Decimal(str(value))


def _row_to_bar(row: tuple[Any, ...]) -> NormalizedMt5Bar:
    return NormalizedMt5Bar(
        broker=str(row[0]),
        symbol=str(row[1]),
        timeframe=Timeframe(str(row[2]).upper()),
        open_time_ms=int(row[3]),
        open_time_utc=row[4],
        close_time_ms=int(row[5]),
        close_time_utc=row[6],
        open_price=_decimal(row[7]),
        high_price=_decimal(row[8]),
        low_price=_decimal(row[9]),
        close_price=_decimal(row[10]),
        tick_volume=int(row[11]),
        real_volume=_decimal(row[12]),
        spread=int(row[13]),
        is_closed=bool(row[14]),
        ingested_at_utc=row[15],
    )


class TimescaleMt5Repository:
    """PostgreSQL/TimescaleDB repository for MT5 Gold bars."""

    def __init__(self, dsn: str, conn: Any = None) -> None:
        self.dsn = dsn
        self._conn = conn

    @asynccontextmanager
    async def _connection(self) -> AsyncIterator[Any]:
        if self._conn is not None:
            yield self._conn
            return
        conn = await psycopg.AsyncConnection.connect(self.dsn, autocommit=True)
        try:
            yield conn
        finally:
            await conn.close()

    async def fetch_bars(
        self,
        *,
        broker: str,
        symbol: str,
        timeframe: Timeframe,
        limit: int,
        start_utc: datetime | None = None,
        end_utc: datetime | None = None,
    ) -> list[NormalizedMt5Bar]:
        sql, params = build_bar_history_query(
            broker=broker,
            symbol=symbol,
            timeframe=timeframe,
            limit=limit,
            start_utc=start_utc,
            end_utc=end_utc,
        )
        async with self._connection() as conn:
            cursor = await conn.execute(sql, params)
            rows = await cursor.fetchall()
        bars = [_row_to_bar(tuple(row)) for row in rows]
        bars.reverse()
        return bars
