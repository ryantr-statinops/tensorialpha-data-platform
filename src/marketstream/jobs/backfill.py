"""Idempotent 1m kline gap-detection and REST backfill job."""

from collections.abc import Iterable
from datetime import datetime
from decimal import Decimal
from typing import Any

from marketstream.ingestion.rest_client import BinanceRestClient
from marketstream.processing.normalizer import NormalizedCandle, ms_to_utc
from marketstream.storage.timescale import TimescaleWriter

ONE_MINUTE_MS = 60_000


def find_missing_minute_epochs(
    existing_open_times_ms: Iterable[int],
    start_ms: int,
    end_ms: int,
) -> list[int]:
    """Return sorted 1m open_time_ms epochs missing in [start_ms, end_ms)."""
    if end_ms <= start_ms:
        return []
    aligned_start = (start_ms // ONE_MINUTE_MS) * ONE_MINUTE_MS
    existing = set(existing_open_times_ms)
    return [
        ts
        for ts in range(aligned_start, end_ms, ONE_MINUTE_MS)
        if ts >= start_ms and ts not in existing
    ]


def rest_kline_to_candle(
    raw_kline: list[Any],
    symbol: str = "BTCUSDT",
    interval: str = "1m",
    is_closed: bool = True,
) -> NormalizedCandle:
    """Convert a Binance REST /klines array into a NormalizedCandle using Decimal."""
    open_time_ms = int(raw_kline[0])
    return NormalizedCandle(
        symbol=symbol.upper(),
        interval=interval,
        open_time_ms=open_time_ms,
        open_time_utc=ms_to_utc(open_time_ms),
        close_time_ms=int(raw_kline[6]),
        open_price=Decimal(str(raw_kline[1])),
        high_price=Decimal(str(raw_kline[2])),
        low_price=Decimal(str(raw_kline[3])),
        close_price=Decimal(str(raw_kline[4])),
        base_volume=Decimal(str(raw_kline[5])),
        quote_volume=Decimal(str(raw_kline[7])),
        trade_count=int(raw_kline[8]),
        is_closed=is_closed,
    )


async def _fetch_existing_open_times(
    writer: TimescaleWriter,
    symbol: str,
    interval: str,
    start_utc: datetime,
    end_utc: datetime,
) -> list[int]:
    if writer._conn is None:
        raise RuntimeError("TimescaleWriter is not connected")
    query = """
        SELECT open_time_ms
        FROM ohlcv_candle_gold
        WHERE symbol = %s
          AND interval = %s
          AND open_time_utc >= %s
          AND open_time_utc < %s
        ORDER BY open_time_ms ASC;
    """
    cursor = await writer._conn.execute(query, (symbol.upper(), interval, start_utc, end_utc))
    rows = await cursor.fetchall()
    return [int(row[0]) for row in rows]


def _group_contiguous_epochs(epochs: list[int]) -> list[list[int]]:
    """Split sorted minute epochs into contiguous runs."""
    runs: list[list[int]] = []
    for epoch_ms in epochs:
        if runs and epoch_ms == runs[-1][-1] + ONE_MINUTE_MS:
            runs[-1].append(epoch_ms)
        else:
            runs.append([epoch_ms])
    return runs


async def _backfill_chunk(
    writer: TimescaleWriter,
    rest_client: BinanceRestClient,
    symbol: str,
    interval: str,
    chunk: list[int],
) -> int:
    raw_klines = await rest_client.fetch_klines(
        symbol=symbol,
        interval=interval,
        limit=len(chunk),
        start_time_ms=chunk[0],
        end_time_ms=chunk[-1] + ONE_MINUTE_MS - 1,
    )

    chunk_set = set(chunk)
    repaired = 0
    for raw in raw_klines:
        open_ms = int(raw[0])
        if open_ms not in chunk_set:
            continue
        candle = rest_kline_to_candle(raw, symbol=symbol, interval=interval, is_closed=True)
        await writer.upsert_candle(candle)
        repaired += 1
    return repaired


async def backfill_missing_klines(
    writer: TimescaleWriter,
    rest_client: BinanceRestClient,
    symbol: str,
    start_utc: datetime,
    end_utc: datetime,
    interval: str = "1m",
) -> int:
    """Detect missing 1m candles in TimescaleDB and backfill idempotently via REST."""
    start_ms = int(start_utc.timestamp() * 1000)
    end_ms = int(end_utc.timestamp() * 1000)
    existing = await _fetch_existing_open_times(writer, symbol, interval, start_utc, end_utc)
    missing = find_missing_minute_epochs(existing, start_ms, end_ms)
    if not missing:
        return 0

    repaired = 0
    for run in _group_contiguous_epochs(missing):
        for offset in range(0, len(run), 1000):
            chunk = run[offset : offset + 1000]
            repaired += await _backfill_chunk(writer, rest_client, symbol, interval, chunk)
    return repaired
