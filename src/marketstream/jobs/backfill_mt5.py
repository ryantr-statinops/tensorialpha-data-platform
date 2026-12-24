"""Idempotent MT5 history backfill jobs for ticks and bars."""

from __future__ import annotations

from collections.abc import Iterable
from datetime import UTC, datetime
from typing import Protocol, runtime_checkable

from marketstream.contracts.mt5 import Timeframe
from marketstream.ingestion.mt5_client import RawBar, RawTick
from marketstream.ingestion.mt5_mapper import map_bar, map_tick
from marketstream.processing.mt5_normalizer import normalize_mt5_bar, normalize_mt5_tick
from marketstream.storage.timescale import TimescaleWriter

DEFAULT_CHUNK_LIMIT = 1000


@runtime_checkable
class Mt5HistorySource(Protocol):
    """Narrow history-read interface required by MT5 backfill jobs."""

    async def fetch_bars(
        self,
        symbol: str,
        timeframe: Timeframe,
        start_time_utc: datetime,
        count: int,
    ) -> list[RawBar]:
        """Fetch up to ``count`` bars starting at ``start_time_utc``."""

    async def fetch_ticks(
        self,
        symbol: str,
        start_time_utc: datetime,
        count: int,
    ) -> list[RawTick]:
        """Fetch up to ``count`` ticks starting at ``start_time_utc``."""


def _require_utc(value: datetime, name: str) -> datetime:
    if value.tzinfo is None:
        raise ValueError(f"{name} must be timezone-aware (UTC)")
    return value.astimezone(UTC)


def _timeframe_step_ms(timeframe: Timeframe) -> int:
    seconds = timeframe.seconds
    if seconds is None:
        raise ValueError(f"Timeframe {timeframe.value} has no fixed duration; cannot backfill")
    return seconds * 1000


def expected_bar_open_times_ms(
    start_utc: datetime,
    end_utc: datetime,
    timeframe: Timeframe,
) -> list[int]:
    """Return expected MT5 bar open times in [start, end) for fixed timeframes."""
    start = _require_utc(start_utc, "start_utc")
    end = _require_utc(end_utc, "end_utc")
    if end <= start:
        return []
    step_ms = _timeframe_step_ms(timeframe)
    start_ms = int(start.timestamp() * 1000)
    end_ms = int(end.timestamp() * 1000)
    aligned_start = (start_ms // step_ms) * step_ms
    return [ts for ts in range(aligned_start, end_ms, step_ms) if ts >= start_ms]


def find_missing_bar_open_times(
    existing_open_times_ms: Iterable[int],
    expected_open_times_ms: Iterable[int],
) -> list[int]:
    """Return sorted expected bar opens that are absent from existing rows."""
    existing = set(existing_open_times_ms)
    return [ts for ts in expected_open_times_ms if ts not in existing]


def _group_contiguous_epochs(epochs: list[int], step_ms: int) -> list[list[int]]:
    runs: list[list[int]] = []
    for epoch_ms in epochs:
        if runs and epoch_ms == runs[-1][-1] + step_ms:
            runs[-1].append(epoch_ms)
        else:
            runs.append([epoch_ms])
    return runs


async def _fetch_existing_mt5_bar_open_times(
    writer: TimescaleWriter,
    *,
    broker: str,
    symbol: str,
    timeframe: Timeframe,
    start_utc: datetime,
    end_utc: datetime,
) -> list[int]:
    if writer._conn is None:
        raise RuntimeError("TimescaleWriter is not connected")
    query = """
        SELECT open_time_ms
        FROM candle_gold
        WHERE broker = %s
          AND symbol = %s
          AND timeframe = %s
          AND open_time_utc >= %s
          AND open_time_utc < %s
        ORDER BY open_time_ms ASC;
    """
    cursor = await writer._conn.execute(
        query,
        (broker.strip().lower(), symbol.upper(), str(timeframe), start_utc, end_utc),
    )
    rows = await cursor.fetchall()
    return [int(row[0]) for row in rows]


async def backfill_mt5_bars(
    writer: TimescaleWriter,
    history_source: Mt5HistorySource,
    *,
    symbol: str,
    timeframe: Timeframe,
    start_utc: datetime,
    end_utc: datetime,
    broker: str = "mt5",
    broker_timezone: str = "UTC",
    chunk_limit: int = DEFAULT_CHUNK_LIMIT,
) -> int:
    """Backfill missing MT5 bars into ``candle_gold`` idempotently.

    The job computes missing fixed-step bar opens in [start_utc, end_utc), fetches
    history in bounded chunks, validates/maps each raw bar, then upserts using the
    existing Timescale idempotent conflict key.
    """
    if chunk_limit <= 0:
        raise ValueError("chunk_limit must be > 0")
    start = _require_utc(start_utc, "start_utc")
    end = _require_utc(end_utc, "end_utc")
    if end <= start:
        return 0

    symbol_norm = symbol.upper()
    broker_norm = broker.strip().lower()
    expected = expected_bar_open_times_ms(start, end, timeframe)
    if not expected:
        return 0
    existing = await _fetch_existing_mt5_bar_open_times(
        writer,
        broker=broker_norm,
        symbol=symbol_norm,
        timeframe=timeframe,
        start_utc=start,
        end_utc=end,
    )
    missing = find_missing_bar_open_times(existing, expected)
    if not missing:
        return 0

    step_ms = _timeframe_step_ms(timeframe)
    repaired = 0
    for run in _group_contiguous_epochs(missing, step_ms):
        for offset in range(0, len(run), chunk_limit):
            chunk = run[offset : offset + chunk_limit]
            chunk_start = datetime.fromtimestamp(chunk[0] / 1000, tz=UTC)
            raw_bars = await history_source.fetch_bars(
                symbol_norm,
                timeframe,
                chunk_start,
                len(chunk),
            )
            missing_set = set(chunk)
            seen: set[int] = set()
            for raw in raw_bars:
                mapped = map_bar(
                    raw,
                    symbol=symbol_norm,
                    timeframe=timeframe,
                    broker=broker_norm,
                    broker_timezone=broker_timezone,
                    is_closed=True,
                )
                open_ms = mapped.open_time_ms
                if open_ms not in missing_set or open_ms in seen:
                    continue
                if open_ms < int(start.timestamp() * 1000) or open_ms >= int(
                    end.timestamp() * 1000
                ):
                    continue
                await writer.upsert_mt5_bar(normalize_mt5_bar(mapped))
                seen.add(open_ms)
                repaired += 1
    return repaired


async def _fetch_existing_mt5_tick_times(
    writer: TimescaleWriter,
    *,
    broker: str,
    symbol: str,
    start_utc: datetime,
    end_utc: datetime,
) -> list[int]:
    if writer._conn is None:
        raise RuntimeError("TimescaleWriter is not connected")
    query = """
        SELECT time_msc
        FROM tick_silver
        WHERE broker = %s
          AND symbol = %s
          AND time_utc >= %s
          AND time_utc < %s
        ORDER BY time_msc ASC;
    """
    cursor = await writer._conn.execute(
        query,
        (broker.strip().lower(), symbol.upper(), start_utc, end_utc),
    )
    rows = await cursor.fetchall()
    return [int(row[0]) for row in rows]


async def backfill_mt5_ticks(
    writer: TimescaleWriter,
    history_source: Mt5HistorySource,
    *,
    symbol: str,
    start_utc: datetime,
    end_utc: datetime,
    broker: str = "mt5",
    broker_timezone: str = "UTC",
    chunk_limit: int = DEFAULT_CHUNK_LIMIT,
) -> int:
    """Backfill MT5 ticks into ``tick_silver`` idempotently.

    Because tick spacing is irregular, this job walks the time window forward in
    bounded fetches, dedupes source rows by ``time_msc``, skips already-stored
    ticks, and upserts through the DB conflict key ``(broker, symbol, time_msc)``.
    """
    if chunk_limit <= 0:
        raise ValueError("chunk_limit must be > 0")
    start = _require_utc(start_utc, "start_utc")
    end = _require_utc(end_utc, "end_utc")
    if end <= start:
        return 0

    symbol_norm = symbol.upper()
    broker_norm = broker.strip().lower()
    existing = set(
        await _fetch_existing_mt5_tick_times(
            writer,
            broker=broker_norm,
            symbol=symbol_norm,
            start_utc=start,
            end_utc=end,
        )
    )

    start_ms = int(start.timestamp() * 1000)
    end_ms = int(end.timestamp() * 1000)
    cursor_ms = start_ms
    repaired = 0
    seen_source: set[int] = set()

    while cursor_ms < end_ms:
        cursor_utc = datetime.fromtimestamp(cursor_ms / 1000, tz=UTC)
        raw_ticks = await history_source.fetch_ticks(symbol_norm, cursor_utc, chunk_limit)
        if not raw_ticks:
            break

        max_seen_ms = cursor_ms
        progressed = False
        for raw in raw_ticks:
            mapped = map_tick(
                raw,
                symbol=symbol_norm,
                broker=broker_norm,
                broker_timezone=broker_timezone,
            )
            tick_ms = mapped.time_msc
            if tick_ms > max_seen_ms:
                max_seen_ms = tick_ms
            if tick_ms < start_ms or tick_ms >= end_ms:
                continue
            if tick_ms in seen_source or tick_ms in existing:
                continue
            await writer.upsert_mt5_tick(normalize_mt5_tick(mapped))
            seen_source.add(tick_ms)
            existing.add(tick_ms)
            repaired += 1
            progressed = True

        if max_seen_ms <= cursor_ms:
            cursor_ms += 1
        else:
            # Advance to the last seen millisecond; dedupe guards protect overlaps.
            next_cursor = max_seen_ms if progressed else max_seen_ms + 1
            cursor_ms = next_cursor if next_cursor > cursor_ms else cursor_ms + 1

        if len(raw_ticks) < chunk_limit and max_seen_ms < end_ms - 1:
            # Source exhausted before end of requested window.
            break

    return repaired
