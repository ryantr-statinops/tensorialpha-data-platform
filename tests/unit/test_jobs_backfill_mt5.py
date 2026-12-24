"""Unit tests for MT5 bar/tick backfill jobs."""

from datetime import UTC, datetime
from decimal import Decimal
from unittest.mock import AsyncMock

import pytest

from marketstream.contracts.mt5 import Timeframe
from marketstream.ingestion.mt5_client import RawBar, RawTick
from marketstream.jobs.backfill_mt5 import (
    backfill_mt5_bars,
    backfill_mt5_ticks,
    expected_bar_open_times_ms,
    find_missing_bar_open_times,
)


def _mock_writer(
    existing_bar_opens: list[int] | None = None,
    existing_tick_times: list[int] | None = None,
):
    existing_bar_opens = existing_bar_opens or []
    existing_tick_times = existing_tick_times or []

    async def _execute(query, params):
        cursor = AsyncMock()
        if "FROM candle_gold" in query:
            cursor.fetchall.return_value = [(value,) for value in existing_bar_opens]
        elif "FROM tick_silver" in query:
            cursor.fetchall.return_value = [(value,) for value in existing_tick_times]
        else:
            cursor.fetchall.return_value = []
        return cursor

    conn = AsyncMock()
    conn.execute.side_effect = _execute
    writer = AsyncMock()
    writer._conn = conn
    return writer


@pytest.mark.unit
def test_expected_bar_open_times_aligns_to_timeframe_step() -> None:
    start = datetime(2026, 1, 1, 0, 1, tzinfo=UTC)
    end = datetime(2026, 1, 1, 0, 11, tzinfo=UTC)
    opens = expected_bar_open_times_ms(start, end, Timeframe.M5)
    assert opens == [
        int(datetime(2026, 1, 1, 0, 5, tzinfo=UTC).timestamp() * 1000),
        int(datetime(2026, 1, 1, 0, 10, tzinfo=UTC).timestamp() * 1000),
    ]


@pytest.mark.unit
def test_find_missing_bar_open_times_returns_only_missing() -> None:
    expected = [1000, 2000, 3000]
    assert find_missing_bar_open_times([2000], expected) == [1000, 3000]


@pytest.mark.unit
async def test_backfill_mt5_bars_chunks_and_is_idempotent_on_rerun() -> None:
    start = datetime(2026, 1, 1, 0, 0, tzinfo=UTC)
    end = datetime(2026, 1, 1, 0, 3, tzinfo=UTC)
    writer = _mock_writer(existing_bar_opens=[])

    source = AsyncMock()

    def _fetch_bars(symbol, timeframe, start_time_utc, count):
        base = int(start_time_utc.timestamp())
        return [
            RawBar(
                time=base + i * 60,
                open=Decimal("2000.0"),
                high=Decimal("2001.0"),
                low=Decimal("1999.0"),
                close=Decimal("2000.5"),
                tick_volume=10 + i,
                spread=2,
                real_volume=Decimal("1.0"),
            )
            for i in range(count)
        ]

    source.fetch_bars.side_effect = _fetch_bars

    repaired = await backfill_mt5_bars(
        writer,
        source,
        symbol="XAUUSD",
        timeframe=Timeframe.M1,
        start_utc=start,
        end_utc=end,
        broker="mt5",
        broker_timezone="UTC",
        chunk_limit=2,
    )

    assert repaired == 3
    assert source.fetch_bars.await_count == 2
    assert writer.upsert_mt5_bar.await_count == 3
    first_bar = writer.upsert_mt5_bar.await_args_list[0].args[0]
    assert first_bar.symbol == "XAUUSD"
    assert first_bar.timeframe == Timeframe.M1

    # rerun: no missing bars
    writer2 = _mock_writer(
        existing_bar_opens=[
            int(datetime(2026, 1, 1, 0, 0, tzinfo=UTC).timestamp() * 1000),
            int(datetime(2026, 1, 1, 0, 1, tzinfo=UTC).timestamp() * 1000),
            int(datetime(2026, 1, 1, 0, 2, tzinfo=UTC).timestamp() * 1000),
        ]
    )
    source2 = AsyncMock()
    repaired2 = await backfill_mt5_bars(
        writer2,
        source2,
        symbol="XAUUSD",
        timeframe=Timeframe.M1,
        start_utc=start,
        end_utc=end,
    )
    assert repaired2 == 0
    source2.fetch_bars.assert_not_awaited()


@pytest.mark.unit
async def test_backfill_mt5_bars_skips_out_of_window_and_duplicates() -> None:
    start = datetime(2026, 1, 1, 0, 0, tzinfo=UTC)
    end = datetime(2026, 1, 1, 0, 1, tzinfo=UTC)
    writer = _mock_writer(existing_bar_opens=[])
    source = AsyncMock()
    source.fetch_bars.return_value = [
        RawBar(
            time=int(start.timestamp()),
            open=Decimal("1"),
            high=Decimal("2"),
            low=Decimal("0.5"),
            close=Decimal("1.5"),
            tick_volume=1,
        ),
        RawBar(  # duplicate same open time
            time=int(start.timestamp()),
            open=Decimal("1"),
            high=Decimal("2"),
            low=Decimal("0.5"),
            close=Decimal("1.5"),
            tick_volume=2,
        ),
        RawBar(  # outside requested window
            time=int(datetime(2026, 1, 1, 0, 5, tzinfo=UTC).timestamp()),
            open=Decimal("1"),
            high=Decimal("2"),
            low=Decimal("0.5"),
            close=Decimal("1.5"),
            tick_volume=3,
        ),
    ]

    repaired = await backfill_mt5_bars(
        writer,
        source,
        symbol="EURUSD",
        timeframe=Timeframe.M1,
        start_utc=start,
        end_utc=end,
    )
    assert repaired == 1
    assert writer.upsert_mt5_bar.await_count == 1


@pytest.mark.unit
async def test_backfill_mt5_ticks_dedupes_and_respects_boundaries() -> None:
    start = datetime(2026, 1, 1, 0, 0, 0, tzinfo=UTC)
    end = datetime(2026, 1, 1, 0, 0, 2, tzinfo=UTC)
    start_ms = int(start.timestamp() * 1000)
    writer = _mock_writer(existing_tick_times=[start_ms])  # existing first ms
    source = AsyncMock()
    source.fetch_ticks.side_effect = [
        [
            RawTick(time_msc=start_ms, bid=Decimal("1.0"), ask=Decimal("1.1")),  # existing
            RawTick(time_msc=start_ms + 500, bid=Decimal("1.0"), ask=Decimal("1.1")),
            RawTick(time_msc=start_ms + 500, bid=Decimal("1.0"), ask=Decimal("1.1")),  # dup
            RawTick(time_msc=start_ms + 2500, bid=Decimal("1.0"), ask=Decimal("1.1")),  # out
        ],
        [],
    ]

    repaired = await backfill_mt5_ticks(
        writer,
        source,
        symbol="EURUSD",
        start_utc=start,
        end_utc=end,
        broker="mt5",
        broker_timezone="UTC",
        chunk_limit=10,
    )

    assert repaired == 1
    writer.upsert_mt5_tick.assert_awaited_once()
    saved = writer.upsert_mt5_tick.await_args.args[0]
    assert saved.time_msc == start_ms + 500
    assert saved.symbol == "EURUSD"


@pytest.mark.unit
async def test_backfill_mt5_ticks_rerun_is_idempotent() -> None:
    start = datetime(2026, 1, 1, 0, 0, 0, tzinfo=UTC)
    end = datetime(2026, 1, 1, 0, 0, 1, tzinfo=UTC)
    start_ms = int(start.timestamp() * 1000)
    writer = _mock_writer(existing_tick_times=[start_ms, start_ms + 100])
    source = AsyncMock()
    source.fetch_ticks.return_value = [
        RawTick(time_msc=start_ms, bid=Decimal("1.0"), ask=Decimal("1.1")),
        RawTick(time_msc=start_ms + 100, bid=Decimal("1.0"), ask=Decimal("1.1")),
    ]

    repaired = await backfill_mt5_ticks(
        writer,
        source,
        symbol="XAUUSD",
        start_utc=start,
        end_utc=end,
    )
    assert repaired == 0
    writer.upsert_mt5_tick.assert_not_awaited()
