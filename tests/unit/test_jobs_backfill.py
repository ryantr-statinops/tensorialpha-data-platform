"""Unit tests for kline gap detection and idempotent REST backfill."""

from datetime import UTC, datetime
from decimal import Decimal
from unittest.mock import AsyncMock

import pytest

from marketstream.jobs.backfill import (
    backfill_missing_klines,
    find_missing_minute_epochs,
    rest_kline_to_candle,
)


@pytest.mark.unit
def test_find_missing_minute_epochs_detects_gaps() -> None:
    start = 1_700_000_040_000  # aligned to 60s? 1700000040000 % 60000 == 0
    existing = [start, start + 120_000]
    missing = find_missing_minute_epochs(existing, start, start + 180_000)
    assert missing == [start + 60_000]


@pytest.mark.unit
def test_rest_kline_to_candle_preserves_decimal_precision() -> None:
    raw = [
        1_700_000_040_000,
        "95000.12345678",
        "95100.00000000",
        "94900.00000000",
        "95050.50000000",
        "12.34567890",
        1_700_000_099_999,
        "1173456.78901234",
        42,
    ]
    candle = rest_kline_to_candle(raw, symbol="btcusdt")
    assert candle.symbol == "BTCUSDT"
    assert candle.open_price == Decimal("95000.12345678")
    assert candle.base_volume == Decimal("12.34567890")
    assert candle.trade_count == 42
    assert candle.is_closed is True


@pytest.mark.unit
async def test_backfill_missing_klines_upserts_only_missing_epochs() -> None:
    start_ms = 1_700_000_040_000
    start_utc = datetime.fromtimestamp(start_ms / 1000, tz=UTC)
    end_utc = datetime.fromtimestamp((start_ms + 180_000) / 1000, tz=UTC)

    mock_cursor = AsyncMock()
    mock_cursor.fetchall.return_value = [(start_ms,), (start_ms + 120_000,)]
    mock_conn = AsyncMock()
    mock_conn.execute.return_value = mock_cursor

    writer = AsyncMock()
    writer._conn = mock_conn

    rest_client = AsyncMock()
    rest_client.fetch_klines.return_value = [
        [
            start_ms + 60_000,
            "95000.00",
            "95010.00",
            "94990.00",
            "95005.00",
            "1.5",
            start_ms + 119_999,
            "142500.0",
            10,
        ]
    ]

    repaired = await backfill_missing_klines(
        writer=writer,
        rest_client=rest_client,
        symbol="BTCUSDT",
        start_utc=start_utc,
        end_utc=end_utc,
    )
    assert repaired == 1
    writer.upsert_candle.assert_awaited_once()


def _raw_kline(open_ms: int) -> list:
    return [
        open_ms,
        "95000.00",
        "95010.00",
        "94990.00",
        "95005.00",
        "1.5",
        open_ms + 59_999,
        "142500.0",
        10,
    ]


@pytest.mark.unit
async def test_backfill_splits_sparse_missing_epochs_into_separate_requests() -> None:
    start_ms = 1_700_000_040_000
    start_utc = datetime.fromtimestamp(start_ms / 1000, tz=UTC)
    end_utc = datetime.fromtimestamp((start_ms + 300_000) / 1000, tz=UTC)

    mock_cursor = AsyncMock()
    mock_cursor.fetchall.return_value = [
        (start_ms,),
        (start_ms + 120_000,),
        (start_ms + 240_000,),
    ]
    mock_conn = AsyncMock()
    mock_conn.execute.return_value = mock_cursor
    writer = AsyncMock()
    writer._conn = mock_conn

    rest_client = AsyncMock()
    rest_client.fetch_klines.side_effect = lambda **kwargs: [_raw_kline(kwargs["start_time_ms"])]

    repaired = await backfill_missing_klines(
        writer=writer,
        rest_client=rest_client,
        symbol="BTCUSDT",
        start_utc=start_utc,
        end_utc=end_utc,
    )

    assert repaired == 2
    assert rest_client.fetch_klines.await_count == 2
    assert writer.upsert_candle.await_count == 2


@pytest.mark.unit
async def test_backfill_chunks_gaps_larger_than_exchange_limit() -> None:
    start_ms = 1_700_000_040_000
    total_minutes = 1001
    start_utc = datetime.fromtimestamp(start_ms / 1000, tz=UTC)
    end_utc = datetime.fromtimestamp(
        (start_ms + total_minutes * 60_000) / 1000,
        tz=UTC,
    )

    mock_cursor = AsyncMock()
    mock_cursor.fetchall.return_value = []
    mock_conn = AsyncMock()
    mock_conn.execute.return_value = mock_cursor
    writer = AsyncMock()
    writer._conn = mock_conn

    rest_client = AsyncMock()
    rest_client.fetch_klines.side_effect = lambda **kwargs: [
        _raw_kline(kwargs["start_time_ms"] + offset * 60_000) for offset in range(kwargs["limit"])
    ]

    repaired = await backfill_missing_klines(
        writer=writer,
        rest_client=rest_client,
        symbol="BTCUSDT",
        start_utc=start_utc,
        end_utc=end_utc,
    )

    assert repaired == total_minutes
    assert rest_client.fetch_klines.await_count == 2
    limits = [call.kwargs["limit"] for call in rest_client.fetch_klines.await_args_list]
    assert limits == [1000, 1]
    assert writer.upsert_candle.await_count == total_minutes
