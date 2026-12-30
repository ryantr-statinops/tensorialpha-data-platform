"""Unit tests for MT5 TimescaleDB schema and idempotent upserts."""

from datetime import UTC, datetime
from decimal import Decimal

import pytest

from tensorialpha.contracts.mt5 import BarContract, TickContract, Timeframe
from tensorialpha.processing.mt5_normalizer import normalize_mt5_bar, normalize_mt5_tick
from tensorialpha.storage.timescale import (
    UPSERT_MT5_BAR_SQL,
    UPSERT_MT5_TICK_SQL,
    TimescaleWriter,
)


class _FakeConn:
    def __init__(self) -> None:
        self.calls: list[tuple[str, tuple | None]] = []

    async def execute(self, query: str, params: tuple | None = None) -> None:
        self.calls.append((query, params))


def _tick():
    return normalize_mt5_tick(
        TickContract(
            broker="mt5",
            symbol="XAUUSD",
            time_msc=1_700_000_000_000,
            bid=Decimal("2000.10"),
            ask=Decimal("2000.30"),
            received_at_utc=datetime(2026, 12, 24, 10, 0, tzinfo=UTC),
        ),
        ingested_at_utc=datetime(2026, 12, 24, 10, 0, 1, tzinfo=UTC),
    )


def _bar():
    return normalize_mt5_bar(
        BarContract(
            broker="mt5",
            symbol="EURUSD",
            timeframe=Timeframe.M5,
            open_time_ms=1_700_000_000_000,
            close_time_ms=1_700_000_300_000,
            open_price=Decimal("1.1000"),
            high_price=Decimal("1.1010"),
            low_price=Decimal("1.0990"),
            close_price=Decimal("1.1005"),
            tick_volume=10,
            received_at_utc=datetime(2026, 12, 24, 10, 0, tzinfo=UTC),
        ),
        ingested_at_utc=datetime(2026, 12, 24, 10, 0, 1, tzinfo=UTC),
    )


@pytest.mark.asyncio
async def test_ensure_schema_applies_mt5_migrations() -> None:
    conn = _FakeConn()
    writer = TimescaleWriter("postgresql://unused", conn=conn)

    await writer.ensure_schema()

    assert len(conn.calls) == 1
    ddl = conn.calls[0][0]
    assert "CREATE TABLE IF NOT EXISTS tick_silver" in ddl
    assert "CREATE TABLE IF NOT EXISTS candle_gold" in ddl
    assert "create_hypertable('tick_silver'" in ddl
    assert "create_hypertable('candle_gold'" in ddl


@pytest.mark.asyncio
async def test_upsert_mt5_tick_is_idempotent_and_binds_decimals() -> None:
    conn = _FakeConn()
    writer = TimescaleWriter("postgresql://unused", conn=conn)
    tick = _tick()

    await writer.upsert_mt5_tick(tick)
    await writer.upsert_mt5_tick(tick)

    assert len(conn.calls) == 2
    assert conn.calls[0][0] == UPSERT_MT5_TICK_SQL
    assert "ON CONFLICT (broker, symbol, time_msc, time_utc) DO NOTHING" in UPSERT_MT5_TICK_SQL
    params = conn.calls[0][1]
    assert params[0:5] == (
        "mt5",
        "XAUUSD",
        1_700_000_000_000,
        tick.time_utc,
        Decimal("2000.10"),
    )
    assert params[6] == Decimal("0.20")
    assert params[7] == Decimal("2000.20")


@pytest.mark.asyncio
async def test_upsert_mt5_bar_updates_on_conflict_and_binds_fields() -> None:
    conn = _FakeConn()
    writer = TimescaleWriter("postgresql://unused", conn=conn)
    bar = _bar()

    await writer.upsert_mt5_bar(bar)
    await writer.upsert_mt5_bar(bar)

    assert len(conn.calls) == 2
    assert conn.calls[0][0] == UPSERT_MT5_BAR_SQL
    assert "ON CONFLICT (broker, symbol, timeframe, open_time_utc) DO UPDATE" in UPSERT_MT5_BAR_SQL
    params = conn.calls[0][1]
    assert params[0:4] == ("mt5", "EURUSD", "M5", 1_700_000_000_000)
    assert params[7:11] == (
        Decimal("1.1000"),
        Decimal("1.1010"),
        Decimal("1.0990"),
        Decimal("1.1005"),
    )
    assert params[11] == 10
    assert params[14] is True


@pytest.mark.asyncio
async def test_mt5_upserts_require_connection() -> None:
    writer = TimescaleWriter("postgresql://unused")

    with pytest.raises(RuntimeError, match="not connected"):
        await writer.upsert_mt5_tick(_tick())
    with pytest.raises(RuntimeError, match="not connected"):
        await writer.upsert_mt5_bar(_bar())
