"""Integration tests verifying Bronze append-only writes and MT5 idempotency."""

from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

import pytest

from marketstream.processing.mt5_processor import Mt5EventProcessor
from marketstream.storage.bronze import (
    MT5_PARTITION_COLUMNS,
    BronzeParquetReader,
    BronzeParquetWriter,
)
from marketstream.storage.timescale import (
    UPSERT_MT5_BAR_SQL,
    UPSERT_MT5_TICK_SQL,
    TimescaleWriter,
)

_INGESTED = datetime(2026, 12, 24, 10, 0, 5, tzinfo=UTC)


def _tick_envelope() -> dict:
    return {
        "event_id": "mt5-tick-1",
        "source": "mt5",
        "symbol": "XAUUSD",
        "stream_type": "tick",
        "ingested_at_utc": _INGESTED.isoformat(),
        "payload": {
            "broker": "mt5",
            "symbol": "XAUUSD",
            "time_msc": 1_700_000_000_000,
            "bid": "2000.10",
            "ask": "2000.30",
            "received_at_utc": _INGESTED.isoformat(),
        },
    }


def _bar_envelope(close_price: str = "2000.50") -> dict:
    return {
        "event_id": "mt5-bar-1",
        "source": "mt5",
        "symbol": "XAUUSD",
        "stream_type": "bar",
        "ingested_at_utc": _INGESTED.isoformat(),
        "payload": {
            "broker": "mt5",
            "symbol": "XAUUSD",
            "timeframe": "M5",
            "open_time_ms": 1_700_000_000_000,
            "close_time_ms": 1_700_000_300_000,
            "open_price": "2000.00",
            "high_price": "2001.00",
            "low_price": "1999.50",
            "close_price": close_price,
            "tick_volume": 120,
            "received_at_utc": _INGESTED.isoformat(),
        },
    }


class _InMemoryIdempotentConn:
    """Simulates TimescaleDB ON CONFLICT DO NOTHING / DO UPDATE semantics."""

    def __init__(self) -> None:
        self.ticks: dict[tuple, tuple] = {}
        self.bars: dict[tuple, tuple] = {}

    async def execute(self, sql: str, params: tuple = ()) -> None:
        if sql == UPSERT_MT5_TICK_SQL:
            key = (params[0], params[1], params[2])  # (broker, symbol, time_msc)
            if key not in self.ticks:
                self.ticks[key] = params
        elif sql == UPSERT_MT5_BAR_SQL:
            key = (params[0], params[1], params[2], params[4])
            self.bars[key] = params

    async def close(self) -> None:
        return None


class _CountingBronzeSink:
    def __init__(self) -> None:
        self.envelopes: list[dict] = []

    def write_mt5_envelope(self, envelope: dict) -> None:
        self.envelopes.append(envelope)
        return None


@pytest.mark.integration
@pytest.mark.asyncio
async def test_mt5_double_processing_is_idempotent(tmp_path: Path) -> None:
    # Bronze: each MT5 envelope appends one immutable Parquet record.
    bronze = BronzeParquetWriter(tmp_path, partition_columns=MT5_PARTITION_COLUMNS)
    bronze.write_mt5_envelope(_tick_envelope())
    bronze.write_mt5_envelope(_bar_envelope())
    assert len(BronzeParquetReader(tmp_path).iter_envelopes()) == 2

    # Silver/Gold: processing the same envelopes twice must not duplicate
    # ticks (DO NOTHING) and must update bars in place (DO UPDATE).
    conn = _InMemoryIdempotentConn()
    writer = TimescaleWriter("postgresql://unused", conn=conn)
    sink = _CountingBronzeSink()
    processor = Mt5EventProcessor(bronze=sink, timescale=writer)

    for _ in range(2):
        await processor.process_envelope(_tick_envelope(), ingested_at_utc=_INGESTED)
        await processor.process_envelope(_bar_envelope(), ingested_at_utc=_INGESTED)
    await processor.process_envelope(
        _bar_envelope(close_price="2000.75"), ingested_at_utc=_INGESTED
    )

    assert len(sink.envelopes) == 5
    assert len(conn.ticks) == 1
    assert len(conn.bars) == 1

    stored_tick = next(iter(conn.ticks.values()))
    assert isinstance(stored_tick[4], Decimal)
    assert stored_tick[4] == Decimal("2000.10")
    assert stored_tick[6] == Decimal("0.20")

    stored_bar = next(iter(conn.bars.values()))
    assert stored_bar[10] == Decimal("2000.75")  # close_price updated on conflict
