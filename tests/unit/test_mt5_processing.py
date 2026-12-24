"""Unit tests for MT5 Silver/Gold normalization."""

from datetime import UTC, datetime
from decimal import Decimal

import pytest

from marketstream.contracts.mt5 import BarContract, TickContract, Timeframe
from marketstream.processing.mt5_normalizer import (
    NormalizedMt5Bar,
    NormalizedMt5Tick,
    normalize_mt5_bar,
    normalize_mt5_tick,
)
from marketstream.processing.mt5_processor import Mt5EventProcessor


def _tick() -> TickContract:
    return TickContract(
        broker="mt5",
        symbol="XAUUSD",
        time_msc=1_700_000_000_000,
        bid=Decimal("2000.10"),
        ask=Decimal("2000.30"),
        last=Decimal("2000.20"),
        volume=Decimal("1.5"),
        flags=6,
        received_at_utc=datetime(2026, 12, 24, 10, 0, tzinfo=UTC),
    )


def test_normalize_mt5_tick_produces_decimal_spread_and_mid() -> None:
    ingested = datetime(2026, 12, 24, 10, 0, 1, tzinfo=UTC)
    tick = normalize_mt5_tick(_tick(), ingested_at_utc=ingested)

    assert tick.broker == "mt5"
    assert tick.symbol == "XAUUSD"
    assert tick.time_msc == 1_700_000_000_000
    assert tick.time_utc == datetime(2023, 11, 14, 22, 13, 20, tzinfo=UTC)
    assert tick.bid == Decimal("2000.10")
    assert tick.ask == Decimal("2000.30")
    assert tick.spread == Decimal("0.20")
    assert tick.mid == Decimal("2000.20")
    assert tick.last == Decimal("2000.20")
    assert tick.volume == Decimal("1.5")
    assert tick.flags == 6
    assert tick.ingested_at_utc == ingested


def _bar() -> BarContract:
    return BarContract(
        broker="mt5",
        symbol="XAUUSD",
        timeframe=Timeframe.M5,
        open_time_ms=1_700_000_000_000,
        close_time_ms=1_700_000_300_000,
        open_price=Decimal("2000.00"),
        high_price=Decimal("2001.00"),
        low_price=Decimal("1999.50"),
        close_price=Decimal("2000.50"),
        tick_volume=120,
        real_volume=Decimal("4.0"),
        spread=20,
        is_closed=True,
        received_at_utc=datetime(2026, 12, 24, 10, 0, tzinfo=UTC),
    )


def test_normalize_mt5_bar_produces_utc_times_and_decimals() -> None:
    ingested = datetime(2026, 12, 24, 10, 0, 5, tzinfo=UTC)
    bar = normalize_mt5_bar(_bar(), ingested_at_utc=ingested)

    assert bar.broker == "mt5"
    assert bar.symbol == "XAUUSD"
    assert bar.timeframe is Timeframe.M5
    assert bar.open_time_ms == 1_700_000_000_000
    assert bar.close_time_ms == 1_700_000_300_000
    assert bar.open_time_utc == datetime(2023, 11, 14, 22, 13, 20, tzinfo=UTC)
    assert bar.close_time_utc == datetime(2023, 11, 14, 22, 18, 20, tzinfo=UTC)
    assert bar.open_price == Decimal("2000.00")
    assert bar.high_price == Decimal("2001.00")
    assert bar.low_price == Decimal("1999.50")
    assert bar.close_price == Decimal("2000.50")
    assert bar.tick_volume == 120
    assert bar.real_volume == Decimal("4.0")
    assert bar.spread == 20
    assert bar.is_closed is True
    assert bar.ingested_at_utc == ingested


class _FakeBronze:
    def __init__(self) -> None:
        self.envelopes: list[dict] = []

    def write_mt5_envelope(self, envelope: dict) -> None:
        self.envelopes.append(envelope)
        return None


class _FakeTimescale:
    def __init__(self) -> None:
        self.ticks: list[NormalizedMt5Tick] = []
        self.bars: list[NormalizedMt5Bar] = []

    async def upsert_mt5_tick(self, tick: NormalizedMt5Tick) -> None:
        self.ticks.append(tick)

    async def upsert_mt5_bar(self, bar: NormalizedMt5Bar) -> None:
        self.bars.append(bar)


@pytest.mark.asyncio
async def test_mt5_event_processor_routes_tick_and_bar() -> None:
    bronze = _FakeBronze()
    timescale = _FakeTimescale()
    processor = Mt5EventProcessor(bronze=bronze, timescale=timescale)
    ingested = datetime(2026, 12, 24, 10, 0, 5, tzinfo=UTC)

    tick_result = await processor.process_envelope(
        {
            "stream_type": "tick",
            "payload": {
                "broker": "mt5",
                "symbol": "XAUUSD",
                "time_msc": 1_700_000_000_000,
                "bid": "2000.10",
                "ask": "2000.30",
                "received_at_utc": ingested.isoformat(),
            },
        },
        ingested_at_utc=ingested,
    )
    bar_result = await processor.process_envelope(
        {
            "stream_type": "bar",
            "payload": {
                "broker": "mt5",
                "symbol": "EURUSD",
                "timeframe": "M5",
                "open_time_ms": 1_700_000_000_000,
                "close_time_ms": 1_700_000_300_000,
                "open_price": "1.10000",
                "high_price": "1.10100",
                "low_price": "1.09900",
                "close_price": "1.10050",
                "tick_volume": 10,
                "received_at_utc": ingested.isoformat(),
            },
        },
        ingested_at_utc=ingested,
    )

    assert isinstance(tick_result, NormalizedMt5Tick)
    assert isinstance(bar_result, NormalizedMt5Bar)
    assert len(bronze.envelopes) == 2
    assert [t.symbol for t in timescale.ticks] == ["XAUUSD"]
    assert [(b.symbol, b.timeframe) for b in timescale.bars] == [("EURUSD", Timeframe.M5)]


@pytest.mark.asyncio
async def test_mt5_event_processor_drops_invalid_envelope() -> None:
    bronze = _FakeBronze()
    timescale = _FakeTimescale()
    processor = Mt5EventProcessor(bronze=bronze, timescale=timescale)

    result = await processor.process_envelope({"stream_type": "tick", "payload": {}})

    assert result is None
    assert bronze.envelopes == []
    assert timescale.ticks == []
