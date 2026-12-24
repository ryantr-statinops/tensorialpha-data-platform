"""Unit tests for MT5 Silver/Gold normalization."""

from datetime import UTC, datetime
from decimal import Decimal

from marketstream.contracts.mt5 import TickContract
from marketstream.processing.mt5_normalizer import normalize_mt5_tick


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
