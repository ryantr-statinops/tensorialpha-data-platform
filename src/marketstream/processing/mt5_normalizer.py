"""Normalization of validated MT5 contracts into Silver/Gold representations."""

from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal

from marketstream.contracts.mt5 import BarContract, TickContract, Timeframe


@dataclass(frozen=True, slots=True)
class NormalizedMt5Tick:
    """Normalized MT5 tick for Silver storage (UTC timestamps, Decimal values)."""

    broker: str
    symbol: str
    time_msc: int
    time_utc: datetime
    bid: Decimal
    ask: Decimal
    spread: Decimal
    mid: Decimal
    last: Decimal
    volume: Decimal
    flags: int
    ingested_at_utc: datetime


def normalize_mt5_tick(
    contract: TickContract, ingested_at_utc: datetime | None = None
) -> NormalizedMt5Tick:
    """Normalize a validated MT5 tick contract into Silver representation."""
    ingested = ingested_at_utc or datetime.now(UTC)
    return NormalizedMt5Tick(
        broker=contract.broker,
        symbol=contract.symbol,
        time_msc=contract.time_msc,
        time_utc=contract.event_time_utc,
        bid=contract.bid,
        ask=contract.ask,
        spread=contract.spread,
        mid=(contract.bid + contract.ask) / Decimal("2"),
        last=contract.last,
        volume=contract.volume,
        flags=contract.flags,
        ingested_at_utc=ingested,
    )


@dataclass(frozen=True, slots=True)
class NormalizedMt5Bar:
    """Normalized MT5 OHLC bar for Gold storage."""

    broker: str
    symbol: str
    timeframe: Timeframe
    open_time_ms: int
    open_time_utc: datetime
    close_time_ms: int
    close_time_utc: datetime
    open_price: Decimal
    high_price: Decimal
    low_price: Decimal
    close_price: Decimal
    tick_volume: int
    real_volume: Decimal
    spread: int
    is_closed: bool
    ingested_at_utc: datetime


def normalize_mt5_bar(
    contract: BarContract, ingested_at_utc: datetime | None = None
) -> NormalizedMt5Bar:
    """Normalize a validated MT5 bar contract into Gold representation."""
    ingested = ingested_at_utc or datetime.now(UTC)
    return NormalizedMt5Bar(
        broker=contract.broker,
        symbol=contract.symbol,
        timeframe=contract.timeframe,
        open_time_ms=contract.open_time_ms,
        open_time_utc=contract.open_time_utc,
        close_time_ms=contract.close_time_ms,
        close_time_utc=contract.close_time_utc,
        open_price=contract.open_price,
        high_price=contract.high_price,
        low_price=contract.low_price,
        close_price=contract.close_price,
        tick_volume=contract.tick_volume,
        real_volume=contract.real_volume,
        spread=contract.spread,
        is_closed=contract.is_closed,
        ingested_at_utc=ingested,
    )
