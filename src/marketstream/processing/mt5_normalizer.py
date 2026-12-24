"""Normalization of validated MT5 contracts into Silver/Gold representations."""

from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal

from marketstream.contracts.mt5 import TickContract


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
