"""Transport-agnostic MT5 client protocol and raw record DTOs.

Concrete adapters (mt5linux RPC over Wine, replay fixtures, test doubles)
implement :class:`Mt5Client`; downstream code (mapper, pollers, jobs) only
depends on this protocol and the raw DTOs below. Timestamps in DTOs keep the
broker's wall-clock encoding (``time_msc`` for ticks, epoch seconds ``time``
for bars); conversion to UTC happens in ``mt5_mapper``.
"""

from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from typing import Protocol, runtime_checkable

from marketstream.contracts.mt5 import Timeframe


class Mt5Error(Exception):
    """Base error for MT5 client operations."""


class Mt5ConnectionError(Mt5Error):
    """Raised when the MT5 terminal cannot be reached or is not logged in."""


@dataclass(frozen=True, slots=True)
class RawTick:
    """Raw MT5 tick record (broker wall-clock milliseconds)."""

    time_msc: int
    bid: Decimal
    ask: Decimal
    last: Decimal = Decimal("0")
    volume: Decimal = Decimal("0")
    flags: int = 0


@dataclass(frozen=True, slots=True)
class RawBar:
    """Raw MT5 rate record; ``time`` is broker wall-clock epoch seconds."""

    time: int
    open: Decimal
    high: Decimal
    low: Decimal
    close: Decimal
    tick_volume: int
    spread: int = 0
    real_volume: Decimal = Decimal("0")


@dataclass(frozen=True, slots=True)
class RawSymbolInfo:
    """Raw MT5 ``symbol_info`` record for one instrument."""

    name: str
    description: str
    digits: int
    point: Decimal
    trade_tick_size: Decimal
    trade_tick_value: Decimal
    trade_contract_size: Decimal
    volume_min: Decimal
    volume_max: Decimal
    volume_step: Decimal
    currency_profit: str = ""
    currency_margin: str = ""


@runtime_checkable
class Mt5Client(Protocol):
    """Async interface every MT5 data source must implement."""

    async def connect(self) -> None:
        """Connect to (or initialize) the MT5 terminal/session."""
        ...

    async def disconnect(self) -> None:
        """Release the MT5 session; safe to call when not connected."""
        ...

    async def list_symbols(self) -> list[RawSymbolInfo]:
        """Return contract specifications for available symbols."""
        ...

    async def symbol_info(self, symbol: str) -> RawSymbolInfo | None:
        """Return the specification for one symbol, or ``None`` if unknown."""
        ...

    async def fetch_ticks(self, symbol: str, start_time_utc: datetime, count: int) -> list[RawTick]:
        """Fetch up to ``count`` ticks starting at ``start_time_utc``."""
        ...

    async def fetch_bars(
        self,
        symbol: str,
        timeframe: Timeframe,
        start_time_utc: datetime,
        count: int,
    ) -> list[RawBar]:
        """Fetch up to ``count`` bars starting at ``start_time_utc``."""
        ...
