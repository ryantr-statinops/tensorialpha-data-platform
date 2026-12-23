"""Map raw MT5 records (broker wall-clock) to validated UTC contracts."""

import re
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any
from zoneinfo import ZoneInfo

from marketstream.contracts.mt5 import BarContract, TickContract, Timeframe
from marketstream.ingestion.mt5_client import RawBar, RawTick

_FRACTION_RE = re.compile(r"(\.\d{6})\d+")


def broker_zone(broker_timezone: str | ZoneInfo) -> ZoneInfo:
    if isinstance(broker_timezone, ZoneInfo):
        return broker_timezone
    return ZoneInfo(broker_timezone)


def decimal_from(value: Decimal | int | float | str) -> Decimal:
    """Convert an MT5 numeric field to Decimal without float artifacts."""
    if isinstance(value, Decimal):
        return value
    return Decimal(str(value))


def broker_wall_ms_to_utc_ms(wall_ms: int, broker_timezone: str | ZoneInfo) -> int:
    """Convert broker wall-clock epoch milliseconds to UTC epoch milliseconds.

    MT5 encodes broker-local wall time as epoch milliseconds, so the value is
    first read as a naive wall-clock datetime and then re-tagged with the
    broker timezone before converting to UTC.
    """
    zone = broker_zone(broker_timezone)
    wall_dt = datetime.fromtimestamp(wall_ms / 1000, tz=UTC).replace(tzinfo=zone)
    return int(round(wall_dt.astimezone(UTC).timestamp() * 1000))


def broker_time_to_utc_ms(value: Any, broker_timezone: str | ZoneInfo) -> int:
    """Convert an MT5 bar time (datetime/int/float/str) to UTC epoch ms.

    Naive datetimes and numeric epoch values are interpreted as broker
    wall-clock time; timezone-aware datetimes are converted as-is.
    """
    zone = broker_zone(broker_timezone)
    if isinstance(value, datetime):
        aware = value if value.tzinfo is not None else value.replace(tzinfo=zone)
        return int(round(aware.astimezone(UTC).timestamp() * 1000))
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        wall_ms = int(value) if abs(value) >= 1_000_000_000_000 else int(value * 1000)
        return broker_wall_ms_to_utc_ms(wall_ms, zone)
    text = str(value).strip()
    normalized = _FRACTION_RE.sub(r"\1", text.replace("Z", "+00:00"))
    return broker_time_to_utc_ms(datetime.fromisoformat(normalized), zone)


def map_tick(
    raw: RawTick,
    *,
    symbol: str,
    broker: str = "mt5",
    broker_timezone: str | ZoneInfo = "UTC",
    received_at_utc: datetime | None = None,
) -> TickContract:
    """Convert a raw MT5 tick to a validated :class:`TickContract` in UTC."""
    return TickContract(
        broker=broker,
        symbol=symbol,
        time_msc=broker_wall_ms_to_utc_ms(raw.time_msc, broker_timezone),
        bid=decimal_from(raw.bid),
        ask=decimal_from(raw.ask),
        last=decimal_from(raw.last),
        volume=decimal_from(raw.volume),
        flags=int(raw.flags),
        received_at_utc=received_at_utc or datetime.now(UTC),
    )


def _bar_close_time_ms(open_time_utc_ms: int, timeframe: Timeframe) -> int:
    if timeframe.seconds is not None:
        return open_time_utc_ms + timeframe.seconds * 1000 - 1
    open_dt = datetime.fromtimestamp(open_time_utc_ms / 1000, tz=UTC)
    if open_dt.month == 12:
        next_month = open_dt.replace(year=open_dt.year + 1, month=1, day=1)
    else:
        next_month = open_dt.replace(month=open_dt.month + 1, day=1)
    return int(next_month.timestamp() * 1000) - 1


def map_bar(
    raw: RawBar,
    *,
    symbol: str,
    timeframe: Timeframe,
    broker: str = "mt5",
    broker_timezone: str | ZoneInfo = "UTC",
    received_at_utc: datetime | None = None,
    is_closed: bool = True,
) -> BarContract:
    """Convert a raw MT5 bar to a validated :class:`BarContract` in UTC."""
    open_time_ms = broker_time_to_utc_ms(raw.time, broker_timezone)
    return BarContract(
        broker=broker,
        symbol=symbol,
        timeframe=timeframe,
        open_time_ms=open_time_ms,
        close_time_ms=_bar_close_time_ms(open_time_ms, timeframe),
        open_price=decimal_from(raw.open),
        high_price=decimal_from(raw.high),
        low_price=decimal_from(raw.low),
        close_price=decimal_from(raw.close),
        tick_volume=int(raw.tick_volume),
        real_volume=decimal_from(raw.real_volume),
        spread=int(raw.spread),
        is_closed=is_closed,
        received_at_utc=received_at_utc or datetime.now(UTC),
    )
