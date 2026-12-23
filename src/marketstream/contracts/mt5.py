"""Pydantic v2 data contracts for MetaTrader 5 market data."""

import re
from datetime import UTC, datetime
from decimal import Decimal

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

_SYMBOL_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9.\-#_]*$")


def _normalize_symbol(value: str) -> str:
    if not _SYMBOL_PATTERN.match(value):
        raise ValueError(f"symbol {value!r} contains invalid characters")
    return value.strip().upper()


class SymbolSpec(BaseModel):
    """Broker contract specification for an MT5 instrument.

    Values mirror the fields exposed by MT5 ``symbol_info`` that downstream
    processing and storage need: tick geometry, contract size, volume
    constraints, and settlement currencies.
    """

    model_config = ConfigDict(extra="forbid", populate_by_name=True)

    broker: str = Field(default="mt5", min_length=1)
    symbol: str
    description: str = ""
    digits: int = Field(ge=0, le=10)
    point: Decimal = Field(gt=Decimal("0"))
    tick_size: Decimal = Field(gt=Decimal("0"))
    tick_value: Decimal = Field(default=Decimal("0"), ge=Decimal("0"))
    contract_size: Decimal = Field(gt=Decimal("0"))
    volume_min: Decimal = Field(gt=Decimal("0"))
    volume_max: Decimal = Field(gt=Decimal("0"))
    volume_step: Decimal = Field(gt=Decimal("0"))
    currency_profit: str = Field(default="", max_length=8)
    currency_margin: str = Field(default="", max_length=8)

    @field_validator("broker", mode="before")
    @classmethod
    def _strip_broker(cls, value: object) -> object:
        if isinstance(value, str):
            return value.strip().lower()
        return value

    @field_validator("symbol", mode="before")
    @classmethod
    def _normalize_symbol_field(cls, value: object) -> object:
        if isinstance(value, str):
            return _normalize_symbol(value.strip())
        return value

    @field_validator("currency_profit", "currency_margin", mode="before")
    @classmethod
    def _normalize_currency(cls, value: object) -> object:
        if isinstance(value, str):
            return value.strip().upper()
        return value

    @model_validator(mode="after")
    def _check_volume_bounds(self) -> "SymbolSpec":
        if self.volume_max < self.volume_min:
            raise ValueError("volume_max must be >= volume_min")
        if self.volume_step > self.volume_max:
            raise ValueError("volume_step must be <= volume_max")
        return self


def _require_utc(value: datetime) -> datetime:
    if value.tzinfo is None:
        raise ValueError("datetime must be timezone-aware (UTC)")
    return value.astimezone(UTC)


class TickContract(BaseModel):
    """Pydantic v2 contract for an MT5 tick (bid/ask quote)."""

    model_config = ConfigDict(extra="forbid", populate_by_name=True)

    broker: str = Field(default="mt5", min_length=1)
    symbol: str
    time_msc: int = Field(gt=0)
    bid: Decimal = Field(ge=Decimal("0"))
    ask: Decimal = Field(ge=Decimal("0"))
    last: Decimal = Field(default=Decimal("0"), ge=Decimal("0"))
    volume: Decimal = Field(default=Decimal("0"), ge=Decimal("0"))
    flags: int = Field(default=0, ge=0)
    received_at_utc: datetime

    @field_validator("broker", mode="before")
    @classmethod
    def _strip_tick_broker(cls, value: object) -> object:
        if isinstance(value, str):
            return value.strip().lower()
        return value

    @field_validator("symbol", mode="before")
    @classmethod
    def _normalize_tick_symbol(cls, value: object) -> object:
        if isinstance(value, str):
            return _normalize_symbol(value.strip())
        return value

    @field_validator("received_at_utc", mode="after")
    @classmethod
    def _require_received_at_utc(cls, value: datetime) -> datetime:
        return _require_utc(value)

    @model_validator(mode="after")
    def _check_spread(self) -> "TickContract":
        if self.ask < self.bid:
            raise ValueError("ask must be >= bid")
        return self

    @property
    def event_time_utc(self) -> datetime:
        """Tick event time in UTC derived from ``time_msc``."""
        return datetime.fromtimestamp(self.time_msc / 1000, tz=UTC)

    @property
    def spread(self) -> Decimal:
        return self.ask - self.bid
