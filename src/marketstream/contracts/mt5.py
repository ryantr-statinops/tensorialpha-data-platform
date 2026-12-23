"""Pydantic v2 data contracts for MetaTrader 5 market data."""

import re
from collections.abc import Mapping
from datetime import UTC, datetime
from decimal import Decimal
from enum import StrEnum
from typing import Any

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


class Timeframe(StrEnum):
    """Canonical MT5 chart timeframes."""

    M1 = "M1"
    M2 = "M2"
    M3 = "M3"
    M4 = "M4"
    M5 = "M5"
    M6 = "M6"
    M10 = "M10"
    M12 = "M12"
    M15 = "M15"
    M20 = "M20"
    M30 = "M30"
    H1 = "H1"
    H2 = "H2"
    H3 = "H3"
    H4 = "H4"
    H6 = "H6"
    H8 = "H8"
    H12 = "H12"
    D1 = "D1"
    W1 = "W1"
    MN1 = "MN1"

    @property
    def seconds(self) -> int | None:
        """Fixed bar duration in seconds, or ``None`` for month bars."""
        return _TIMEFRAME_SECONDS.get(self)


_TIMEFRAME_SECONDS: dict[Timeframe, int] = {
    Timeframe.M1: 60,
    Timeframe.M2: 120,
    Timeframe.M3: 180,
    Timeframe.M4: 240,
    Timeframe.M5: 300,
    Timeframe.M6: 360,
    Timeframe.M10: 600,
    Timeframe.M12: 720,
    Timeframe.M15: 900,
    Timeframe.M20: 1200,
    Timeframe.M30: 1800,
    Timeframe.H1: 3600,
    Timeframe.H2: 7200,
    Timeframe.H3: 10800,
    Timeframe.H4: 14400,
    Timeframe.H6: 21600,
    Timeframe.H8: 28800,
    Timeframe.H12: 43200,
    Timeframe.D1: 86400,
    Timeframe.W1: 604800,
}


class BarContract(BaseModel):
    """Pydantic v2 contract for an MT5 OHLC bar."""

    model_config = ConfigDict(extra="forbid", populate_by_name=True)

    broker: str = Field(default="mt5", min_length=1)
    symbol: str
    timeframe: Timeframe
    open_time_ms: int = Field(gt=0)
    close_time_ms: int = Field(gt=0)
    open_price: Decimal = Field(gt=Decimal("0"))
    high_price: Decimal = Field(gt=Decimal("0"))
    low_price: Decimal = Field(gt=Decimal("0"))
    close_price: Decimal = Field(gt=Decimal("0"))
    tick_volume: int = Field(ge=0)
    real_volume: Decimal = Field(default=Decimal("0"), ge=Decimal("0"))
    spread: int = Field(default=0, ge=0)
    is_closed: bool = True
    received_at_utc: datetime

    @field_validator("broker", mode="before")
    @classmethod
    def _strip_bar_broker(cls, value: object) -> object:
        if isinstance(value, str):
            return value.strip().lower()
        return value

    @field_validator("symbol", mode="before")
    @classmethod
    def _normalize_bar_symbol(cls, value: object) -> object:
        if isinstance(value, str):
            return _normalize_symbol(value.strip())
        return value

    @field_validator("timeframe", mode="before")
    @classmethod
    def _normalize_timeframe(cls, value: object) -> object:
        if isinstance(value, str):
            return value.strip().upper()
        return value

    @field_validator("received_at_utc", mode="after")
    @classmethod
    def _require_bar_received_at_utc(cls, value: datetime) -> datetime:
        return _require_utc(value)

    @model_validator(mode="after")
    def _check_ohlc(self) -> "BarContract":
        if self.close_time_ms <= self.open_time_ms:
            raise ValueError("close_time_ms must be > open_time_ms")
        if self.high_price < max(self.open_price, self.close_price):
            raise ValueError("high_price must be >= max(open_price, close_price)")
        if self.low_price > min(self.open_price, self.close_price):
            raise ValueError("low_price must be <= min(open_price, close_price)")
        if self.high_price < self.low_price:
            raise ValueError("high_price must be >= low_price")
        return self

    @property
    def open_time_utc(self) -> datetime:
        return datetime.fromtimestamp(self.open_time_ms / 1000, tz=UTC)

    @property
    def close_time_utc(self) -> datetime:
        return datetime.fromtimestamp(self.close_time_ms / 1000, tz=UTC)

    @property
    def price_range(self) -> Decimal:
        return self.high_price - self.low_price


Mt5Contract = TickContract | BarContract

MT5_TICK_STREAM = "tick"
MT5_BAR_STREAM = "bar"

_TICK_STREAM_ALIASES = {"tick", "ticks", "quote", "quotes"}
_BAR_STREAM_ALIASES = {"bar", "bars", "candle", "candles", "ohlc"}


def mt5_stream_type_for_contract(contract: TickContract | BarContract) -> str:
    """Return the canonical MT5 stream type for a validated contract."""
    if isinstance(contract, BarContract):
        return MT5_BAR_STREAM
    return MT5_TICK_STREAM


def parse_mt5_tick(payload: Mapping[str, Any]) -> TickContract:
    """Validate a raw MT5 tick payload."""
    return TickContract.model_validate(payload)


def parse_mt5_bar(payload: Mapping[str, Any]) -> BarContract:
    """Validate a raw MT5 bar payload."""
    return BarContract.model_validate(payload)


def _declared_stream_type(envelope: Mapping[str, Any], payload: Mapping[str, Any]) -> str | None:
    for source in (envelope, payload):
        for key in ("stream_type", "type", "event_type"):
            value = source.get(key)
            if isinstance(value, str) and value.strip():
                return value.strip().lower()
    return None


def validate_mt5_event(envelope: Mapping[str, Any]) -> Mt5Contract:
    """Validate an MT5 envelope (or bare payload) into a tick or bar contract.

    The stream type is read from ``stream_type``/``type``/``event_type`` when
    present and otherwise inferred from payload fields (``bid``/``ask`` for
    ticks, ``timeframe``/``open_price`` for bars).
    """
    raw_payload = envelope.get("payload", envelope)
    if not isinstance(raw_payload, Mapping):
        raise ValueError("MT5 envelope payload must be a mapping")

    payload: dict[str, Any] = dict(raw_payload)
    for routing_key in ("stream_type", "type", "event_type"):
        payload.pop(routing_key, None)
    if "symbol" not in payload and isinstance(envelope.get("symbol"), str):
        payload["symbol"] = envelope["symbol"]

    declared = _declared_stream_type(envelope, payload)
    if declared in _TICK_STREAM_ALIASES:
        return parse_mt5_tick(payload)
    if declared in _BAR_STREAM_ALIASES:
        return parse_mt5_bar(payload)
    if declared is not None:
        raise ValueError(f"Unknown MT5 stream_type: {declared!r}")

    if {"timeframe", "open_price"} <= set(payload):
        return parse_mt5_bar(payload)
    if {"bid", "ask"} <= set(payload):
        return parse_mt5_tick(payload)
    raise ValueError("Cannot infer MT5 stream type from payload fields")
