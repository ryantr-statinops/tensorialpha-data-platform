"""Pydantic response schemas for the MT5 BFF REST API."""

from datetime import datetime
from decimal import Decimal

from pydantic import BaseModel, ConfigDict, Field

from marketstream.contracts.mt5 import Timeframe


class SymbolSummary(BaseModel):
    """Configured MT5 instrument with its canonical chart timeframes."""

    symbol: str
    broker: str
    timeframes: list[Timeframe]


class SymbolsResponse(BaseModel):
    symbols: list[SymbolSummary]


class Mt5TickOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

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


class Mt5BarOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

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
    spread: Decimal
    is_closed: bool
    ingested_at_utc: datetime


class BarsResponse(BaseModel):
    broker: str
    symbol: str
    timeframe: Timeframe
    bars: list[Mt5BarOut]


class LatestTickResponse(BaseModel):
    broker: str
    symbol: str
    tick: Mt5TickOut


class StatusResponse(BaseModel):
    status: str = Field(description="'ok' when database connectivity is healthy")
    service: str
    broker: str
    symbols: list[str]
    timeframes: list[Timeframe]
    database: str
    server_time_utc: datetime
