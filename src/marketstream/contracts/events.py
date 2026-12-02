"""Pydantic v2 data contracts and quality validators for Binance Spot market data."""

from datetime import datetime, timezone
from decimal import Decimal
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, field_validator

MIN_BTC_PRICE = Decimal("1000")
MAX_BTC_PRICE = Decimal("1000000")
MAX_CLOCK_DRIFT_MS = 5000


def _validate_btc_price(value: Decimal) -> Decimal:
    if not (MIN_BTC_PRICE < value < MAX_BTC_PRICE):
        raise ValueError(f"price {value} outside valid range ({MIN_BTC_PRICE}, {MAX_BTC_PRICE})")
    return value


def validate_event_timestamp(event_time_ms: int, ingest_time_ms: int | None = None) -> None:
    """Ensure event timestamp is not more than 5 seconds ahead of ingest time."""
    now_ms = ingest_time_ms or int(datetime.now(timezone.utc).timestamp() * 1000)
    if event_time_ms > now_ms + MAX_CLOCK_DRIFT_MS:
        raise ValueError(
            f"event_time {event_time_ms} exceeds ingest_time {now_ms} + {MAX_CLOCK_DRIFT_MS}ms"
        )


class BinanceTradeContract(BaseModel):
    """Pydantic v2 contract for Binance Spot trade events."""

    model_config = ConfigDict(populate_by_name=True, extra="ignore")

    event_type: str = Field(alias="e", pattern=r"^trade$")
    event_time: int = Field(alias="E", gt=0)
    symbol: str = Field(alias="s", pattern=r"^BTCUSDT$")
    trade_id: int = Field(alias="t", gt=0)
    price: Decimal = Field(alias="p", gt=Decimal("0"))
    quantity: Decimal = Field(alias="q", gt=Decimal("0"))
    trade_time: int = Field(alias="T", gt=0)
    is_buyer_maker: bool = Field(alias="m")

    @field_validator("price")
    @classmethod
    def check_price_range(cls, v: Decimal) -> Decimal:
        return _validate_btc_price(v)


class BinanceKlineInner(BaseModel):
    """Inner kline payload (`k`) inside a Binance kline event."""

    model_config = ConfigDict(populate_by_name=True, extra="ignore")

    open_time_ms: int = Field(alias="t", gt=0)
    close_time_ms: int = Field(alias="T", gt=0)
    symbol: str = Field(alias="s", pattern=r"^BTCUSDT$")
    interval: str = Field(alias="i", pattern=r"^(1m|5m|1h)$")
    open_price: Decimal = Field(alias="o", gt=Decimal("0"))
    close_price: Decimal = Field(alias="c", gt=Decimal("0"))
    high_price: Decimal = Field(alias="h", gt=Decimal("0"))
    low_price: Decimal = Field(alias="l", gt=Decimal("0"))
    base_volume: Decimal = Field(alias="v", ge=Decimal("0"))
    quote_volume: Decimal = Field(alias="q", ge=Decimal("0"))
    trade_count: int = Field(alias="n", ge=0)
    is_closed: bool = Field(alias="x")

    @field_validator("open_price", "close_price", "high_price", "low_price")
    @classmethod
    def check_ohlc_range(cls, v: Decimal) -> Decimal:
        return _validate_btc_price(v)


class BinanceKlineContract(BaseModel):
    """Pydantic v2 contract for Binance Spot kline events."""

    model_config = ConfigDict(populate_by_name=True, extra="ignore")

    event_type: str = Field(alias="e", pattern=r"^kline$")
    event_time: int = Field(alias="E", gt=0)
    symbol: str = Field(alias="s", pattern=r"^BTCUSDT$")
    kline: BinanceKlineInner = Field(alias="k")


class BinanceDepthDiffContract(BaseModel):
    """Pydantic v2 contract for Binance Spot depth diff events (`depth@100ms`)."""

    model_config = ConfigDict(populate_by_name=True, extra="ignore")

    event_type: str = Field(alias="e", pattern=r"^depthUpdate$")
    event_time: int = Field(alias="E", gt=0)
    symbol: str = Field(alias="s", pattern=r"^BTCUSDT$")
    first_update_id: int = Field(alias="U", gt=0)
    final_update_id: int = Field(alias="u", gt=0)
    bids: list[tuple[Decimal, Decimal]] = Field(alias="b", default_factory=list)
    asks: list[tuple[Decimal, Decimal]] = Field(alias="a", default_factory=list)

    @field_validator("bids", "asks")
    @classmethod
    def check_levels(cls, levels: list[tuple[Decimal, Decimal]]) -> list[tuple[Decimal, Decimal]]:
        for price, qty in levels:
            _validate_btc_price(price)
            if qty < Decimal("0"):
                raise ValueError(f"depth quantity must be >= 0, got {qty}")
        return levels


class DepthSnapshotContract(BaseModel):
    """Pydantic v2 contract for Binance REST depth snapshot."""

    model_config = ConfigDict(populate_by_name=True, extra="ignore")

    last_update_id: int = Field(alias="lastUpdateId", gt=0)
    bids: list[tuple[Decimal, Decimal]] = Field(default_factory=list)
    asks: list[tuple[Decimal, Decimal]] = Field(default_factory=list)


MarketContract = BinanceTradeContract | BinanceKlineContract | BinanceDepthDiffContract


def validate_market_event(
    payload: dict[str, Any],
    ingest_time_ms: int | None = None,
) -> MarketContract:
    """Validate raw Binance payload against the matching Pydantic v2 contract."""
    event_type = payload.get("e")
    if event_type == "trade":
        model: MarketContract = BinanceTradeContract.model_validate(payload)
    elif event_type == "kline":
        model = BinanceKlineContract.model_validate(payload)
    elif event_type == "depthUpdate":
        model = BinanceDepthDiffContract.model_validate(payload)
    else:
        raise ValueError(f"Unsupported event_type: {event_type!r}")

    validate_event_timestamp(model.event_time, ingest_time_ms=ingest_time_ms)
    return model
