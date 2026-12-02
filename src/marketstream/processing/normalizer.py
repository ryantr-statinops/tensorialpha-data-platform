"""Event normalization, business-key deduplication, and stream routing."""

from collections import OrderedDict
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any

from marketstream.contracts.events import (
    BinanceDepthDiffContract,
    BinanceKlineContract,
    BinanceTradeContract,
    MarketContract,
)
from marketstream.observability.metrics import MarketStreamMetrics
from marketstream.processing.orderbook import OrderBookL2Engine


@dataclass(frozen=True)
class NormalizedTrade:
    trade_id: int
    symbol: str
    price: Decimal
    quantity: Decimal
    quote_quantity: Decimal
    is_buyer_maker: bool
    trade_time_ms: int
    trade_time_utc: datetime
    ingested_at_utc: datetime


@dataclass(frozen=True)
class NormalizedCandle:
    symbol: str
    interval: str
    open_time_ms: int
    open_time_utc: datetime
    close_time_ms: int
    open_price: Decimal
    high_price: Decimal
    low_price: Decimal
    close_price: Decimal
    base_volume: Decimal
    quote_volume: Decimal
    trade_count: int
    is_closed: bool


def ms_to_utc(epoch_ms: int) -> datetime:
    """Convert epoch milliseconds to a timezone-aware UTC datetime."""
    return datetime.fromtimestamp(epoch_ms / 1000.0, tz=timezone.utc)


def normalize_trade(
    contract: BinanceTradeContract,
    ingested_at_utc: datetime | None = None,
) -> NormalizedTrade:
    """Normalize a validated trade contract into Silver representation."""
    return NormalizedTrade(
        trade_id=contract.trade_id,
        symbol=contract.symbol,
        price=contract.price,
        quantity=contract.quantity,
        quote_quantity=contract.price * contract.quantity,
        is_buyer_maker=contract.is_buyer_maker,
        trade_time_ms=contract.trade_time,
        trade_time_utc=ms_to_utc(contract.trade_time),
        ingested_at_utc=ingested_at_utc or datetime.now(timezone.utc),
    )


def normalize_kline(contract: BinanceKlineContract) -> NormalizedCandle:
    """Normalize a validated kline contract into Gold representation."""
    k = contract.kline
    return NormalizedCandle(
        symbol=k.symbol,
        interval=k.interval,
        open_time_ms=k.open_time_ms,
        open_time_utc=ms_to_utc(k.open_time_ms),
        close_time_ms=k.close_time_ms,
        open_price=k.open_price,
        high_price=k.high_price,
        low_price=k.low_price,
        close_price=k.close_price,
        base_volume=k.base_volume,
        quote_volume=k.quote_volume,
        trade_count=k.trade_count,
        is_closed=k.is_closed,
    )


class EventDeduplicator:
    """Bounded LRU business-key deduplicator for streaming events."""

    def __init__(self, max_size: int = 100_000) -> None:
        self.max_size = max_size
        self._seen: OrderedDict[tuple[Any, ...], None] = OrderedDict()

    def is_duplicate(self, key: tuple[Any, ...]) -> bool:
        if key in self._seen:
            self._seen.move_to_end(key)
            return True
        self._seen[key] = None
        if len(self._seen) > self.max_size:
            self._seen.popitem(last=False)
        return False


class StreamRouter:
    """Routes validated contracts to normalizers, L2 engine, and lag metrics."""

    def __init__(
        self,
        l2_engine: OrderBookL2Engine,
        deduplicator: EventDeduplicator | None = None,
        metrics: MarketStreamMetrics | None = None,
    ) -> None:
        self.l2_engine = l2_engine
        self.deduplicator = deduplicator or EventDeduplicator()
        self.metrics = metrics

    def route(
        self,
        contract: MarketContract,
        ingested_at_utc: datetime | None = None,
    ) -> NormalizedTrade | NormalizedCandle | bool | None:
        """Process a validated contract. Returns None if duplicate trade."""
        now_utc = ingested_at_utc or datetime.now(timezone.utc)
        if self.metrics is not None:
            latency_ms = max(0.0, (now_utc.timestamp() * 1000.0) - contract.event_time)
            self.metrics.event_processing_latency_ms.labels("processor", contract.symbol).observe(
                latency_ms
            )
            self.metrics.data_freshness_seconds.labels(
                "processor", contract.symbol, contract.event_type
            ).set(latency_ms / 1000.0)

        if isinstance(contract, BinanceTradeContract):
            if self.deduplicator.is_duplicate(("trade", contract.symbol, contract.trade_id)):
                return None
            return normalize_trade(contract, ingested_at_utc=now_utc)

        if isinstance(contract, BinanceKlineContract):
            return normalize_kline(contract)

        if isinstance(contract, BinanceDepthDiffContract):
            return self.l2_engine.process_diff(contract)

        return None
