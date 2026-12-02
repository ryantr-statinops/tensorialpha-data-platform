"""Unit tests for stream normalization, deduplication, and routing."""

from datetime import timezone
from decimal import Decimal

from prometheus_client import CollectorRegistry

from marketstream.contracts.events import BinanceTradeContract
from marketstream.observability.metrics import MarketStreamMetrics
from marketstream.processing.normalizer import (
    EventDeduplicator,
    NormalizedTrade,
    StreamRouter,
    normalize_trade,
)
from marketstream.processing.orderbook import OrderBookL2Engine


def test_normalize_trade_calculates_decimal_quote_quantity_and_utc() -> None:
    contract = BinanceTradeContract.model_validate(
        {
            "e": "trade",
            "E": 1700000000100,
            "s": "BTCUSDT",
            "t": 42,
            "p": "95000.50",
            "q": "0.25",
            "T": 1700000000000,
            "m": False,
        }
    )
    norm = normalize_trade(contract)
    assert norm.quote_quantity == Decimal("23750.1250")
    assert norm.trade_time_utc.tzinfo == timezone.utc


def test_deduplicator_and_router_drop_duplicate_trades() -> None:
    registry = CollectorRegistry()
    metrics = MarketStreamMetrics(registry=registry)
    router = StreamRouter(
        l2_engine=OrderBookL2Engine(),
        deduplicator=EventDeduplicator(max_size=10),
        metrics=metrics,
    )
    trade = BinanceTradeContract.model_validate(
        {
            "e": "trade",
            "E": 1700000000100,
            "s": "BTCUSDT",
            "t": 999,
            "p": "95000.00",
            "q": "0.10",
            "T": 1700000000000,
            "m": True,
        }
    )

    first = router.route(trade)
    second = router.route(trade)

    assert isinstance(first, NormalizedTrade)
    assert second is None
    assert (
        registry.get_sample_value(
            "event_processing_latency_ms_count",
            {"service": "processor", "symbol": "BTCUSDT"},
        )
        == 2.0
    )
