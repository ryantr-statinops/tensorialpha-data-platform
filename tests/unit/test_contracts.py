"""Unit tests for Pydantic v2 data contracts and quality validators."""

from decimal import Decimal

import pytest
from pydantic import ValidationError

from marketstream.contracts.events import (
    BinanceDepthDiffContract,
    BinanceKlineContract,
    BinanceTradeContract,
    validate_market_event,
)


def test_trade_contract_preserves_decimal_precision() -> None:
    payload = {
        "e": "trade",
        "E": 1700000000100,
        "s": "BTCUSDT",
        "t": 987654321,
        "p": "95123.45000001",
        "q": "0.00125000",
        "T": 1700000000095,
        "m": True,
    }
    trade = validate_market_event(payload, ingest_time_ms=1700000000200)
    assert isinstance(trade, BinanceTradeContract)
    assert isinstance(trade.price, Decimal)
    assert isinstance(trade.quantity, Decimal)
    assert trade.price == Decimal("95123.45000001")
    assert trade.quantity == Decimal("0.00125000")


def test_trade_contract_rejects_negative_price_and_bad_symbol() -> None:
    bad_price = {
        "e": "trade",
        "E": 1700000000100,
        "s": "BTCUSDT",
        "t": 1,
        "p": "-100.0",
        "q": "0.1",
        "T": 1700000000095,
        "m": False,
    }
    with pytest.raises(ValidationError):
        BinanceTradeContract.model_validate(bad_price)

    bad_symbol = {**bad_price, "p": "95000.0", "s": "ETHUSDT"}
    with pytest.raises(ValidationError):
        BinanceTradeContract.model_validate(bad_symbol)


def test_timestamp_drift_check_rejects_far_future_event() -> None:
    payload = {
        "e": "trade",
        "E": 1700000010000,
        "s": "BTCUSDT",
        "t": 1,
        "p": "95000.0",
        "q": "0.1",
        "T": 1700000010000,
        "m": False,
    }
    with pytest.raises(ValueError, match="exceeds ingest_time"):
        validate_market_event(payload, ingest_time_ms=1700000000000)


def test_kline_and_depth_diff_contracts() -> None:
    kline_payload = {
        "e": "kline",
        "E": 1700000000500,
        "s": "BTCUSDT",
        "k": {
            "t": 1700000000000,
            "T": 1700000059999,
            "s": "BTCUSDT",
            "i": "1m",
            "o": "95000.00",
            "c": "95100.00",
            "h": "95200.00",
            "l": "94950.00",
            "v": "12.5",
            "q": "1188750.0",
            "n": 420,
            "x": True,
        },
    }
    kline = validate_market_event(kline_payload, ingest_time_ms=1700000000600)
    assert isinstance(kline, BinanceKlineContract)
    assert kline.kline.is_closed is True

    depth_payload = {
        "e": "depthUpdate",
        "E": 1700000000500,
        "s": "BTCUSDT",
        "U": 100,
        "u": 102,
        "b": [["95000.00", "1.5"]],
        "a": [["95001.00", "0.0"]],
    }
    diff = validate_market_event(depth_payload, ingest_time_ms=1700000000600)
    assert isinstance(diff, BinanceDepthDiffContract)
    assert diff.asks[0][1] == Decimal("0.0")
