"""Unit tests for MT5 BFF API schemas, endpoints, and history queries."""

import json
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

from fastapi.testclient import TestClient

from marketstream.config import Settings
from marketstream.contracts.mt5 import BarContract, TickContract, Timeframe
from marketstream.distribution.main import create_app
from marketstream.distribution.schemas import (
    Mt5BarOut,
    Mt5TickOut,
    SymbolsResponse,
    SymbolSummary,
)
from marketstream.processing.mt5_normalizer import normalize_mt5_bar, normalize_mt5_tick


def _contract_tick() -> TickContract:
    return TickContract(
        broker="mt5",
        symbol="XAUUSD",
        time_msc=1_700_000_000_000,
        bid=Decimal("2000.10"),
        ask=Decimal("2000.30"),
        last=Decimal("2000.20"),
        volume=Decimal("1.5"),
        flags=6,
        received_at_utc=datetime(2026, 12, 24, 10, 0, tzinfo=UTC),
    )


def _contract_bar() -> BarContract:
    return BarContract(
        broker="mt5",
        symbol="XAUUSD",
        timeframe=Timeframe.M5,
        open_time_ms=1_700_000_000_000,
        close_time_ms=1_700_000_300_000,
        open_price=Decimal("2000.00"),
        high_price=Decimal("2001.00"),
        low_price=Decimal("1999.50"),
        close_price=Decimal("2000.50"),
        tick_volume=120,
        real_volume=Decimal("4.0"),
        spread=20,
        is_closed=True,
        received_at_utc=datetime(2026, 12, 24, 10, 0, tzinfo=UTC),
    )


def test_mt5_tick_schema_validates_normalized_tick_and_serializes_decimal_as_string() -> None:
    normalized = normalize_mt5_tick(
        _contract_tick(), ingested_at_utc=datetime(2026, 12, 24, 10, 0, 1, tzinfo=UTC)
    )
    out = Mt5TickOut.model_validate(normalized)
    payload = json.loads(out.model_dump_json())

    assert payload["symbol"] == "XAUUSD"
    assert payload["bid"] == "2000.10"
    assert payload["ask"] == "2000.30"
    assert payload["spread"] == "0.20"
    assert payload["mid"] == "2000.20"


def test_mt5_bar_schema_validates_normalized_bar() -> None:
    normalized = normalize_mt5_bar(
        _contract_bar(), ingested_at_utc=datetime(2026, 12, 24, 10, 0, 5, tzinfo=UTC)
    )
    out = Mt5BarOut.model_validate(normalized)

    assert out.timeframe is Timeframe.M5
    assert out.open_price == Decimal("2000.00")
    assert out.high_price == Decimal("2001.00")
    assert out.is_closed is True


def test_symbol_summary_schema_lists_timeframes() -> None:
    response = SymbolsResponse(
        symbols=[
            SymbolSummary(
                symbol="XAUUSD",
                broker="mt5",
                timeframes=[Timeframe.M1, Timeframe.M5, Timeframe.H1],
            )
        ]
    )
    dumped = response.model_dump(mode="json")
    assert dumped["symbols"][0]["timeframes"] == ["M1", "M5", "H1"]


def test_symbols_endpoint_returns_configured_mt5_symbols(tmp_path: Path) -> None:
    settings = Settings(
        mt5={
            "broker": "demobroker",
            "symbols": ["XAUUSD", "EURUSD"],
            "timeframes": ["M5", "H1"],
        }
    )
    client = TestClient(create_app(bronze_dir=tmp_path, settings=settings))

    resp = client.get("/api/v1/symbols")

    assert resp.status_code == 200
    assert resp.json() == {
        "symbols": [
            {
                "symbol": "XAUUSD",
                "broker": "demobroker",
                "timeframes": ["M5", "H1"],
            },
            {
                "symbol": "EURUSD",
                "broker": "demobroker",
                "timeframes": ["M5", "H1"],
            },
        ]
    }
