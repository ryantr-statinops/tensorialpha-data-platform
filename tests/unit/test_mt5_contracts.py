"""Unit tests for MT5 market-data contracts."""

from datetime import UTC, datetime
from decimal import Decimal

import pytest
from pydantic import ValidationError

from marketstream.contracts.mt5 import SymbolSpec, TickContract


def _valid_spec_kwargs() -> dict:
    return {
        "broker": "DemoBroker",
        "symbol": "xauusd",
        "digits": 2,
        "point": Decimal("0.01"),
        "tick_size": Decimal("0.01"),
        "tick_value": Decimal("1"),
        "contract_size": Decimal("100"),
        "volume_min": Decimal("0.01"),
        "volume_max": Decimal("50"),
        "volume_step": Decimal("0.01"),
        "currency_profit": "usd",
        "currency_margin": "usd",
    }


@pytest.mark.unit
def test_symbol_spec_normalizes_symbol_broker_and_currencies() -> None:
    spec = SymbolSpec(**_valid_spec_kwargs())

    assert spec.symbol == "XAUUSD"
    assert spec.broker == "demobroker"
    assert spec.currency_profit == "USD"
    assert spec.currency_margin == "USD"
    assert spec.description == ""


@pytest.mark.unit
def test_symbol_spec_rejects_invalid_symbol_and_non_positive_values() -> None:
    with pytest.raises(ValidationError):
        SymbolSpec(**{**_valid_spec_kwargs(), "symbol": "XAU USD"})
    with pytest.raises(ValidationError):
        SymbolSpec(**{**_valid_spec_kwargs(), "point": Decimal("0")})
    with pytest.raises(ValidationError):
        SymbolSpec(**{**_valid_spec_kwargs(), "tick_size": Decimal("-0.01")})
    with pytest.raises(ValidationError):
        SymbolSpec(**{**_valid_spec_kwargs(), "contract_size": Decimal("0")})


@pytest.mark.unit
def test_symbol_spec_rejects_inconsistent_volume_bounds() -> None:
    with pytest.raises(ValidationError):
        SymbolSpec(**{**_valid_spec_kwargs(), "volume_max": Decimal("0.001")})
    with pytest.raises(ValidationError):
        SymbolSpec(**{**_valid_spec_kwargs(), "volume_step": Decimal("100")})


@pytest.mark.unit
def test_symbol_spec_defaults_tick_value_to_zero() -> None:
    kwargs = _valid_spec_kwargs()
    del kwargs["tick_value"]

    spec = SymbolSpec(**kwargs)

    assert spec.tick_value == Decimal("0")


def _valid_tick_kwargs() -> dict:
    return {
        "broker": "DemoBroker",
        "symbol": "xauusd",
        "time_msc": 1_700_000_100_123,
        "bid": Decimal("2650.10"),
        "ask": Decimal("2650.35"),
        "last": Decimal("2650.20"),
        "volume": Decimal("3"),
        "flags": 6,
        "received_at_utc": datetime(2026, 12, 20, 1, 0, 0, tzinfo=UTC),
    }


@pytest.mark.unit
def test_tick_contract_normalizes_symbol_and_computes_spread() -> None:
    tick = TickContract(**_valid_tick_kwargs())

    assert tick.symbol == "XAUUSD"
    assert tick.broker == "demobroker"
    assert tick.spread == Decimal("0.25")
    assert tick.event_time_utc == datetime.fromtimestamp(1_700_000_100_123 / 1000, tz=UTC)


@pytest.mark.unit
def test_tick_contract_rejects_crossed_market_and_negative_values() -> None:
    with pytest.raises(ValidationError):
        TickContract(**{**_valid_tick_kwargs(), "ask": Decimal("2650.00")})
    with pytest.raises(ValidationError):
        TickContract(**{**_valid_tick_kwargs(), "bid": Decimal("-1")})
    with pytest.raises(ValidationError):
        TickContract(**{**_valid_tick_kwargs(), "flags": -1})


@pytest.mark.unit
def test_tick_contract_requires_timezone_aware_received_at() -> None:
    with pytest.raises(ValidationError):
        TickContract(**{**_valid_tick_kwargs(), "received_at_utc": datetime(2026, 12, 20, 1, 0)})


@pytest.mark.unit
def test_tick_contract_defaults_last_volume_and_flags() -> None:
    kwargs = _valid_tick_kwargs()
    del kwargs["last"]
    del kwargs["volume"]
    del kwargs["flags"]

    tick = TickContract(**kwargs)

    assert tick.last == Decimal("0")
    assert tick.volume == Decimal("0")
    assert tick.flags == 0
