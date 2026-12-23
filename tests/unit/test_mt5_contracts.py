"""Unit tests for MT5 SymbolSpec contract."""

from decimal import Decimal

import pytest
from pydantic import ValidationError

from marketstream.contracts.mt5 import SymbolSpec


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
