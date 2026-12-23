"""Unit tests for MT5 market-data contracts."""

from datetime import UTC, datetime
from decimal import Decimal

import pytest
from pydantic import ValidationError

from marketstream.contracts.mt5 import (
    BarContract,
    SymbolSpec,
    TickContract,
    Timeframe,
    mt5_stream_type_for_contract,
    parse_mt5_bar,
    parse_mt5_tick,
    validate_mt5_event,
)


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


def _valid_bar_kwargs() -> dict:
    open_ms = 1_700_000_040_000
    return {
        "broker": "DemoBroker",
        "symbol": "eurusd",
        "timeframe": "m15",
        "open_time_ms": open_ms,
        "close_time_ms": open_ms + 900_000 - 1,
        "open_price": Decimal("1.0850"),
        "high_price": Decimal("1.0870"),
        "low_price": Decimal("1.0840"),
        "close_price": Decimal("1.0860"),
        "tick_volume": 120,
        "real_volume": Decimal("450"),
        "spread": 15,
        "is_closed": True,
        "received_at_utc": datetime(2026, 12, 20, 1, 15, tzinfo=UTC),
    }


@pytest.mark.unit
def test_bar_contract_normalizes_symbol_and_timeframe() -> None:
    bar = BarContract(**_valid_bar_kwargs())

    assert bar.symbol == "EURUSD"
    assert bar.timeframe is Timeframe.M15
    assert bar.open_time_utc == datetime.fromtimestamp(1_700_000_040_000 / 1000, tz=UTC)
    assert bar.price_range == Decimal("0.0030")
    assert bar.timeframe.seconds == 900


@pytest.mark.unit
def test_bar_contract_rejects_invalid_ohlc_relationships() -> None:
    with pytest.raises(ValidationError):
        BarContract(**{**_valid_bar_kwargs(), "high_price": Decimal("1.0845")})
    with pytest.raises(ValidationError):
        BarContract(**{**_valid_bar_kwargs(), "low_price": Decimal("1.0855")})
    with pytest.raises(ValidationError):
        BarContract(
            **{
                **_valid_bar_kwargs(),
                "high_price": Decimal("1.0800"),
                "low_price": Decimal("1.0900"),
            }
        )


@pytest.mark.unit
def test_bar_contract_rejects_bad_times_volumes_and_timeframe() -> None:
    with pytest.raises(ValidationError):
        BarContract(**{**_valid_bar_kwargs(), "close_time_ms": 1_700_000_040_000})
    with pytest.raises(ValidationError):
        BarContract(**{**_valid_bar_kwargs(), "tick_volume": -1})
    with pytest.raises(ValidationError):
        BarContract(**{**_valid_bar_kwargs(), "timeframe": "X1"})


@pytest.mark.unit
def test_timeframe_seconds_for_month_is_none() -> None:
    assert Timeframe.MN1.seconds is None
    assert Timeframe.D1.seconds == 86400


@pytest.mark.unit
def test_dispatcher_routes_tick_and_bar_envelopes() -> None:
    tick = validate_mt5_event(
        {"stream_type": "tick", "symbol": "XAUUSD", "payload": _valid_tick_kwargs()}
    )
    bar = validate_mt5_event({"stream_type": "bars", "payload": _valid_bar_kwargs()})

    assert isinstance(tick, TickContract)
    assert isinstance(bar, BarContract)
    assert mt5_stream_type_for_contract(tick) == "tick"
    assert mt5_stream_type_for_contract(bar) == "bar"


@pytest.mark.unit
def test_dispatcher_infers_stream_type_and_uses_envelope_symbol() -> None:
    tick_kwargs = _valid_tick_kwargs()
    del tick_kwargs["symbol"]
    tick = validate_mt5_event({"payload": tick_kwargs, "symbol": "xauusd"})
    bar = validate_mt5_event(_valid_bar_kwargs())

    assert isinstance(tick, TickContract)
    assert tick.symbol == "XAUUSD"
    assert isinstance(bar, BarContract)


@pytest.mark.unit
def test_dispatcher_rejects_unknown_stream_type_and_bad_payload() -> None:
    with pytest.raises(ValueError, match="Unknown MT5 stream_type"):
        validate_mt5_event({"stream_type": "depth", "payload": _valid_tick_kwargs()})
    with pytest.raises(ValueError, match="Cannot infer"):
        validate_mt5_event({"payload": {"symbol": "XAUUSD"}})
    with pytest.raises(ValueError, match="payload must be a mapping"):
        validate_mt5_event({"payload": "not-a-mapping"})


@pytest.mark.unit
def test_parse_helpers_validate_directly() -> None:
    assert isinstance(parse_mt5_tick(_valid_tick_kwargs()), TickContract)
    assert isinstance(parse_mt5_bar(_valid_bar_kwargs()), BarContract)
