"""Unit tests for configuration loading."""

from pathlib import Path

import pytest
from pydantic import ValidationError

from tensorialpha.config import Mt5Config, Settings, load_settings
from tensorialpha.contracts.mt5 import Timeframe


def test_load_settings_defaults() -> None:
    settings = load_settings(None)
    assert isinstance(settings, Settings)
    assert settings.app.name == "tensorialpha-platform"
    assert settings.redpanda.bootstrap_servers == "localhost:19092"


def test_load_settings_from_example_yaml(example_config_path: Path) -> None:
    settings = load_settings(example_config_path)
    assert settings.app.name == "tensorialpha-platform"
    assert settings.mt5.enabled is True
    assert settings.storage.bronze_dir == Path("data/bronze")
    assert settings.observability.metrics_port == 8000


@pytest.mark.unit
def test_mt5_defaults_are_local_and_enabled() -> None:
    settings = load_settings(None)

    assert settings.mt5.enabled is True
    assert settings.mt5.terminal_host == "mt5-terminal"
    assert settings.mt5.terminal_port == 18812
    assert settings.mt5.symbols == ["XAUUSD", "EURUSD"]
    assert settings.mt5.timeframes == [Timeframe.M1, Timeframe.M5, Timeframe.M15, Timeframe.H1]
    assert settings.mt5.tick_poll_interval_sec > 0
    assert settings.mt5.bar_poll_interval_sec > 0


@pytest.mark.unit
def test_load_mt5_settings_from_yaml(tmp_path: Path) -> None:
    config_path = tmp_path / "settings.yaml"
    config_path.write_text(
        "mt5:\n"
        "  enabled: true\n"
        "  terminal_host: mt5-terminal\n"
        "  terminal_port: 18812\n"
        "  broker: DemoBroker\n"
        "  broker_timezone: Europe/London\n"
        "  symbols: [xauusd, GBPUSD, xauusd]\n"
        "  timeframes: [m1, h1, M1]\n"
        "  tick_poll_interval_sec: 0.25\n"
        "  bar_poll_interval_sec: 2.0\n"
        "  history_lookback_days: 30\n",
        encoding="utf-8",
    )

    settings = load_settings(config_path)

    assert settings.mt5.enabled is True
    assert settings.mt5.broker == "demobroker"
    assert settings.mt5.broker_timezone == "Europe/London"
    assert settings.mt5.symbols == ["XAUUSD", "GBPUSD"]
    assert settings.mt5.timeframes == [Timeframe.M1, Timeframe.H1]
    assert settings.mt5.tick_poll_interval_sec == 0.25
    assert settings.mt5.history_lookback_days == 30


@pytest.mark.unit
def test_load_mt5_settings_from_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("TENSORIALPHA_MT5__ENABLED", "true")
    monkeypatch.setenv("TENSORIALPHA_MT5__SYMBOLS", '["xauusd","US30"]')
    monkeypatch.setenv("TENSORIALPHA_MT5__TICK_POLL_INTERVAL_SEC", "0.1")

    settings = load_settings(None)

    assert settings.mt5.enabled is True
    assert settings.mt5.symbols == ["XAUUSD", "US30"]
    assert settings.mt5.tick_poll_interval_sec == 0.1


@pytest.mark.unit
def test_mt5_topic_templates_resolve_per_symbol_and_stream() -> None:
    config = Mt5Config()

    assert config.tick_topic("XAUUSD") == "market.xauusd.ticks"
    assert config.bar_topic("eurusd") == "market.eurusd.bars"
    assert config.topic_for("GBPUSD", "ticks") == "market.gbpusd.ticks"
    assert config.topic_for("US30", "BAR") == "market.us30.bars"


@pytest.mark.unit
def test_mt5_topic_templates_support_custom_templates() -> None:
    config = Mt5Config(tick_topic_template="mt5.{symbol}.tick.v1")

    assert config.tick_topic("XAUUSD") == "mt5.xauusd.tick.v1"
    assert config.bar_topic("XAUUSD") == "market.xauusd.bars"


@pytest.mark.unit
def test_mt5_topic_for_rejects_unknown_stream_and_symbol() -> None:
    config = Mt5Config()

    with pytest.raises(ValueError, match="Unknown MT5 stream"):
        config.topic_for("XAUUSD", "depth")
    with pytest.raises(ValueError, match="invalid characters"):
        config.tick_topic("XAU USD")


@pytest.mark.unit
def test_mt5_config_rejects_invalid_symbols_and_timeframes() -> None:
    with pytest.raises(ValidationError):
        Mt5Config(symbols=["XAU USD"])
    with pytest.raises(ValidationError):
        Mt5Config(symbols=[""])
    with pytest.raises(ValidationError):
        Mt5Config(timeframes=["X1"])
    with pytest.raises(ValidationError):
        Mt5Config(timeframes=["M99"])


@pytest.mark.unit
def test_mt5_config_rejects_bad_timezone_polling_and_templates() -> None:
    with pytest.raises(ValidationError):
        Mt5Config(broker_timezone="Mars/Olympus")
    with pytest.raises(ValidationError):
        Mt5Config(tick_poll_interval_sec=0)
    with pytest.raises(ValidationError):
        Mt5Config(bar_poll_interval_sec=-1)
    with pytest.raises(ValidationError):
        Mt5Config(tick_topic_template="market.ticks")
    with pytest.raises(ValidationError):
        Mt5Config(bar_topic_template="market.bars")


@pytest.mark.unit
def test_mt5_config_enabled_requires_symbols_and_timeframes() -> None:
    with pytest.raises(ValidationError):
        Mt5Config(enabled=True, symbols=[])
    with pytest.raises(ValidationError):
        Mt5Config(enabled=True, timeframes=[])


@pytest.mark.unit
def test_mt5_config_rpc_aliases_match_terminal_host_and_port() -> None:
    config = Mt5Config(terminal_host="mt5-terminal", terminal_port=18812)

    assert config.rpc_host == "mt5-terminal"
    assert config.rpc_port == 18812


@pytest.mark.unit
def test_env_overrides_yaml_settings(
    example_config_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv(
        "TENSORIALPHA_STORAGE__TIMESCALEDB_DSN",
        "postgresql://tensorialpha:tensorialpha@timescaledb:5432/tensorialpha",
    )
    monkeypatch.setenv("TENSORIALPHA_REDPANDA__BOOTSTRAP_SERVERS", "redpanda:9092")

    settings = load_settings(example_config_path)

    assert (
        settings.storage.timescaledb_dsn
        == "postgresql://tensorialpha:tensorialpha@timescaledb:5432/tensorialpha"
    )
    assert settings.redpanda.bootstrap_servers == "redpanda:9092"
    assert settings.storage.bronze_dir == Path("data/bronze")
