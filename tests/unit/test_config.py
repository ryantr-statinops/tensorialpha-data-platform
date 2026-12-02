"""Unit tests for configuration loading."""

from pathlib import Path

from marketstream.config import Settings, load_settings


def test_load_settings_defaults() -> None:
    settings = load_settings(None)
    assert isinstance(settings, Settings)
    assert settings.app.symbol == "BTCUSDT"
    assert settings.redpanda.topics.trades == "market.btcusdt.trades"
    assert settings.redpanda.topics.klines == "market.btcusdt.klines"
    assert settings.redpanda.topics.depth_diffs == "market.btcusdt.depth-diffs"


def test_load_settings_from_example_yaml(example_config_path: Path) -> None:
    settings = load_settings(example_config_path)
    assert settings.app.name == "marketstream"
    assert settings.binance.depth_snapshot_limit == 1000
    assert settings.storage.bronze_dir == Path("data/bronze")
    assert settings.observability.metrics_port == 8000
