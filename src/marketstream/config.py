"""Application configuration loader for MarketStream."""

from pathlib import Path
from typing import Any

import yaml
from pydantic import BaseModel, Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class AppConfig(BaseModel):
    name: str = "marketstream"
    symbol: str = "BTCUSDT"
    environment: str = "local"


class BinanceConfig(BaseModel):
    ws_url: str = "wss://stream.binance.com:9443/ws"
    rest_url: str = "https://api.binance.com/api/v3"
    streams: list[str] = Field(
        default_factory=lambda: [
            "btcusdt@trade",
            "btcusdt@kline_1m",
            "btcusdt@depth@100ms",
        ]
    )
    depth_snapshot_limit: int = 1000
    heartbeat_interval_sec: int = 30
    reconnect_base_sec: float = 1.0
    reconnect_max_sec: float = 60.0


class TopicsConfig(BaseModel):
    trades: str = "market.btcusdt.trades"
    klines: str = "market.btcusdt.klines"
    depth_diffs: str = "market.btcusdt.depth-diffs"


class RedpandaConfig(BaseModel):
    bootstrap_servers: str = "localhost:19092"
    topics: TopicsConfig = Field(default_factory=TopicsConfig)


class StorageConfig(BaseModel):
    bronze_dir: Path = Path("data/bronze")
    timescaledb_dsn: str = "postgresql://marketstream:marketstream@localhost:5432/marketstream"


class ObservabilityConfig(BaseModel):
    metrics_port: int = 8000
    log_level: str = "INFO"


class Settings(BaseSettings):
    """Top-level configuration loaded from YAML and optional env overrides."""

    model_config = SettingsConfigDict(
        env_prefix="MARKETSTREAM_",
        env_nested_delimiter="__",
        extra="ignore",
    )

    app: AppConfig = Field(default_factory=AppConfig)
    binance: BinanceConfig = Field(default_factory=BinanceConfig)
    redpanda: RedpandaConfig = Field(default_factory=RedpandaConfig)
    storage: StorageConfig = Field(default_factory=StorageConfig)
    observability: ObservabilityConfig = Field(default_factory=ObservabilityConfig)


def load_settings(config_path: Path | None = None) -> Settings:
    """Load Settings from a YAML file if provided, falling back to defaults/env."""
    if config_path is not None and config_path.exists():
        raw: dict[str, Any] = yaml.safe_load(config_path.read_text(encoding="utf-8")) or {}
        return Settings(**raw)
    return Settings()
