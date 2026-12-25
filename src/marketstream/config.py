"""Application configuration loader for MarketStream."""

import re
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import yaml
from pydantic import BaseModel, Field, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

from marketstream.contracts.mt5 import Timeframe

_MT5_SYMBOL_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9.\-#_]*$")


def _normalize_mt5_symbols(value: Any) -> Any:
    if isinstance(value, str):
        value = [value]
    if isinstance(value, (list, tuple)):
        normalized: list[str] = []
        for item in value:
            if isinstance(item, str):
                symbol = item.strip().upper()
                if not _MT5_SYMBOL_PATTERN.match(symbol):
                    raise ValueError(f"MT5 symbol {item!r} contains invalid characters")
                if symbol not in normalized:
                    normalized.append(symbol)
            else:
                normalized.append(item)
        return normalized
    return value


def _normalize_timeframes(value: Any) -> Any:
    if isinstance(value, str):
        value = [value]
    if isinstance(value, (list, tuple)):
        normalized: list[Any] = []
        for item in value:
            candidate = item.strip().upper() if isinstance(item, str) else item
            if candidate not in normalized:
                normalized.append(candidate)
        return normalized
    return value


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


class Mt5Config(BaseModel):
    """MetaTrader 5 connector configuration (local-host Wine terminal)."""

    enabled: bool = False
    terminal_host: str = "mt5-terminal"
    terminal_port: int = Field(default=18812, gt=0, le=65535)
    broker: str = Field(default="mt5", min_length=1)
    broker_timezone: str = "UTC"
    symbols: list[str] = Field(default_factory=lambda: ["XAUUSD", "EURUSD"])
    timeframes: list[Timeframe] = Field(
        default_factory=lambda: [Timeframe.M1, Timeframe.M5, Timeframe.M15, Timeframe.H1]
    )
    tick_poll_interval_sec: float = Field(default=0.5, gt=0)
    bar_poll_interval_sec: float = Field(default=5.0, gt=0)
    history_lookback_days: int = Field(default=90, gt=0)
    tick_topic_template: str = "market.{symbol}.ticks"
    bar_topic_template: str = "market.{symbol}.bars"

    @field_validator("broker", mode="before")
    @classmethod
    def _normalize_broker(cls, value: Any) -> Any:
        if isinstance(value, str):
            return value.strip().lower()
        return value

    @field_validator("broker_timezone", mode="before")
    @classmethod
    def _validate_broker_timezone(cls, value: Any) -> Any:
        if isinstance(value, str):
            candidate = value.strip()
            try:
                ZoneInfo(candidate)
            except (ZoneInfoNotFoundError, ValueError) as exc:
                raise ValueError(f"unknown broker timezone: {value!r}") from exc
            return candidate
        return value

    @field_validator("symbols", mode="before")
    @classmethod
    def _normalize_symbols(cls, value: Any) -> Any:
        return _normalize_mt5_symbols(value)

    @field_validator("timeframes", mode="before")
    @classmethod
    def _normalize_timeframe_values(cls, value: Any) -> Any:
        return _normalize_timeframes(value)

    @model_validator(mode="after")
    def _validate_enabled_coverage(self) -> "Mt5Config":
        if self.enabled and not self.symbols:
            raise ValueError("mt5.symbols must not be empty when MT5 is enabled")
        if self.enabled and not self.timeframes:
            raise ValueError("mt5.timeframes must not be empty when MT5 is enabled")
        if "{symbol}" not in self.tick_topic_template:
            raise ValueError("mt5.tick_topic_template must contain '{symbol}'")
        if "{symbol}" not in self.bar_topic_template:
            raise ValueError("mt5.bar_topic_template must contain '{symbol}'")
        return self

    def topic_for(self, symbol: str, stream: str) -> str:
        """Resolve the canonical Redpanda topic for an MT5 symbol/stream."""
        normalized_symbol = _normalize_mt5_symbols([symbol])[0]
        stream_key = stream.strip().lower()
        if stream_key in {"tick", "ticks"}:
            template = self.tick_topic_template
        elif stream_key in {"bar", "bars"}:
            template = self.bar_topic_template
        else:
            raise ValueError(f"Unknown MT5 stream {stream!r}; expected 'tick' or 'bar'")
        return template.format(symbol=normalized_symbol.lower())

    def tick_topic(self, symbol: str) -> str:
        return self.topic_for(symbol, "tick")

    def bar_topic(self, symbol: str) -> str:
        return self.topic_for(symbol, "bar")

    @property
    def rpc_host(self) -> str:
        """Alias for the Wine terminal RPC host (``mt5-terminal`` service)."""
        return self.terminal_host

    @property
    def rpc_port(self) -> int:
        """Alias for the Wine terminal RPC port."""
        return self.terminal_port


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
    mt5: Mt5Config = Field(default_factory=Mt5Config)
    redpanda: RedpandaConfig = Field(default_factory=RedpandaConfig)
    storage: StorageConfig = Field(default_factory=StorageConfig)
    observability: ObservabilityConfig = Field(default_factory=ObservabilityConfig)


def load_settings(config_path: Path | None = None) -> Settings:
    """Load Settings from a YAML file if provided, falling back to defaults/env."""
    if config_path is not None and config_path.exists():
        raw: dict[str, Any] = yaml.safe_load(config_path.read_text(encoding="utf-8")) or {}
        return Settings(**raw)
    return Settings()
