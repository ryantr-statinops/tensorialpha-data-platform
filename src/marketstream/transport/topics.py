"""Canonical Redpanda topic resolution for MT5 market-data envelopes."""

from collections.abc import Iterable, Mapping
from typing import Any

from marketstream.config import Mt5Config

_TICK_STREAMS = {"tick", "ticks", "quote", "quotes"}
_BAR_STREAMS = {"bar", "bars", "candle", "candles", "ohlc"}


def _infer_stream(envelope: Mapping[str, Any], payload: Mapping[str, Any]) -> str:
    for source in (envelope, payload):
        for key in ("stream_type", "type", "event_type"):
            value = source.get(key)
            if isinstance(value, str) and value.strip():
                declared = value.strip().lower()
                if declared in _TICK_STREAMS:
                    return "tick"
                if declared in _BAR_STREAMS:
                    return "bar"
                raise ValueError(f"Unknown MT5 stream_type: {declared!r}")
    if {"timeframe", "open_price"} <= set(payload) or {"timeframe", "open"} <= set(payload):
        return "bar"
    if {"bid", "ask"} <= set(payload):
        return "tick"
    raise ValueError("Cannot infer MT5 stream type from envelope fields")


def resolve_mt5_topic(envelope: Mapping[str, Any], config: Mt5Config) -> str:
    """Resolve the Redpanda topic for an MT5 envelope (tick or bar)."""
    payload = envelope.get("payload", envelope)
    if not isinstance(payload, Mapping):
        raise ValueError("MT5 envelope payload must be a mapping")
    symbol = envelope.get("symbol") or payload.get("symbol")
    if not isinstance(symbol, str) or not symbol.strip():
        raise ValueError("MT5 envelope requires a symbol")
    stream = _infer_stream(envelope, payload)
    return config.topic_for(symbol, stream)


def mt5_topics_for_symbols(config: Mt5Config, symbols: Iterable[str]) -> list[str]:
    """Return the deduplicated tick+bar topics for the given symbols."""
    topics: list[str] = []
    for symbol in symbols:
        for topic in (config.tick_topic(symbol), config.bar_topic(symbol)):
            if topic not in topics:
                topics.append(topic)
    return topics
