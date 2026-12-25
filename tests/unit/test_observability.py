"""Unit tests for structured logging and Prometheus metrics."""

import json

from prometheus_client import CollectorRegistry

from marketstream.observability.logging import configure_logging, get_logger
from marketstream.observability.metrics import MarketStreamMetrics


def test_structlog_outputs_json_with_service_context(capsys) -> None:
    configure_logging(service_name="mt5-connector", log_level="INFO")
    logger = get_logger("test")
    logger.info("mt5_tick_polled", symbol="XAUUSD", tick_count=3)

    captured = capsys.readouterr()
    payload = json.loads(captured.out.strip())
    assert payload["service"] == "mt5-connector"
    assert payload["symbol"] == "XAUUSD"
    assert payload["event"] == "mt5_tick_polled"
    assert payload["tick_count"] == 3
    assert "timestamp" in payload


def test_prometheus_metrics_increment_and_observe() -> None:
    registry = CollectorRegistry()
    metrics = MarketStreamMetrics(registry=registry)

    metrics.events_ingested_total.labels("mt5-connector", "XAUUSD", "tick").inc(3)
    metrics.events_dropped_total.labels("processor", "XAUUSD", "schema_error").inc()
    metrics.mt5_ticks_polled_total.labels("XAUUSD").inc(5)
    metrics.mt5_poll_errors_total.labels("XAUUSD", "Mt5ConnectionError").inc()
    metrics.data_freshness_seconds.labels("processor", "XAUUSD", "tick").set(0.125)
    metrics.event_processing_latency_ms.labels("processor", "XAUUSD").observe(12.5)

    assert (
        registry.get_sample_value(
            "events_ingested_total",
            {"service": "mt5-connector", "symbol": "XAUUSD", "stream_type": "tick"},
        )
        == 3.0
    )
    assert (
        registry.get_sample_value(
            "events_dropped_total",
            {"service": "processor", "symbol": "XAUUSD", "reason": "schema_error"},
        )
        == 1.0
    )
    assert registry.get_sample_value("mt5_ticks_polled_total", {"symbol": "XAUUSD"}) == 5.0
    assert (
        registry.get_sample_value(
            "data_freshness_seconds",
            {"service": "processor", "symbol": "XAUUSD", "stream_type": "tick"},
        )
        == 0.125
    )
