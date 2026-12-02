"""Unit tests for structured logging and Prometheus metrics."""

import json

from prometheus_client import CollectorRegistry

from marketstream.observability.logging import configure_logging, get_logger
from marketstream.observability.metrics import MarketStreamMetrics


def test_structlog_outputs_json_with_service_context(capsys) -> None:
    configure_logging(service_name="test-ingestion", log_level="INFO")
    logger = get_logger("test")
    logger.info("orderbook_synced", symbol="BTCUSDT", last_update_id=12345)

    captured = capsys.readouterr()
    payload = json.loads(captured.out.strip())
    assert payload["service"] == "test-ingestion"
    assert payload["symbol"] == "BTCUSDT"
    assert payload["event"] == "orderbook_synced"
    assert payload["last_update_id"] == 12345
    assert "timestamp" in payload


def test_prometheus_metrics_increment_and_observe() -> None:
    registry = CollectorRegistry()
    metrics = MarketStreamMetrics(registry=registry)

    metrics.events_ingested_total.labels("ingestion", "BTCUSDT", "trade").inc(3)
    metrics.events_dropped_total.labels("processor", "BTCUSDT", "schema_error").inc()
    metrics.websocket_reconnects_total.labels("BTCUSDT", "timeout").inc()
    metrics.orderbook_sequence_gaps_total.labels("BTCUSDT").inc()
    metrics.data_freshness_seconds.labels("processor", "BTCUSDT", "trade").set(0.125)
    metrics.event_processing_latency_ms.labels("processor", "BTCUSDT").observe(12.5)

    assert (
        registry.get_sample_value(
            "events_ingested_total",
            {"service": "ingestion", "symbol": "BTCUSDT", "stream_type": "trade"},
        )
        == 3.0
    )
    assert (
        registry.get_sample_value(
            "events_dropped_total",
            {"service": "processor", "symbol": "BTCUSDT", "reason": "schema_error"},
        )
        == 1.0
    )
    assert (
        registry.get_sample_value(
            "data_freshness_seconds",
            {"service": "processor", "symbol": "BTCUSDT", "stream_type": "trade"},
        )
        == 0.125
    )
