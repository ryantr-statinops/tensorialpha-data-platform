"""Prometheus metrics registry and HTTP exporter for MarketStream."""

from prometheus_client import CollectorRegistry, Counter, Gauge, Histogram, start_http_server


class MarketStreamMetrics:
    """Container for core MarketStream Prometheus metrics."""

    def __init__(self, registry: CollectorRegistry | None = None) -> None:
        self.registry = registry or CollectorRegistry()
        self.events_ingested_total = Counter(
            "events_ingested_total",
            "Total number of market events ingested",
            labelnames=("service", "symbol", "stream_type"),
            registry=self.registry,
        )
        self.events_dropped_total = Counter(
            "events_dropped_total",
            "Total number of events dropped due to validation or schema errors",
            labelnames=("service", "symbol", "reason"),
            registry=self.registry,
        )
        self.event_processing_latency_ms = Histogram(
            "event_processing_latency_ms",
            "End-to-end event processing latency in milliseconds",
            labelnames=("service", "symbol"),
            buckets=(1, 5, 10, 25, 50, 100, 250, 500, 1000, 2500),
            registry=self.registry,
        )
        self.data_freshness_seconds = Gauge(
            "data_freshness_seconds",
            "Difference between current UTC time and exchange event time in seconds",
            labelnames=("service", "symbol", "stream_type"),
            registry=self.registry,
        )
        self.orderbook_sequence_gaps_total = Counter(
            "orderbook_sequence_gaps_total",
            "Total number of L2 order book sequence gaps detected",
            labelnames=("symbol",),
            registry=self.registry,
        )
        self.websocket_reconnects_total = Counter(
            "websocket_reconnects_total",
            "Total number of WebSocket reconnection attempts",
            labelnames=("symbol", "reason"),
            registry=self.registry,
        )


def start_metrics_server(port: int, registry: CollectorRegistry) -> None:
    """Start Prometheus HTTP /metrics server on the given port."""
    start_http_server(port, registry=registry)
