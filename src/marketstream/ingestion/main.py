"""Entrypoint for the MarketStream Ingestion Service."""

import asyncio
from pathlib import Path
import signal

from marketstream.config import load_settings
from marketstream.ingestion.ws_client import BinanceWebSocketClient
from marketstream.observability.logging import configure_logging, get_logger
from marketstream.observability.metrics import MarketStreamMetrics, start_metrics_server
from marketstream.transport.producer import RedpandaProducer


async def run_ingestion(config_path: Path | None = None) -> None:
    """Start Prometheus server, Redpanda producer, and Binance WS ingestion loop."""
    settings = load_settings(config_path)
    configure_logging("ingestion", settings.observability.log_level)
    logger = get_logger(__name__)

    metrics = MarketStreamMetrics()
    start_metrics_server(settings.observability.metrics_port, metrics.registry)

    producer = RedpandaProducer(
        bootstrap_servers=settings.redpanda.bootstrap_servers,
        topics=settings.redpanda.topics,
    )
    await producer.start()

    client = BinanceWebSocketClient(
        ws_url=settings.binance.ws_url,
        streams=settings.binance.streams,
        on_message=producer.send_envelope,
        symbol=settings.app.symbol,
        heartbeat_interval_sec=settings.binance.heartbeat_interval_sec,
        reconnect_base_sec=settings.binance.reconnect_base_sec,
        reconnect_max_sec=settings.binance.reconnect_max_sec,
        metrics=metrics,
    )

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, client.stop)

    logger.info("ingestion_service_started", symbol=settings.app.symbol)
    try:
        await client.run()
    finally:
        await producer.stop()
        logger.info("ingestion_service_stopped", symbol=settings.app.symbol)


def main() -> None:
    asyncio.run(run_ingestion(Path("configs/settings.example.yaml")))


if __name__ == "__main__":
    main()
