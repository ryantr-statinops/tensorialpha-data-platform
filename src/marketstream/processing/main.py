"""Entrypoint for the MarketStream Stateful Processing Service."""

import asyncio
from datetime import datetime, timezone
from pathlib import Path
import signal
from typing import Any

from marketstream.config import load_settings
from marketstream.contracts.events import DepthSnapshotContract, MarketContract
from marketstream.ingestion.rest_client import BinanceRestClient
from marketstream.observability.logging import configure_logging, get_logger
from marketstream.observability.metrics import MarketStreamMetrics, start_metrics_server
from marketstream.processing.normalizer import NormalizedCandle, NormalizedTrade, StreamRouter
from marketstream.processing.orderbook import OrderBookL2Engine
from marketstream.storage.bronze import BronzeParquetWriter
from marketstream.storage.timescale import TimescaleWriter
from marketstream.transport.consumer import RedpandaConsumer


async def run_processor(config_path: Path | None = None) -> None:
    """Start Prometheus server, TimescaleDB pool, Bronze writer, and Redpanda consumer."""
    settings = load_settings(config_path)
    configure_logging("processor", settings.observability.log_level)
    logger = get_logger(__name__)

    metrics = MarketStreamMetrics()
    start_metrics_server(settings.observability.metrics_port, metrics.registry)

    bronze = BronzeParquetWriter(settings.storage.bronze_dir)
    timescale = TimescaleWriter(settings.storage.timescaledb_dsn)
    await timescale.connect()
    await timescale.ensure_schema()

    rest_client = BinanceRestClient(base_url=settings.binance.rest_url)
    l2_engine = OrderBookL2Engine(symbol=settings.app.symbol, metrics=metrics)
    router = StreamRouter(l2_engine=l2_engine, metrics=metrics)

    async def resync_orderbook() -> None:
        raw_snap = await rest_client.fetch_depth_snapshot(
            symbol=settings.app.symbol,
            limit=settings.binance.depth_snapshot_limit,
        )
        l2_engine.apply_snapshot(DepthSnapshotContract.model_validate(raw_snap))

    await resync_orderbook()

    async def on_valid_event(envelope: dict[str, Any], contract: MarketContract) -> None:
        ingested_at = datetime.now(timezone.utc)
        bronze.write_event(envelope)

        result = router.route(contract, ingested_at_utc=ingested_at)
        if isinstance(result, NormalizedTrade):
            await timescale.upsert_trade(result)
        elif isinstance(result, NormalizedCandle):
            await timescale.upsert_candle(result)
        elif result is False:
            await resync_orderbook()
        elif result is True:
            try:
                await timescale.insert_orderbook_snapshot(l2_engine.to_gold_snapshot())
            except RuntimeError:
                pass

    topics = [
        settings.redpanda.topics.trades,
        settings.redpanda.topics.klines,
        settings.redpanda.topics.depth_diffs,
    ]
    consumer = RedpandaConsumer(
        bootstrap_servers=settings.redpanda.bootstrap_servers,
        topics=topics,
        group_id="marketstream-processor",
        on_valid_event=on_valid_event,
        metrics=metrics,
    )
    await consumer.start()

    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop_event.set)

    logger.info("processor_service_started", topics=topics)
    consumer_task = asyncio.create_task(consumer.run())
    try:
        await stop_event.wait()
    finally:
        consumer_task.cancel()
        await consumer.stop()
        await timescale.close()
        logger.info("processor_service_stopped")


def main() -> None:
    asyncio.run(run_processor(Path("configs/settings.example.yaml")))


if __name__ == "__main__":
    main()
