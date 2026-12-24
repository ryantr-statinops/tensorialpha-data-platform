"""Entrypoint for the MarketStream MT5 processing service."""

import asyncio
import json
import signal
from pathlib import Path
from typing import Any

from aiokafka import AIOKafkaConsumer

from marketstream.config import Settings, load_settings
from marketstream.observability.logging import configure_logging, get_logger
from marketstream.observability.metrics import MarketStreamMetrics, start_metrics_server
from marketstream.processing.mt5_normalizer import NormalizedMt5Bar, NormalizedMt5Tick
from marketstream.processing.mt5_processor import Mt5EventProcessor
from marketstream.storage.bronze import MT5_PARTITION_COLUMNS, BronzeParquetWriter
from marketstream.storage.timescale import TimescaleWriter
from marketstream.transport.topics import mt5_topics_for_symbols


def mt5_processor_topics(settings: Settings) -> list[str]:
    """Topics consumed by the MT5 processor for configured symbols."""
    return mt5_topics_for_symbols(settings.mt5, settings.mt5.symbols)


async def run_mt5_processor(
    config_path: Path | None = None,
    consumer: Any = None,
) -> None:
    """Start metrics server, Bronze/Timescale writers, and MT5 consumer loop."""
    settings = load_settings(config_path)
    configure_logging("processor-mt5", settings.observability.log_level)
    logger = get_logger(__name__)

    metrics = MarketStreamMetrics()
    start_metrics_server(settings.observability.metrics_port, metrics.registry)

    bronze = BronzeParquetWriter(
        settings.storage.bronze_dir, partition_columns=MT5_PARTITION_COLUMNS
    )
    timescale = TimescaleWriter(settings.storage.timescaledb_dsn)
    await timescale.connect()
    await timescale.ensure_schema()
    processor = Mt5EventProcessor(bronze=bronze, timescale=timescale, metrics=metrics)

    topics = mt5_processor_topics(settings)
    kafka_consumer = consumer or AIOKafkaConsumer(
        *topics,
        bootstrap_servers=settings.redpanda.bootstrap_servers,
        group_id="marketstream-processor-mt5",
        auto_offset_reset="earliest",
        enable_auto_commit=True,
    )

    async def handle_raw(raw_value: bytes | str) -> None:
        text = raw_value.decode("utf-8") if isinstance(raw_value, bytes) else raw_value
        envelope = json.loads(text)
        normalized = await processor.process_envelope(envelope)
        if isinstance(normalized, NormalizedMt5Tick):
            metrics.events_ingested_total.labels("processor-mt5", normalized.symbol, "tick").inc()
        elif isinstance(normalized, NormalizedMt5Bar):
            metrics.events_ingested_total.labels("processor-mt5", normalized.symbol, "bar").inc()

    await kafka_consumer.start()
    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop_event.set)

    logger.info("mt5_processor_started", topics=topics)

    async def consume_loop() -> None:
        async for msg in kafka_consumer:
            try:
                await handle_raw(msg.value)
            except Exception as exc:
                logger.warning("mt5_message_error", error=str(exc))

    consumer_task = asyncio.create_task(consume_loop())
    try:
        await stop_event.wait()
    finally:
        consumer_task.cancel()
        await kafka_consumer.stop()
        await timescale.close()
        logger.info("mt5_processor_stopped")


def main() -> None:
    asyncio.run(run_mt5_processor(Path("configs/settings.example.yaml")))


if __name__ == "__main__":
    main()
