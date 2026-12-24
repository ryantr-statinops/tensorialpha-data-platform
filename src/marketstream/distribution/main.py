"""Entrypoint for the MarketStream Thin-Server Distribution Gateway."""

import asyncio
import os
from contextlib import asynccontextmanager, suppress
from pathlib import Path
from typing import Any

import uvicorn
from fastapi import FastAPI

from marketstream.config import Settings, load_settings
from marketstream.distribution.mt5_api import create_mt5_api_router
from marketstream.distribution.mt5_queries import (
    Mt5QueryRepository,
    TimescaleMt5Repository,
)
from marketstream.distribution.parquet_api import create_parquet_router
from marketstream.distribution.ws_gateway import (
    DeltaBroadcaster,
    create_ws_router,
    extract_delta_message,
)
from marketstream.observability.logging import configure_logging, get_logger
from marketstream.transport.consumer import RedpandaConsumer


def create_app(
    bronze_dir: Path,
    broadcaster: DeltaBroadcaster | None = None,
    lifespan: Any = None,
    settings: Settings | None = None,
    mt5_repository: Mt5QueryRepository | None = None,
) -> FastAPI:
    """Assemble the FastAPI app with BFF REST API, WS streaming, and Parquet range serving."""
    active_broadcaster = broadcaster or DeltaBroadcaster()
    active_settings = settings or Settings()
    active_repository = mt5_repository or TimescaleMt5Repository(
        active_settings.storage.timescaledb_dsn
    )
    app = FastAPI(title="MarketStream Distribution Gateway", version="0.1.0", lifespan=lifespan)
    app.include_router(create_parquet_router(bronze_dir))
    app.include_router(create_mt5_api_router(active_settings, active_repository))
    app.include_router(create_ws_router(active_broadcaster))
    return app


async def run_distribution(config_path: Path | None = None) -> None:
    """Start the FastAPI gateway and background Redpanda delta forwarder."""
    settings = load_settings(config_path)
    configure_logging("distribution", settings.observability.log_level)
    logger = get_logger(__name__)
    broadcaster = DeltaBroadcaster()

    topics = [
        settings.redpanda.topics.trades,
        settings.redpanda.topics.depth_diffs,
    ]
    consumer = RedpandaConsumer(
        bootstrap_servers=settings.redpanda.bootstrap_servers,
        topics=topics,
        group_id="marketstream-distribution",
    )

    async def on_message(topic: str, envelope: dict[str, Any]) -> None:
        delta = extract_delta_message(topic, envelope)
        await broadcaster.broadcast(delta)

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        await consumer.start()
        task = asyncio.create_task(consumer.consume_loop(on_message))
        logger.info("distribution_gateway_started", topics=topics)
        try:
            yield
        finally:
            task.cancel()
            with suppress(asyncio.CancelledError):
                await task
            await consumer.stop()

    app = create_app(
        bronze_dir=settings.storage.bronze_dir,
        broadcaster=broadcaster,
        lifespan=lifespan,
        settings=settings,
    )
    host = os.getenv("MARKETSTREAM_DISTRIBUTION_HOST", "0.0.0.0")
    port = int(os.getenv("MARKETSTREAM_DISTRIBUTION_PORT", "8080"))
    config = uvicorn.Config(app, host=host, port=port, log_level="info")
    logger.info("distribution_gateway_listening", host=host, port=port)
    server = uvicorn.Server(config)
    await server.serve()


def main() -> None:
    asyncio.run(run_distribution())


if __name__ == "__main__":
    main()
