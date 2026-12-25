"""Entrypoint for the MT5 connector service (local Wine terminal -> Redpanda)."""

import asyncio
import signal
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Any

from marketstream.config import Settings, load_settings
from marketstream.contracts.mt5 import BarContract, TickContract
from marketstream.ingestion.mt5_bar_poller import Mt5BarPoller
from marketstream.ingestion.mt5_client import Mt5Client
from marketstream.ingestion.mt5_rpc_client import Mt5RpcClient
from marketstream.ingestion.mt5_tick_poller import Mt5TickPoller
from marketstream.observability.logging import configure_logging, get_logger
from marketstream.observability.metrics import MarketStreamMetrics, start_metrics_server

ContractHandler = Callable[[TickContract | BarContract], Awaitable[None]]


def create_pollers(
    settings: Settings,
    client: Mt5Client,
    on_contract: ContractHandler,
    *,
    metrics: Any = None,
    start_utc: Any = None,
) -> tuple[Mt5TickPoller, Mt5BarPoller]:
    """Build tick/bar pollers from MT5 settings wired to one contract handler.

    ``start_utc`` seeds the initial fetch window for both pollers; when
    omitted each poller starts from the current time (live mode).
    """
    tick_poller = Mt5TickPoller(
        client,
        symbols=settings.mt5.symbols,
        on_contract=on_contract,  # type: ignore[arg-type]
        broker=settings.mt5.broker,
        broker_timezone=settings.mt5.broker_timezone,
        poll_interval_sec=settings.mt5.tick_poll_interval_sec,
        metrics=metrics,
        start_utc=start_utc,
    )
    bar_poller = Mt5BarPoller(
        client,
        symbols=settings.mt5.symbols,
        timeframes=settings.mt5.timeframes,
        on_contract=on_contract,  # type: ignore[arg-type]
        broker=settings.mt5.broker,
        broker_timezone=settings.mt5.broker_timezone,
        poll_interval_sec=settings.mt5.bar_poll_interval_sec,
        metrics=metrics,
        start_utc=start_utc,
    )
    return tick_poller, bar_poller


class Mt5Connector:
    """Owns the MT5 client session and the tick/bar poller tasks."""

    def __init__(
        self,
        client: Mt5Client,
        *,
        tick_poller: Mt5TickPoller | None = None,
        bar_poller: Mt5BarPoller | None = None,
    ) -> None:
        self._client = client
        self._tick_poller = tick_poller
        self._bar_poller = bar_poller
        self._stop_event = asyncio.Event()
        self._tasks: list[asyncio.Task[Any]] = []
        self._started = False
        self._logger = get_logger(__name__)

    @property
    def running(self) -> bool:
        return self._started

    def request_stop(self) -> None:
        self._stop_event.set()

    async def start(self) -> None:
        if self._started:
            return
        await self._client.connect()
        if self._tick_poller is not None:
            self._tasks.append(
                asyncio.create_task(self._tick_poller.run(self._stop_event), name="mt5-tick-poller")
            )
        if self._bar_poller is not None:
            self._tasks.append(
                asyncio.create_task(self._bar_poller.run(self._stop_event), name="mt5-bar-poller")
            )
        self._started = True
        self._logger.info("mt5_connector_started", tasks=len(self._tasks))

    async def stop(self) -> None:
        self.request_stop()
        for task in self._tasks:
            task.cancel()
        if self._tasks:
            await asyncio.gather(*self._tasks, return_exceptions=True)
        self._tasks.clear()
        self._started = False
        await self._client.disconnect()
        self._logger.info("mt5_connector_stopped")

    async def run(self) -> None:
        await self.start()
        try:
            await self._stop_event.wait()
        finally:
            await self.stop()


async def run_mt5_connector(
    config_path: Path | None = None,
    *,
    client: Mt5Client | None = None,
    publisher: Any = None,
    metrics: MarketStreamMetrics | None = None,
) -> None:
    """Wire settings, client, publisher, and pollers, then serve until signal."""
    settings = load_settings(config_path)
    configure_logging("mt5-connector", settings.observability.log_level)
    logger = get_logger(__name__)

    active_metrics = metrics or MarketStreamMetrics()
    start_metrics_server(settings.observability.metrics_port, active_metrics.registry)

    active_client = client
    if active_client is None:
        active_client = Mt5RpcClient(
            host=settings.mt5.terminal_host,
            port=settings.mt5.terminal_port,
            broker_timezone=settings.mt5.broker_timezone,
        )

    owned_producer = None
    active_publisher = publisher
    if active_publisher is None:
        from marketstream.ingestion.mt5_publisher import Mt5EnvelopePublisher
        from marketstream.transport.producer import RedpandaProducer

        owned_producer = RedpandaProducer(
            bootstrap_servers=settings.redpanda.bootstrap_servers,
            topics=settings.redpanda.topics,
        )
        await owned_producer.start()
        active_publisher = Mt5EnvelopePublisher(owned_producer, settings.mt5)

    tick_poller, bar_poller = create_pollers(
        settings, active_client, active_publisher, metrics=active_metrics
    )
    connector = Mt5Connector(active_client, tick_poller=tick_poller, bar_poller=bar_poller)

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, connector.request_stop)
        except NotImplementedError:  # non-Unix event loops
            pass

    logger.info(
        "mt5_connector_service_started",
        symbols=settings.mt5.symbols,
        timeframes=[tf.value for tf in settings.mt5.timeframes],
    )
    try:
        await connector.run()
    finally:
        if owned_producer is not None:
            await owned_producer.stop()


def main() -> None:
    asyncio.run(run_mt5_connector(Path("configs/settings.example.yaml")))


if __name__ == "__main__":
    main()
