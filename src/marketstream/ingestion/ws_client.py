"""Resilient async Binance WebSocket client with heartbeat and reconnect."""

import asyncio
from collections.abc import Awaitable, Callable
from datetime import datetime, timezone
import json
from typing import Any
import uuid

import websockets

from marketstream.ingestion.backoff import ConnectionState, compute_backoff_delay
from marketstream.observability.logging import get_logger
from marketstream.observability.metrics import MarketStreamMetrics

MessageHandler = Callable[[dict[str, Any]], Awaitable[None]]


class BinanceWebSocketClient:
    """Manages persistent Binance combined WebSocket stream connections."""

    def __init__(
        self,
        ws_url: str,
        streams: list[str],
        on_message: MessageHandler,
        symbol: str = "BTCUSDT",
        heartbeat_interval_sec: int = 30,
        reconnect_base_sec: float = 1.0,
        reconnect_max_sec: float = 60.0,
        max_retries: int | None = None,
        metrics: MarketStreamMetrics | None = None,
        connect_fn: Any = None,
    ) -> None:
        self.ws_url = ws_url.rstrip("/")
        self.streams = streams
        self.on_message = on_message
        self.symbol = symbol
        self.heartbeat_interval_sec = heartbeat_interval_sec
        self.reconnect_base_sec = reconnect_base_sec
        self.reconnect_max_sec = reconnect_max_sec
        self.max_retries = max_retries
        self.metrics = metrics
        self._connect_fn = connect_fn or websockets.connect
        self.state = ConnectionState.DISCONNECTED
        self.logger = get_logger(__name__)
        self._stop_event = asyncio.Event()

    def build_stream_url(self) -> str:
        """Build Binance combined stream URL."""
        base = self.ws_url
        if base.endswith("/ws"):
            base = base[:-3] + "/stream"
        elif not base.endswith("/stream"):
            base = base + "/stream"
        return f"{base}?streams={'/'.join(self.streams)}"

    def stop(self) -> None:
        """Signal the client to stop gracefully."""
        self._stop_event.set()

    async def run(self) -> None:
        """Run connection loop with exponential backoff + jitter on disconnects."""
        retry_count = 0
        url = self.build_stream_url()

        while not self._stop_event.is_set():
            connection_id = str(uuid.uuid4())
            self.state = ConnectionState.CONNECTING
            try:
                async with self._connect_fn(
                    url,
                    ping_interval=self.heartbeat_interval_sec,
                    ping_timeout=self.heartbeat_interval_sec,
                ) as ws:
                    self.state = ConnectionState.CONNECTED
                    retry_count = 0
                    self.logger.info(
                        "websocket_connected",
                        symbol=self.symbol,
                        connection_id=connection_id,
                        streams=self.streams,
                    )
                    async for raw_msg in ws:
                        if self._stop_event.is_set():
                            break
                        await self._handle_raw_message(raw_msg, connection_id)
                if self._stop_event.is_set():
                    break
                raise ConnectionError("websocket_stream_closed")
            except asyncio.CancelledError:
                self.state = ConnectionState.DISCONNECTED
                raise
            except Exception as exc:
                self.state = ConnectionState.RECONNECTING
                if self.metrics is not None:
                    self.metrics.websocket_reconnects_total.labels(
                        self.symbol, type(exc).__name__
                    ).inc()

                if self.max_retries is not None and retry_count >= self.max_retries:
                    self.state = ConnectionState.FATAL_ERROR
                    self.logger.error(
                        "websocket_max_retries_exceeded",
                        symbol=self.symbol,
                        retry_count=retry_count,
                        error=str(exc),
                    )
                    raise

                delay = compute_backoff_delay(
                    retry_count=retry_count,
                    base_seconds=self.reconnect_base_sec,
                    max_seconds=self.reconnect_max_sec,
                )
                self.state = ConnectionState.WAITING_BACKOFF
                self.logger.warning(
                    "websocket_reconnecting",
                    symbol=self.symbol,
                    retry_attempt=retry_count + 1,
                    backoff_seconds=round(delay, 3),
                    error=str(exc),
                )
                retry_count += 1
                try:
                    await asyncio.wait_for(self._stop_event.wait(), timeout=delay)
                except TimeoutError:
                    pass

        self.state = ConnectionState.DISCONNECTED

    async def _handle_raw_message(self, raw_msg: str | bytes, connection_id: str) -> None:
        payload = json.loads(raw_msg)
        data = payload.get("data", payload)
        stream = payload.get("stream", "")
        ingested_at = datetime.now(timezone.utc)

        envelope = {
            "event_id": str(uuid.uuid4()),
            "source": "binance_spot",
            "symbol": data.get("s", self.symbol),
            "stream": stream,
            "ingested_at_utc": ingested_at.isoformat(),
            "connection_id": connection_id,
            "payload": data,
        }
        if self.metrics is not None:
            stream_type = data.get("e", "unknown")
            self.metrics.events_ingested_total.labels("ingestion", self.symbol, stream_type).inc()
            event_ts = data.get("E")
            if isinstance(event_ts, int):
                freshness = max(0.0, ingested_at.timestamp() - (event_ts / 1000.0))
                self.metrics.data_freshness_seconds.labels(
                    "ingestion", self.symbol, stream_type
                ).set(freshness)

        await self.on_message(envelope)
