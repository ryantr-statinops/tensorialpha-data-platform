"""WebSocket delta broadcaster for client-side Order Book & chart offloading."""

import json
from collections import defaultdict
from typing import Any

from fastapi import APIRouter, Query, WebSocket, WebSocketDisconnect

from marketstream.observability.logging import get_logger

STREAM_BY_TOPIC_SUFFIX = {
    "trades": "trades",
    "depth-diffs": "depth-diffs",
    "klines": "klines",
    "ticks": "ticks",
    "bars": "bars",
}


def extract_delta_message(topic: str, envelope: dict[str, Any]) -> dict[str, Any]:
    """Build a lightweight delta message for smart clients from a Redpanda envelope."""
    suffix = topic.rsplit(".", 1)[-1]
    stream = STREAM_BY_TOPIC_SUFFIX.get(suffix, suffix)
    payload = envelope.get("payload", {})
    symbol = envelope.get("symbol")
    if not symbol and isinstance(payload, dict):
        symbol = payload.get("symbol")
    return {
        "stream": stream,
        "symbol": str(symbol or "BTCUSDT").upper(),
        "event_id": envelope.get("event_id"),
        "payload": payload,
    }


class DeltaBroadcaster:
    """In-memory fan-out broadcaster pushing market deltas to connected WebSockets."""

    def __init__(self) -> None:
        self._subscribers: dict[str, set[WebSocket]] = defaultdict(set)

    @property
    def client_count(self) -> int:
        unique: set[int] = set()
        for clients in self._subscribers.values():
            for ws in clients:
                unique.add(id(ws))
        return len(unique)

    async def connect(self, websocket: WebSocket, streams: set[str]) -> None:
        await websocket.accept()
        for stream in streams:
            self._subscribers[stream].add(websocket)

    def disconnect(self, websocket: WebSocket) -> None:
        for clients in self._subscribers.values():
            clients.discard(websocket)

    async def broadcast(self, message: dict[str, Any]) -> int:
        """Broadcast a delta message to subscribers of that stream. Returns delivered count."""
        stream = str(message.get("stream", ""))
        targets = set(self._subscribers.get(stream, set())) | set(
            self._subscribers.get("all", set())
        )
        if not targets:
            return 0

        encoded = json.dumps(message, separators=(",", ":"))
        delivered = 0
        dead: list[WebSocket] = []
        for ws in targets:
            try:
                await ws.send_text(encoded)
                delivered += 1
            except Exception:
                dead.append(ws)

        for ws in dead:
            self.disconnect(ws)
        return delivered


def create_ws_router(broadcaster: DeltaBroadcaster) -> APIRouter:
    return _build_ws_router(broadcaster)


class Mt5GatewayConsumer:
    """Consumes MT5 tick/bar envelopes from Redpanda and broadcasts deltas to WebSockets."""

    def __init__(
        self,
        bootstrap_servers: str,
        topics: list[str],
        broadcaster: DeltaBroadcaster,
        consumer: Any = None,
    ) -> None:
        self.bootstrap_servers = bootstrap_servers
        self.topics = topics
        self.broadcaster = broadcaster
        self._consumer = consumer
        self.logger = get_logger(__name__)

    async def start(self) -> None:
        if self._consumer is None:
            from aiokafka import AIOKafkaConsumer

            self._consumer = AIOKafkaConsumer(
                *self.topics,
                bootstrap_servers=self.bootstrap_servers,
                group_id="marketstream-distribution-mt5",
                auto_offset_reset="latest",
                enable_auto_commit=True,
            )
        await self._consumer.start()

    async def stop(self) -> None:
        if self._consumer is not None:
            await self._consumer.stop()

    async def process_message(self, topic: str, raw_value: bytes | str) -> int:
        """Decode one Kafka message and broadcast it as a stream delta."""
        text = raw_value.decode("utf-8") if isinstance(raw_value, bytes) else raw_value
        envelope = json.loads(text)
        delta = extract_delta_message(topic, envelope)
        return await self.broadcaster.broadcast(delta)

    async def run(self) -> None:
        if self._consumer is None:
            raise RuntimeError("Mt5GatewayConsumer has not been started")
        async for msg in self._consumer:
            try:
                await self.process_message(msg.topic, msg.value)
            except Exception as exc:
                self.logger.warning(
                    "mt5_gateway_message_error",
                    topic=getattr(msg, "topic", ""),
                    error=str(exc),
                )


def _build_ws_router(broadcaster: DeltaBroadcaster) -> APIRouter:
    """Create FastAPI router exposing the /ws/stream delta endpoint."""
    router = APIRouter()

    @router.websocket("/ws/stream")
    async def ws_stream(
        websocket: WebSocket,
        streams: str = Query(default="trades,depth-diffs"),
    ) -> None:
        requested = {s.strip() for s in streams.split(",") if s.strip()} or {"all"}
        await broadcaster.connect(websocket, requested)
        try:
            while True:
                await websocket.receive_text()
        except WebSocketDisconnect:
            broadcaster.disconnect(websocket)
        except Exception:
            broadcaster.disconnect(websocket)

    return router
