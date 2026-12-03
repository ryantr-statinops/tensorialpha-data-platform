"""WebSocket delta broadcaster for client-side Order Book & chart offloading."""

import json
from collections import defaultdict
from typing import Any

from fastapi import APIRouter, Query, WebSocket, WebSocketDisconnect

STREAM_BY_TOPIC_SUFFIX = {
    "trades": "trades",
    "depth-diffs": "depth-diffs",
    "klines": "klines",
}


def extract_delta_message(topic: str, envelope: dict[str, Any]) -> dict[str, Any]:
    """Build a lightweight delta message for smart clients from a Redpanda envelope."""
    suffix = topic.rsplit(".", 1)[-1]
    stream = STREAM_BY_TOPIC_SUFFIX.get(suffix, suffix)
    return {
        "stream": stream,
        "symbol": envelope.get("symbol", "BTCUSDT"),
        "event_id": envelope.get("event_id"),
        "payload": envelope.get("payload", {}),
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
